//! A loopback-only demo. For a real deployment use mutual TLS and never
//! authorize management operations based on a node name alone.
const std = @import("std");
const otp = @import("otpz");
const Node = otp.Node;
const Pid = otp.Pid;
const address = "127.0.0.1:49671";

const Worker = struct {
    pub const State = u32;
    pub const Args = u32;
    pub const Reply = u32;
    pub fn init(_: std.mem.Allocator, start: u32) !State {
        return start;
    }
    pub fn handle_call(st: *State, _: *otp.gen_server.Context, _: Pid, _: otp.Ref, _: void) !otp.gen_server.CallAction(Reply) {
        return .{ .reply = st.* };
    }
    fn factory(node: *Node, bytes: []const u8) !Pid {
        const start = try otp.edf.decode(u32, node.alloc, bytes);
        return otp.gen_server.Server(Worker).start(node, start, .{});
    }
};
const Watcher = struct {
    pub const State = struct { ref: otp.Ref = 0, pid: Pid = .{} };
    pub const Reply = State;
    pub fn init(_: std.mem.Allocator, _: void) !State {
        return .{};
    }
    pub fn handle_down(st: *State, _: *otp.gen_server.Context, pid: Pid, ref: otp.Ref, reason: otp.ExitReason) !otp.gen_server.CastAction {
        std.debug.print("DOWN {any}: {s}\n", .{ pid, reason.kind.name() });
        st.* = .{ .pid = pid, .ref = ref };
        return .ok;
    }
    pub fn handle_call(st: *State, _: *otp.gen_server.Context, _: Pid, _: otp.Ref, _: void) !otp.gen_server.CallAction(State) {
        return .{ .reply = st.* };
    }
};
fn spawnAllowed(peer: []const u8, kind: []const u8) bool {
    return std.mem.eql(u8, peer, "tour-client") and std.mem.eql(u8, kind, "worker");
}
fn stopAllowed(peer: []const u8, _: Pid, brutal: bool) bool {
    return !brutal and std.mem.eql(u8, peer, "tour-client");
}
pub fn main(init: std.process.Init) !void {
    var cookie: [32]u8 = undefined;
    try init.io.randomSecure(&cookie);
    const host = try Node.init(init.gpa, init.io, "tour-host", .{ .listen = address, .cookie = &cookie, .distribution = .{ .remote = .{
        .factories = &.{.{ .name = "worker", .start = Worker.factory }},
        .allow_spawn = spawnAllowed,
        .allow_stop = stopAllowed,
        .allow_unencrypted_control = true,
    } } });
    defer host.deinit();
    const client = try Node.init(init.gpa, init.io, "tour-client", .{ .cookie = &cookie });
    defer client.deinit();
    const id = try client.dist.connect(address);
    const Probe = otp.gen_server.Server(Watcher);
    const owner = try Probe.start(client, {}, .{});
    const child = try client.dist.spawnMonitor(id, owner, "worker", @as(u32, 42), 1000);
    std.debug.print("spawned and monitoring {any}\n", .{child.pid});
    try client.dist.stop(child.pid, false, 1000);
    for (0..200) |_| {
        const report = try Probe.call(client, owner, {}, 1000);
        if (report.ref == child.ref and report.pid.eql(child.pid)) return;
        otp.runtime.sleep(client, 5);
    }
    return error.MissingDown;
}
