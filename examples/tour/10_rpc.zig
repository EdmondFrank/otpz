//! Submit calls before waiting. Each node has an independent outcome.
const std = @import("std");
const otp = @import("otpz");
const rpc = otp.rpc;
const Service = struct {
    pub const State = u32;
    pub const Args = u32;
    pub const Msg = u32;
    pub const Reply = u32;
    pub fn init(_: std.mem.Allocator, value: u32) !State {
        return value;
    }
    pub fn handle_call(st: *State, _: *otp.gen_server.Context, _: otp.Pid, _: otp.Ref, _: void) !otp.gen_server.CallAction(Reply) {
        return .{ .reply = st.* };
    }
    pub fn handle_cast(st: *State, _: *otp.gen_server.Context, msg: Msg) !otp.gen_server.CastAction {
        st.* += msg;
        return .ok;
    }
};
pub fn main(init: std.process.Init) !void {
    var cookie: [32]u8 = undefined;
    try init.io.randomSecure(&cookie);
    const a = init.gpa;
    const left = "127.0.0.1:49672";
    const right = "127.0.0.1:49673";
    const caller = try otp.Node.init(a, init.io, "caller", .{ .cookie = &cookie });
    defer caller.deinit();
    const b = try otp.Node.init(a, init.io, "left", .{ .cookie = &cookie, .listen = left });
    defer b.deinit();
    const c = try otp.Node.init(a, init.io, "right", .{ .cookie = &cookie, .listen = right });
    defer c.deinit();
    const Server = otp.gen_server.Server(Service);
    _ = try Server.start(b, 10, .{ .name = "service" });
    _ = try Server.start(c, 20, .{ .name = "service" });
    const ids = [_]u32{ try caller.dist.connect(left), try caller.dist.connect(right) };
    try rpc.cast(caller, b.id, "service", @as(u32, 2));
    var req = try rpc.request(caller, b.id, "service", {}, u32, 1000);
    defer req.deinit();
    const other = try rpc.call(caller, c.id, "service", {}, u32, 1000, a);
    const first = try req.collect(a);
    std.debug.print("split-phase: {d}, {d}\n", .{ first, other });
    if (first != 12 or other != 20) return error.UnexpectedReply;
    caller.dist.disconnect(c.id);
    const outcomes = try rpc.multicall(caller, &ids, "service", {}, u32, 1000, a);
    defer rpc.freeOutcomes(u32, a, outcomes);
    for (outcomes) |entry| {
        if (entry.result) |value| std.debug.print("node {d}: {d}\n", .{ entry.node_id, value }) else |err| std.debug.print("node {d}: {s}\n", .{ entry.node_id, @errorName(err) });
    }
    if (try outcomes[0].result != 12) return error.UnexpectedReply;
    if (outcomes[1].result) |_| return error.UnexpectedReply else |err| if (err != error.Transport) return err;
}
