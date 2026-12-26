//! Opt-in, direct-peer name resolution. No cached remote PIDs or consensus.
const std = @import("std");
const runtime = @import("runtime.zig");
const gen_server = @import("gen_server.zig");
const rpc = @import("rpc.zig");
const Node = runtime.Node;
const Pid = runtime.Pid;
const service = "$otpz_global_v1";

pub const Resolution = struct {
    winner: ?Pid = null,
    claims: usize = 0,
    unavailable: usize = 0,
};

// Reuse the scheduler-owned local name table, but never expose arbitrary
// local registrations. The export bit follows the registration, not the PID.
const Directory = struct {
    pub const State = void;
    pub const Request = []const u8;
    pub const Reply = ?Pid;
    pub fn init(_: std.mem.Allocator, _: void) !State {}
    pub fn handle_call(_: *State, ctx: *gen_server.Context, _: Pid, _: runtime.Ref, name: Request) !gen_server.CallAction(Reply) {
        const node = ctx.node;
        const pid = node.whereis(name) orelse return .{ .reply = null };
        const p = node.lookupProc(pid) orelse return .{ .reply = null };
        return .{ .reply = if (p.exported) pid else null };
    }
};

/// Start once per participating node. Remote callers can only look up names.
pub fn start(node: *Node) !Pid {
    return gen_server.Server(Directory).start(node, {}, .{ .name = service });
}

const Change = struct {
    name: []const u8,
    owner: Pid,
    add: bool,
    result: anyerror!void = {},
    fn run(node: *Node, raw: *anyopaque) void {
        const self: *Change = @ptrCast(@alignCast(raw));
        self.result = self.apply(node);
    }
    fn apply(self: *Change, node: *Node) !void {
        const p = node.lookupProc(self.owner) orelse return error.NoProcess;
        if (self.add) {
            if (node.whereis(service) == null) return error.DirectoryNotStarted;
            if (node.whereis(self.name)) |existing| {
                if (!existing.eql(self.owner)) return error.NameTaken;
            } else try node.registerName(self.owner, self.name);
            p.exported = true;
        } else {
            if (!p.exported or !std.mem.eql(u8, p.name orelse return error.NotOwner, self.name)) return error.NotOwner;
            p.exported = false;
        }
    }
};
fn validate(name: []const u8) !void {
    if (name.len == 0 or name.len > 128 or std.mem.eql(u8, name, service)) return error.InvalidName;
}
/// Publish an existing registration or register the owner's one local name.
pub fn register(node: *Node, name: []const u8, owner: Pid) !void {
    try validate(name);
    var change = Change{ .name = name, .owner = owner, .add = true };
    node.runOnScheduler(Change.run, &change);
    return change.result;
}
/// Withdraw the export only; the local name remains registered.
pub fn unregister(node: *Node, name: []const u8, owner: Pid) !void {
    try validate(name);
    var change = Change{ .name = name, .owner = owner, .add = false };
    node.runOnScheduler(Change.run, &change);
    return change.result;
}

/// Query one snapshot of the direct neighborhood. The lowest unsigned node
/// ID wins. Other claims stay active, including across partitions.
pub fn resolve(node: *Node, name: []const u8, timeout_ms: u32) !Resolution {
    try validate(name);
    if (timeout_ms == 0) return error.InvalidTimeout;
    const directory = node.whereis(service) orelse return error.DirectoryNotStarted;
    if (runtime.currentProc()) |p| if (p.pid.eql(directory)) return error.SelfCall;
    var arena = std.heap.ArenaAllocator.init(node.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const peers = try node.dist.snapshot(a);
    const ids = try a.alloc(u32, peers.len + 1);
    ids[0] = node.id;
    for (peers, ids[1..]) |peer, *id| id.* = peer.node_id;
    const results = try rpc.multicall(node, ids, service, name, ?Pid, timeout_ms, a);
    var out = Resolution{};
    for (results) |entry| {
        const claim = entry.result catch {
            out.unavailable += 1;
            continue;
        };
        const pid = claim orelse continue;
        if (pid.node != entry.node_id or pid.id == 0) {
            out.unavailable += 1;
            continue;
        }
        out.claims += 1;
        if (out.winner == null or pid.node < out.winner.?.node) out.winner = pid;
    }
    return out;
}
