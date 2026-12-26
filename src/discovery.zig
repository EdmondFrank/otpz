//! Explicit, additive discovery. Provider results only live for one refresh.
const std = @import("std");
const runtime = @import("runtime.zig");
const Allocator = std.mem.Allocator;

pub const Peer = struct { name: []const u8, address: []const u8 };
pub const Provider = struct {
    context: *anyopaque,
    resolve: *const fn (*anyopaque, Allocator) anyerror![]const Peer,
};
pub const Sources = struct {
    peers: []const Peer = &.{},
    provider: ?Provider = null,
    max_candidates: usize = 256,
};
pub const Outcome = struct { node_id: u32, result: anyerror!void };

/// Run outside a fiber. The caller owns the returned slice. A failed provider
/// or invalid candidate set aborts before dialing; dial failures are per peer.
pub fn refresh(node: *runtime.Node, sources: Sources, alloc: Allocator) ![]Outcome {
    if (runtime.currentProc() != null) return error.BlockingDiscovery;
    if (sources.peers.len > sources.max_candidates) return error.TooManyCandidates;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();
    const dynamic = if (sources.provider) |p| try p.resolve(p.context, scratch) else &.{};
    if (dynamic.len > sources.max_candidates - sources.peers.len) return error.TooManyCandidates;
    var candidates: std.AutoArrayHashMapUnmanaged(u32, Peer) = .empty;
    for ([_][]const Peer{ sources.peers, dynamic }) |entries| {
        for (entries) |peer| {
            if (peer.name.len == 0 or peer.name.len > 1024) return error.InvalidNodeName;
            const id = runtime.nodeId(peer.name);
            if (std.mem.eql(u8, node.name, peer.name)) continue;
            if (id == node.id) return error.NodeIdCollision;
            const entry = try candidates.getOrPut(scratch, id);
            if (entry.found_existing) {
                if (!std.mem.eql(u8, entry.value_ptr.name, peer.name)) return error.NodeIdCollision;
                continue;
            }
            entry.value_ptr.* = peer;
        }
    }
    const results = try alloc.alloc(Outcome, candidates.count());
    for (candidates.keys(), candidates.values(), results) |id, peer, *out| {
        out.* = .{ .node_id = id, .result = {} };
        _ = node.dist.connectNamed(peer.name, peer.address) catch |err| {
            out.result = err;
            continue;
        };
    }
    return results;
}
