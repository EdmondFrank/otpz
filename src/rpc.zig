//! Typed RPC over registered names. Requests are single-owner; deinit each
//! before destroying the originating node. Cancellation never replays a call.
const std = @import("std");
const runtime = @import("runtime.zig");
const edf = @import("edf.zig");
const Node = runtime.Node;
const Allocator = std.mem.Allocator;

pub const Failure = error{ Timeout, Transport, RemoteFailure, NoProcess, InvalidReply, OutOfMemory, NotInProcess, AlreadyCollected };

pub fn Request(comptime T: type) type {
    return struct {
        node: *Node,
        slot: ?*runtime.PendingCall,
        const Self = @This();

        pub fn ready(self: *const Self) bool {
            const s = self.slot orelse return true;
            s.mu.lockUncancelable(self.node.io);
            defer s.mu.unlock(self.node.io);
            return s.done;
        }

        /// Consume the reply once. Nested allocations belong to `alloc`.
        pub fn collect(self: *Self, alloc: Allocator) Failure!T {
            const s = self.slot orelse return error.AlreadyCollected;
            self.node.requestWait(s) catch return error.NotInProcess;
            defer self.deinit();
            if (s.remote_failed) return error.RemoteFailure;
            if (s.err) |err| return switch (err) {
                error.Timeout => error.Timeout,
                error.TargetDown => error.Transport,
                error.NoProcess => if (s.transport_failed) error.Transport else error.NoProcess,
            };
            return switch (s.payload) {
                .none => if (T == void) {} else error.InvalidReply,
                .bytes => |bytes| edf.decode(T, alloc, bytes) catch |err| switch (err) {
                    error.OutOfMemory => error.OutOfMemory,
                    else => error.InvalidReply,
                },
            };
        }

        /// Stop waiting locally; the receiving process may already have run.
        pub fn deinit(self: *Self) void {
            const slot = self.slot orelse return;
            self.slot = null;
            self.node.requestFree(slot);
        }
    };
}

pub fn request(node: *Node, id: u32, name: []const u8, value: anytype, comptime T: type, timeout_ms: u32) !Request(T) {
    const bytes = try edf.encode(node.alloc, value);
    const slot = try node.requestStart(.{ .name = .{ .node = id, .name = name } }, bytes, timeout_ms);
    return .{ .node = node, .slot = slot };
}

pub fn call(node: *Node, id: u32, name: []const u8, value: anytype, comptime T: type, timeout_ms: u32, alloc: Allocator) !T {
    var pending = try request(node, id, name, value, T, timeout_ms);
    defer pending.deinit();
    return pending.collect(alloc);
}

/// A successful cast confirms local admission, not remote execution.
pub fn cast(node: *Node, id: u32, name: []const u8, value: anytype) !void {
    if (!runtime.sendByName(node, id, name, .cast, value)) {
        if (id == node.id) return error.NoProcess;
        return error.Transport;
    }
}

pub fn Outcome(comptime T: type) type {
    return struct { node_id: u32, result: Failure!T };
}

/// Fan out before waiting. Deadlines run from submission, not collection.
/// Results preserve input order, including duplicate nodes and failures.
pub fn multicall(node: *Node, ids: []const u32, name: []const u8, value: anytype, comptime T: type, timeout_ms: u32, alloc: Allocator) ![]Outcome(T) {
    const pending = try alloc.alloc(Request(T), ids.len);
    defer alloc.free(pending);
    var count: usize = 0;
    defer for (pending[0..count]) |*r| r.deinit();
    const out = try alloc.alloc(Outcome(T), ids.len);
    errdefer alloc.free(out);
    for (ids, pending) |id, *r| {
        r.* = try request(node, id, name, value, T, timeout_ms);
        count += 1;
    }
    for (ids, pending, out) |id, *r, *entry| entry.* = .{ .node_id = id, .result = r.collect(alloc) };
    return out;
}

pub fn freeOutcomes(comptime T: type, alloc: Allocator, out: []Outcome(T)) void {
    for (out) |entry| {
        if (entry.result) |value| edf.deinit(T, alloc, value) else |_| {}
    }
    alloc.free(out);
}
