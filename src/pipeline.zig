//! A bounded, fused chain of typed transformations. Each worker owns one
//! state per stage. No intermediate queue or worker-to-worker waits.
const std = @import("std");
const workers = @import("worker_pool.zig");
const Allocator = std.mem.Allocator;

pub const max_stages = 32;

/// Each stage supplies Task, Result, State, init and run, like a pool worker.
/// `run` returns !?Result: null filters this item, an error fails the ticket
/// and resets the entire worker according to the pool's restart policy.
/// Values are shallow copies. Owned resources belong in state, not results.
pub fn Pipeline(comptime stages: []const type) type {
    if (stages.len == 0 or stages.len > max_stages) @compileError("pipeline requires 1 to 32 stages");
    for (stages, 0..) |Stage, i| {
        if (i != 0 and stages[i - 1].Result != Stage.Task) @compileError("pipeline stage input must match previous result");
    }
    return workers.DeadlinePool(Chain(stages));
}

fn Chain(comptime stages: []const type) type {
    const First = stages[0];
    const last = stages.len == 1;
    const Rest = if (last) void else Chain(stages[1..]);
    return struct {
        pub const Task = First.Task;
        pub const Result = ?stages[stages.len - 1].Result;
        pub const State = struct { head: First.State, tail: if (last) void else Rest.State };

        fn dispose(head: *First.State, alloc: Allocator) void {
            if (@hasDecl(First, "deinit")) First.deinit(head, alloc);
        }
        pub fn init(alloc: Allocator) !State {
            var head = try First.init(alloc);
            errdefer dispose(&head, alloc);
            return .{ .head = head, .tail = if (last) {} else try Rest.init(alloc) };
        }
        pub fn deinit(state: *State, alloc: Allocator) void {
            if (!last) Rest.deinit(&state.tail, alloc);
            dispose(&state.head, alloc);
        }
        pub fn runWithDeadline(state: *State, task: Task, io: std.Io, deadline: ?i96) !Result {
            // The pool owns timeout reporting. Expiration is not a worker
            // failure and must not consume a restart or invoke later stages.
            if (deadline) |end| if (std.Io.Timestamp.now(io, .awake).nanoseconds >= end) return null;
            const next: First.Result = try First.run(&state.head, task) orelse return null;
            if (last) return next;
            return Rest.runWithDeadline(&state.tail, next, io, deadline);
        }
    };
}
