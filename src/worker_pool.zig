//! Fixed OS workers for blocking jobs. No callback runs under the pool lock.
const std = @import("std");
const runtime = @import("runtime.zig");
const Allocator = std.mem.Allocator;

pub const Options = struct {
    workers: usize,
    queue_capacity: usize,
    max_restarts: usize = 3,
};
pub const Stats = struct {
    live: usize = 0,
    running: usize = 0,
    queued: usize = 0,
    accepted: u64 = 0,
    rejected: u64 = 0,
    completed: u64 = 0,
    failed: u64 = 0,
    restarts: u64 = 0,
    expired: u64 = 0,
    cancelled: u64 = 0,
};

/// Impl supplies Task, Result, State, init(allocator), run(*State, Task), and
/// optionally deinit(*State, allocator). Tasks and results are shallow copies.
pub fn Pool(comptime Impl: type) type {
    return PoolImpl(Impl, false);
}

/// Pipeline adapter: pass the same absolute deadline used by the ticket.
pub fn DeadlinePool(comptime Impl: type) type {
    return PoolImpl(Impl, true);
}

fn PoolImpl(comptime Impl: type, comptime with_deadline: bool) type {
    return struct {
        const Self = @This();
        const Job = struct {
            task: Impl.Task,
            deadline: ?i96,
            done: std.Io.Condition = .init,
            status: enum { queued, running, finished } = .queued,
            result: anyerror!Impl.Result = undefined,
            refs: std.atomic.Value(usize) = .init(2), // ticket and pool
            alloc: Allocator,
            fn release(j: *Job) void {
                if (j.refs.fetchSub(1, .acq_rel) == 1) j.alloc.destroy(j);
            }
        };
        pub const Ticket = struct {
            pool: *Self,
            job: ?*Job,
            /// Discard the result without cancelling execution.
            pub fn deinit(t: *Ticket) void {
                const j = t.job orelse return;
                t.job = null;
                j.release();
            }
            pub fn ready(t: *const Ticket) bool {
                const j = t.job orelse return true;
                const p = t.pool;
                p.mu.lockUncancelable(p.io);
                defer p.mu.unlock(p.io);
                return j.status == .finished or p.expired(j);
            }
            /// Single-consumer. Never block a process fiber on a worker.
            pub fn collect(t: *Ticket) !Impl.Result {
                const j = t.job orelse return error.AlreadyCollected;
                const p = t.pool;
                p.mu.lockUncancelable(p.io);
                defer p.mu.unlock(p.io);
                if (j.status != .finished and !p.expired(j) and runtime.inScheduler()) return error.WouldBlock;
                defer t.deinit();
                while (j.status != .finished) {
                    if (j.deadline) |deadline| {
                        if (p.expired(j)) {
                            if (j.status == .queued) p.sweep();
                            return error.Timeout;
                        }
                        const until: std.Io.Timeout = .{ .deadline = std.Io.Timestamp.fromNanoseconds(deadline).withClock(.awake) };
                        j.done.waitTimeout(p.io, &p.mu, until) catch |err| switch (err) {
                            error.Timeout => continue,
                            else => return err,
                        };
                    } else j.done.waitUncancelable(p.io, &p.mu);
                }
                return j.result;
            }
        };
        alloc: Allocator,
        io: std.Io,
        options: Options,
        threads: []std.Thread,
        queue: []*Job,
        head: usize = 0,
        len: usize = 0,
        // A popped deadline may leave this lower bound stale. Recompute it
        // during compaction, not on every rejected submission.
        earliest: i96 = std.math.maxInt(i96),
        mu: std.Io.Mutex = .init,
        wake: std.Io.Condition = .init,
        closed: bool = false,
        counters: Stats = .{},

        pub fn init(a: Allocator, io: std.Io, options: Options) !*Self {
            if (options.workers == 0 or options.queue_capacity > std.math.maxInt(usize) - options.workers) return error.InvalidOptions;
            const p = try a.create(Self);
            errdefer a.destroy(p);
            const threads = try a.alloc(std.Thread, options.workers);
            errdefer a.free(threads);
            const queue = try a.alloc(*Job, options.workers + options.queue_capacity);
            errdefer a.free(queue);
            p.* = .{ .alloc = a, .io = io, .options = options, .threads = threads, .queue = queue, .counters = .{ .live = options.workers } };
            var started: usize = 0;
            errdefer {
                p.close();
                for (threads[0..started]) |t| t.join();
            }
            for (threads) |*thread| {
                var state = try Impl.init(a);
                errdefer dispose(&state, a);
                thread.* = try std.Thread.spawn(.{ .allocator = a, .stack_size = runtime.thread_stack_bytes }, worker, .{ p, state });
                started += 1;
            }
            return p;
        }
        fn dispose(state: *Impl.State, a: Allocator) void {
            if (@hasDecl(Impl, "deinit")) Impl.deinit(state, a);
        }
        fn now(p: *Self) i96 {
            return std.Io.Timestamp.now(p.io, .awake).nanoseconds;
        }
        fn expired(p: *Self, j: *Job) bool {
            return if (j.deadline) |d| p.now() >= d else false;
        }
        fn push(p: *Self, j: *Job) void {
            p.queue[(p.head + p.len) % p.queue.len] = j;
            p.len += 1;
            if (j.deadline) |d| p.earliest = @min(p.earliest, d);
        }
        fn pop(p: *Self) *Job {
            const j = p.queue[p.head];
            p.head = (p.head + 1) % p.queue.len;
            p.len -= 1;
            return j;
        }
        fn finish(p: *Self, j: *Job, result: anyerror!Impl.Result) void {
            j.result = result;
            j.status = .finished;
            j.done.signal(p.io);
            j.release();
        }
        // Compact only on saturation or a queued timeout. Preserve FIFO order.
        fn sweep(p: *Self) void {
            p.earliest = std.math.maxInt(i96);
            for (0..p.len) |_| {
                const j = p.pop();
                if (p.expired(j)) {
                    p.counters.expired += 1;
                    p.finish(j, error.Timeout);
                } else p.push(j);
            }
        }
        fn full(p: *Self) bool {
            return p.len + p.counters.running >= p.counters.live + p.options.queue_capacity;
        }
        pub fn submit(p: *Self, task: Impl.Task, timeout_ms: u32) !Ticket {
            const deadline: ?i96 = if (timeout_ms == 0) null else p.now() + @as(i96, timeout_ms) * std.time.ns_per_ms;
            p.mu.lockUncancelable(p.io);
            defer p.mu.unlock(p.io);
            if (p.closed) return error.Closed;
            if (p.counters.live == 0) return error.NoWorkers;
            if (p.full() and p.earliest != std.math.maxInt(i96) and p.now() >= p.earliest) p.sweep();
            if (p.full()) {
                p.counters.rejected += 1;
                return error.Overloaded;
            }
            const j = try p.alloc.create(Job);
            j.* = .{ .task = task, .deadline = deadline, .alloc = p.alloc };
            p.push(j);
            p.counters.accepted += 1;
            p.wake.signal(p.io);
            return .{ .pool = p, .job = j };
        }
        pub fn stats(p: *Self) Stats {
            p.mu.lockUncancelable(p.io);
            defer p.mu.unlock(p.io);
            var out = p.counters;
            out.queued = p.len;
            return out;
        }
        fn cancelPending(p: *Self, err: anyerror) void {
            while (p.len != 0) {
                p.counters.cancelled += 1;
                p.finish(p.pop(), err);
            }
        }
        /// Reject new work, cancel queued jobs and let running callbacks finish.
        pub fn close(p: *Self) void {
            p.mu.lockUncancelable(p.io);
            defer p.mu.unlock(p.io);
            p.closed = true;
            p.cancelPending(error.Closed);
            p.wake.broadcast(p.io);
        }
        /// Release tickets and quiesce callers before destroying the pool.
        pub fn deinit(p: *Self) void {
            p.close();
            for (p.threads) |t| t.join();
            const a = p.alloc;
            a.free(p.queue);
            a.free(p.threads);
            a.destroy(p);
        }
        fn worker(p: *Self, initial: Impl.State) void {
            var state = initial;
            var owned = true;
            defer if (owned) dispose(&state, p.alloc);
            p.mu.lockUncancelable(p.io);
            defer {
                p.counters.live -= 1;
                if (p.counters.live == 0) p.cancelPending(error.NoWorkers);
                p.mu.unlock(p.io);
            }
            while (true) {
                while (!p.closed and p.len == 0) p.wake.waitUncancelable(p.io, &p.mu);
                if (p.closed) return;
                const j = p.pop();
                if (p.expired(j)) {
                    p.counters.expired += 1;
                    p.finish(j, error.Timeout);
                    continue;
                }
                j.status = .running;
                p.counters.running += 1;
                p.mu.unlock(p.io);
                const result: anyerror!Impl.Result = if (with_deadline)
                    Impl.runWithDeadline(&state, j.task, p.io, j.deadline)
                else
                    Impl.run(&state, j.task);
                p.mu.lockUncancelable(p.io);
                p.counters.running -= 1;
                const failed = if (result) |_| false else |_| true;
                if (p.expired(j)) {
                    p.counters.expired += 1;
                    p.finish(j, error.Timeout);
                } else {
                    if (failed) p.counters.failed += 1 else p.counters.completed += 1;
                    p.finish(j, result);
                }
                if (!failed) continue;
                if (p.closed or p.counters.restarts >= p.options.max_restarts) return;
                p.counters.restarts += 1;
                p.mu.unlock(p.io);
                owned = false;
                dispose(&state, p.alloc);
                state = Impl.init(p.alloc) catch {
                    p.mu.lockUncancelable(p.io);
                    return;
                };
                owned = true;
                p.mu.lockUncancelable(p.io);
            }
        }
    };
}
