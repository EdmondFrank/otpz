//! Tour 01 — The first actor.
//! Aligned with ergo-services/examples `tour/01-first-actor`.
//!
//! A TaskWorker gen_server, registered under the name "worker", does tasks;
//! a client hands it five tasks asynchronously and queries progress
//! synchronously.
//!
//! Three things to notice:
//!   - `runtime.send` is asynchronous: the client submits all five tasks in
//!     microseconds and goes on; the worker is still busy for ~600 ms.
//!   - `Server.call` is synchronous: it blocks until the worker answers.
//!   - state needs no lock: one process handles one message at a time, so the
//!     worker counts tasks in a plain struct field.
const std = @import("std");
const otp = @import("otpz");
const gen_server = otp.gen_server;
const runtime = otp.runtime;
const Node = otp.Node;
const Pid = otp.Pid;
const ExitReason = otp.ExitReason;

const Task = struct {
    name: []const u8,
    items: u32,
};

const Worker = struct {
    pub const State = struct {
        handled: u32 = 0,
        work_ms: u64 = 0,
    };
    pub const Args = struct {
        name: ?[]const u8 = null,
        work_ms: u64 = 0,
    };
    pub const Request = union(enum) { stats };
    pub const Msg = union(enum) { task: Task };
    pub const Reply = u32;

    pub fn init_ctx(alloc: std.mem.Allocator, ctx: *gen_server.Context, args: Args) !State {
        _ = alloc;
        if (args.name) |n| try ctx.node.registerName(ctx.selfPid(), n);
        return .{ .work_ms = args.work_ms };
    }

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        _ = ctx;
        _ = from;
        _ = ref;
        switch (req) {
            .stats => return .{ .reply = state.handled },
        }
    }

    pub fn handle_info(state: *State, ctx: *gen_server.Context, from: Pid, msg: Msg) !gen_server.CastAction {
        _ = from;
        switch (msg) {
            .task => |t| {
                ctx.log("worker started {s} ({d} items)", .{ t.name, t.items });
                // Cooperative sleep: other processes (and the caller) keep
                // running while this worker is "busy".
                const ms = state.work_ms * @as(u64, t.items);
                runtime.sleep(ctx.node, ms);
                state.handled += 1;
                ctx.log("worker finished {s} in {d}ms", .{ t.name, ms });
            },
        }
        return .ok;
    }
};
const WorkerSrv = gen_server.Server(Worker);

pub fn main(init: std.process.Init) !void {
    var gpa_state: std.heap.SafeAllocator = .init(init.gpa, .{});
    defer {
        _ = gpa_state.deinit();
    }
    const alloc = gpa_state.allocator();
    const io = init.io;

    const node = try Node.init(alloc, io, "tasks@127.0.0.1:49501", .{
        .log_level = .info,
        .log_sink = .stderr,
    });
    defer node.deinit();

    const wargs = Worker.Args{ .name = "worker", .work_ms = 120 };
    _ = try WorkerSrv.start(node, wargs, .{});
    const worker = node.whereis("worker") orelse return error.WorkerNotRegistered;
    node.log.info("worker {f} is ready (registered as \"worker\")", .{worker});

    // Send is asynchronous: submit five tasks and keep going.
    const names = [_][]const u8{ "task-1", "task-2", "task-3", "task-4", "task-5" };
    const start = std.Io.Timestamp.now(io, .awake);
    for (names) |name| {
        const msg: Worker.Msg = .{ .task = .{ .name = name, .items = 1 } };
        if (!runtime.send(worker, msg)) return error.SendFailed;
        node.log.info("submitted {s}", .{name});
    }
    const submit_ns = std.Io.Timestamp.now(io, .awake).nanoseconds - start.nanoseconds;
    node.log.info("all 5 tasks dispatched in {d}us (the worker is still busy)", .{@divTrunc(submit_ns, 1000)});

    // Call is synchronous: it waits behind the queued tasks for a reply.
    const stats_req: Worker.Request = .stats;
    const handled = try WorkerSrv.call(node, worker, stats_req, 5000);
    node.log.info("worker reports {d} tasks handled", .{handled});

    node.stop(worker, ExitReason.shutdown);
    _ = runtime.waitDead(node, worker, 1000);
    node.log.info("worker stopped", .{});
}
