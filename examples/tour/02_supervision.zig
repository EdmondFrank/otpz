//! Tour 02 — When a worker dies.
//! Aligned with ergo-services/examples `tour/02-supervision`.
//!
//! The worker from step 01 has a bug: a task with `items == 0` makes it fail.
//! Ergo panics there; Zig has no recoverable panic in safe modes, so the
//! worker returns `error.DivideByZero`, which the runtime turns into the same
//! kind of abnormal crash exit. A supervisor puts a fresh worker back.
//!
//! Three things to watch for:
//!   - The registered name survives, the pid does not.
//!   - A restart is a new instance: the counter inside the worker is back at 0.
//!   - Restarting is bounded: at most 5 restarts in 5 seconds, then the
//!     supervisor stops trying.
const std = @import("std");
const otp = @import("otpz");
const gen_server = otp.gen_server;
const supervisor = otp.supervisor;
const runtime = otp.runtime;
const Node = otp.Node;
const Pid = otp.Pid;

const Task = struct {
    name: []const u8,
    items: u32,
};

const Worker = struct {
    pub const State = struct { handled: u32 = 0 };
    pub const Args = struct { name: ?[]const u8 = null };
    pub const Request = union(enum) { stats };
    pub const Msg = union(enum) { task: Task };
    pub const Reply = u32;

    pub fn init_ctx(alloc: std.mem.Allocator, ctx: *gen_server.Context, args: Args) !State {
        _ = alloc;
        if (args.name) |n| try ctx.node.registerName(ctx.selfPid(), n);
        return .{};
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
                // The "bug": dividing the effort over `items` workers without
                // checking that there are any.
                if (t.items == 0) return error.DivideByZero;
                state.handled += 1;
                ctx.log("worker handled {s} ({d} items), total={d}", .{ t.name, t.items, state.handled });
            },
        }
        return .ok;
    }
};
const WorkerSrv = gen_server.Server(Worker);

fn sleepMs(io: std.Io, ms: u64) void {
    std.Io.sleep(io, .fromMilliseconds(@intCast(ms)), .awake) catch {};
}

fn currentWorker(node: *Node) ?Pid {
    return node.whereis("worker");
}

fn waitNamed(node: *Node, name: []const u8, timeout_ms: u64) ?Pid {
    var waited: u64 = 0;
    while (waited < timeout_ms) : (waited += 5) {
        if (node.whereis(name)) |p| return p;
        sleepMs(node.io, 5);
    }
    return null;
}

fn waitNewWorker(node: *Node, old: Pid, timeout_ms: u64) ?Pid {
    var waited: u64 = 0;
    while (waited < timeout_ms) : (waited += 5) {
        if (currentWorker(node)) |p| {
            if (!p.eql(old)) return p;
        }
        sleepMs(node.io, 5);
    }
    return null;
}

fn sendTask(node: *Node, to: Pid, name: []const u8, items: u32) bool {
    const msg: Worker.Msg = .{ .task = .{ .name = name, .items = items } };
    _ = node;
    return runtime.send(to, msg);
}

pub fn main(init: std.process.Init) !void {
    var gpa_state: std.heap.SafeAllocator = .init(init.gpa, .{});
    defer {
        _ = gpa_state.deinit();
    }
    const alloc = gpa_state.allocator();
    const io = init.io;

    const node = try Node.init(alloc, io, "supervision@127.0.0.1:49502", .{
        .log_level = .info,
        .log_sink = .stderr,
    });
    defer node.deinit();

    // One worker under a supervisor: One For One, Transient restart policy,
    // at most 5 restarts in 5 seconds (the Ergo defaults).
    const wargs = Worker.Args{ .name = "worker" };
    var child = supervisor.ChildSpec.worker(Worker, &wargs);
    child.id = "worker";
    child.restart = .transient;
    const children = [_]supervisor.ChildSpec{child};
    const spec = supervisor.Spec{
        .strategy = .one_for_one,
        .max_restarts = 5,
        .max_seconds = 5,
        .children = &children,
    };
    const sup = try supervisor.Sup.start(node, spec, .{ .name = "sup" });
    node.log.info("supervisor {f} started (one_for_one, transient, max 5 restarts / 5s)", .{sup});

    const pid0 = waitNamed(node, "worker", 2000) orelse return error.WorkerMissing;
    node.log.info("worker {f} is ready", .{pid0});

    // ---- Act one: two ordinary tasks --------------------------------------
    const stats_req: Worker.Request = .stats;
    if (!sendTask(node, pid0, "task-1", 4)) return error.SendFailed;
    if (!sendTask(node, pid0, "task-2", 2)) return error.SendFailed;
    const handled0 = try WorkerSrv.call(node, currentWorker(node).?, stats_req, 2000);
    node.log.info("a worker answers again, tasks it has handled: {d}", .{handled0});

    // ---- Act two: one bad task --------------------------------------------
    node.log.info("--- one task with items: 0 ---", .{});
    if (!sendTask(node, pid0, "task-bad", 0)) return error.SendFailed;
    const pid1 = waitNewWorker(node, pid0, 2000) orelse return error.NoRestart;
    const after_bad = try WorkerSrv.call(node, pid1, stats_req, 2000);
    node.log.info("worker {f} died, {f} answers: tasks it has handled: {d} - it started over", .{
        pid0, pid1, after_bad,
    });

    // ---- Act three: one bad task every 400 ms -----------------------------
    // After five restarts the supervisor restart intensity is exceeded and
    // the supervisor gives up.
    node.log.info("--- one bad task every 400ms ---", .{});
    var prev = pid1;
    var restarts: u32 = 0;
    var i: u32 = 1;
    while (i <= 6) : (i += 1) {
        sleepMs(io, 400);
        if (!node.isAlive(sup)) break;
        const w = currentWorker(node) orelse break;
        if (!sendTask(node, w, "task-bad", 0)) break;
        const next = waitNewWorker(node, prev, 1000);
        if (next) |np| {
            prev = np;
            restarts += 1;
            node.log.info("restart #{d}: worker {f} died, worker {f} is ready", .{ i, w, np });
        } else {
            node.log.info("bad task #{d}: the supervisor did not start a new worker", .{i});
            break;
        }
    }

    var waited: u64 = 0;
    while (waited < 2000 and node.isAlive(sup)) : (waited += 5) sleepMs(io, 5);
    if (node.isAlive(sup)) return error.SupervisorStillAlive;
    node.log.info("supervisor gave up after restart intensity was exceeded (max 5 in 5s): restarts={d}, worker alive={}", .{
        restarts + 1, currentWorker(node) != null,
    });
}
