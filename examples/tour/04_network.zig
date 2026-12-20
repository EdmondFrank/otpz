//! Tour 04 — Two nodes.
//! Aligned with ergo-services/examples `tour/04-network`.
//!
//! The taskrunner application from step 03 runs on its own node (`runner`),
//! and a client on another node (`client`) uses it by registered name. The
//! worker's `handle_info` did not change for any of this: a remote send
//! arrives exactly like a local one.
//!
//! Shows:
//!   - `dist.callByName` / `dist.sendByName` to a registered name;
//!   - `dist.connect` performs the cookie handshake;
//!   - failure is immediate once the connection is gone: send returns false
//!     and call fails with NoProcess instead of waiting for a timeout.
const std = @import("std");
const otp = @import("otpz");
const gen_server = otp.gen_server;
const supervisor = otp.supervisor;
const application = otp.application;
const runtime = otp.runtime;
const Node = otp.Node;
const Pid = otp.Pid;

const COOKIE = "otpz-tour-cookie";
const RUNNER_ADDR = "127.0.0.1:49510";
const WORK_MS: u64 = 30;

const Task = struct {
    name: []const u8,
    items: u32,
};

const Worker = struct {
    pub const State = struct {
        handled: u32 = 0,
        work_ms: u64 = WORK_MS,
    };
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
        switch (msg) {
            .task => |t| {
                const ms = state.work_ms * @as(u64, t.items);
                runtime.sleep(ctx.node, ms);
                state.handled += 1;
                ctx.log("finished {s} for remote {f} in {d}ms", .{ t.name, from, ms });
            },
        }
        return .ok;
    }
};
const WorkerSrv = gen_server.Server(Worker);

fn sleepMs(io: std.Io, ms: u64) void {
    std.Io.sleep(io, .fromMilliseconds(@intCast(ms)), .awake) catch {};
}

fn waitNamed(node: *Node, name: []const u8, timeout_ms: u64) ?Pid {
    var waited: u64 = 0;
    while (waited < timeout_ms) : (waited += 5) {
        if (node.whereis(name)) |p| return p;
        sleepMs(node.io, 5);
    }
    return null;
}

pub fn main(init: std.process.Init) !void {
    var gpa_state: std.heap.SafeAllocator = .init(init.gpa, .{});
    defer {
        _ = gpa_state.deinit();
    }
    const alloc = gpa_state.allocator();
    const io = init.io;

    // ---- runner node: the taskrunner application --------------------------
    const runner = try Node.init(alloc, io, "runner@" ++ RUNNER_ADDR, .{
        .cookie = COOKIE,
        .listen = RUNNER_ADDR,
        .log_level = .info,
        .log_sink = .stderr,
    });
    var runner_open = true;
    defer if (runner_open) runner.deinit();

    const wargs = Worker.Args{ .name = "taskrunner_worker" };
    var wc = supervisor.ChildSpec.worker(Worker, &wargs);
    wc.id = "taskrunner_worker";
    const children = [_]supervisor.ChildSpec{wc};
    const taskrunner = application.App{
        .name = "taskrunner",
        .description = "task processing demo application",
        .version = "0.1.0",
        .start_type = .transient,
        .spec = .{
            .strategy = .one_for_one,
            .max_restarts = 5,
            .max_seconds = 5,
            .children = &children,
        },
    };
    try application.ensureAllStarted(runner, &.{taskrunner});
    _ = waitNamed(runner, "taskrunner_worker", 2000) orelse return error.WorkerMissing;
    runner.log.info("runner@{s} is up; application taskrunner running={}", .{ RUNNER_ADDR, application.isRunning(runner, "taskrunner") });

    // ---- client node -------------------------------------------------------
    const client = try Node.init(alloc, io, "client@127.0.0.1:49511", .{
        .cookie = COOKIE,
        .listen = "127.0.0.1:49511",
        .log_level = .info,
        .log_sink = .stderr,
    });
    defer client.deinit();

    const rid = runner.id;
    if (!client.dist.connected(rid)) {
        _ = try client.dist.connect(RUNNER_ADDR);
    }
    client.log.info("talking to the runner on 'runner@{s}' (node id {d})", .{ RUNNER_ADDR, rid });

    // ---- synchronous call by registered name -------------------------------
    const stats_req: Worker.Request = .stats;
    const handled0 = try client.dist.callByName(rid, "taskrunner_worker", stats_req, u32, 2000, alloc);
    client.log.info("the runner has handled {d} tasks", .{handled0});

    // ---- asynchronous sends by registered name -----------------------------
    const names = [_][]const u8{ "task-1", "task-2", "task-3" };
    for (names) |name| {
        const msg: Worker.Msg = .{ .task = .{ .name = name, .items = 1 } };
        if (!client.dist.sendByName(rid, "taskrunner_worker", .send, msg)) return error.SendFailed;
        client.log.info("submitted {s}", .{name});
    }
    // The connection is ordered, so this call is handled after the three sends.
    const handled1 = try client.dist.callByName(rid, "taskrunner_worker", stats_req, u32, 2000, alloc);
    client.log.info("the runner reports {d} tasks handled", .{handled1});

    // ---- kill the runner: failure is immediate, not a timeout --------------
    client.log.info("--- taking the runner node down ---", .{});
    runner.deinit();
    runner_open = false;

    var waited: u64 = 0;
    while (waited < 2000 and client.dist.connected(rid)) : (waited += 5) sleepMs(io, 5);
    client.log.warn("connection with 'runner@{s}' is down (waited {d}ms)", .{ RUNNER_ADDR, waited });

    const probe: Worker.Msg = .{ .task = .{ .name = "task-after-down", .items = 1 } };
    const sent = client.dist.sendByName(rid, "taskrunner_worker", .send, probe);
    client.log.warn("cannot submit task: send returned {}", .{sent});

    const start = std.Io.Timestamp.now(io, .awake);
    const no_route = if (client.dist.callByName(rid, "taskrunner_worker", stats_req, u32, 2000, alloc)) |_| false else |err| err == error.NoProcess;
    const elapsed_us = @divTrunc(std.Io.Timestamp.now(io, .awake).nanoseconds - start.nanoseconds, 1000);
    client.log.warn("cannot read stats: NoProcess={} after {d}us (no timeout was needed)", .{ no_route, elapsed_us });
}
