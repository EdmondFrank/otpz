//! Tour 03 — Making it an application.
//! Aligned with ergo-services/examples `tour/03-application`.
//!
//! The worker from step 02, wrapped in an application with its own
//! configuration, top supervisor and a results collector that owns the output
//! resource for the whole life of the application.
//!
//! Shows:
//!   - an application seen as a package: callers use the behaviour API, not
//!     internal process names;
//!   - application environment (`taskrunner.work_ms`, `taskrunner.results`);
//!   - a supervised collector opens `tour03-results.log` before work starts
//!     and closes it when the application stops;
//!   - a worker crash is the supervisor's business (app stays up);
//!   - graceful `application.stop`.
const std = @import("std");
const otp = @import("otpz");
const gen_server = otp.gen_server;
const supervisor = otp.supervisor;
const application = otp.application;
const runtime = otp.runtime;
const Node = otp.Node;
const Pid = otp.Pid;

const RESULTS_PATH = "tour03-results.log";
const WORK_MS: u64 = 40;

const Task = struct {
    name: []const u8,
    items: u32,
};

// ---- results collector: owns the results file for the application ---------

const Results = struct {
    pub const State = struct {
        file: std.Io.File,
        io: std.Io,
        items: std.ArrayList([]u8) = .empty,
        count: u32 = 0,
    };
    pub const Args = struct {
        path: []const u8,
        name: ?[]const u8 = null,
    };
    pub const Request = union(enum) {
        record: struct { task: []const u8 },
        list,
    };
    pub const Reply = union(enum) {
        count: u32,
        items: []const []const u8,
    };

    pub fn init_ctx(alloc: std.mem.Allocator, ctx: *gen_server.Context, args: Args) !State {
        _ = alloc;
        if (args.name) |n| try ctx.node.registerName(ctx.selfPid(), n);
        const io = ctx.io();
        const file = try std.Io.Dir.cwd().createFile(io, args.path, .{ .truncate = true });
        try file.writeStreamingAll(io, "# taskrunner results\n");
        ctx.log("opened {s}, no member is running yet", .{args.path});
        return .{ .file = file, .io = io };
    }

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        _ = from;
        _ = ref;
        switch (req) {
            .record => |r| {
                const owned = try ctx.alloc().dupe(u8, r.task);
                errdefer ctx.alloc().free(owned);
                try state.items.append(ctx.alloc(), owned);
                state.count += 1;
                var line_buf: [256]u8 = undefined;
                const line = std.fmt.bufPrint(&line_buf, "{s} #{d}\n", .{ r.task, state.count }) catch "?\n";
                try state.file.writeStreamingAll(state.io, line);
                return .{ .reply = .{ .count = state.count } };
            },
            .list => return .{ .reply = .{ .items = state.items.items } },
        }
    }

    pub fn terminate(state: *State, reason: otp.ExitReason) void {
        _ = reason;
        state.file.close(state.io);
    }

    pub fn deinit(state: *State, alloc: std.mem.Allocator) void {
        for (state.items.items) |item| alloc.free(item);
        state.items.deinit(alloc);
    }
};
const ResultsSrv = gen_server.Server(Results);

// ---- worker -----------------------------------------------------------------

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
                if (t.items == 0) return error.DivideByZero;
                const ms = state.work_ms * @as(u64, t.items);
                runtime.sleep(ctx.node, ms);
                state.handled += 1;
                // Report to the application's results collector.
                const collector = ctx.whereis("taskrunner_results") orelse return error.ResultsMissing;
                const rec: Results.Request = .{ .record = .{ .task = t.name } };
                const reply = try ctx.call(collector, rec, Results.Reply, 1000);
                defer otp.edf.deinit(Results.Reply, ctx.alloc(), reply);
                switch (reply) {
                    .count => |c| ctx.log("finished {s} in {d}ms; results recorded={d}", .{ t.name, ms, c }),
                    .items => {},
                }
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

fn waitNewWorker(node: *Node, old: Pid, timeout_ms: u64) ?Pid {
    var waited: u64 = 0;
    while (waited < timeout_ms) : (waited += 5) {
        if (node.whereis("taskrunner_worker")) |p| {
            if (!p.eql(old)) return p;
        }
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

    const node = try Node.init(alloc, io, "taskrunner@127.0.0.1:49503", .{
        .log_level = .info,
        .log_sink = .stderr,
    });
    defer node.deinit();

    // The application spec: a one_for_one supervisor over the worker and the
    // results collector, plus the application environment.
    const wargs = Worker.Args{ .name = "taskrunner_worker", .work_ms = WORK_MS };
    var wc = supervisor.ChildSpec.worker(Worker, &wargs);
    wc.id = "taskrunner_worker";
    const rargs = Results.Args{ .path = RESULTS_PATH, .name = "taskrunner_results" };
    var rc = supervisor.ChildSpec.worker(Results, &rargs);
    rc.id = "taskrunner_results";
    const children = [_]supervisor.ChildSpec{ wc, rc };
    const taskrunner = application.App{
        .name = "taskrunner",
        .description = "task processing demo application",
        .version = "0.1.0",
        .start_type = .transient,
        .env = &.{
            .{ .key = "taskrunner.work_ms", .value = "40" },
            .{ .key = "taskrunner.results", .value = RESULTS_PATH },
        },
        .spec = .{
            .strategy = .one_for_one,
            .max_restarts = 5,
            .max_seconds = 5,
            .children = &children,
        },
    };

    try application.ensureAllStarted(node, &.{taskrunner});
    node.log.info("application taskrunner started: running={}", .{application.isRunning(node, "taskrunner")});

    const work_ms_s = application.getEnv(node, "taskrunner.work_ms", alloc) orelse return error.MissingEnv;
    defer alloc.free(work_ms_s);
    const results_path = application.getEnv(node, "taskrunner.results", alloc) orelse return error.MissingEnv;
    defer alloc.free(results_path);
    node.log.info("env: taskrunner.work_ms={s}, taskrunner.results={s}", .{ work_ms_s, results_path });

    const app_info = application.info(node, "taskrunner") orelse return error.NoAppInfo;
    const top = app_info.top orelse return error.NoTopSupervisor;
    const counts = try supervisor.countChildren(top, 1000);
    node.log.info("app group: top supervisor {f}, active children={d}", .{ top, counts.active });

    // ---- three tasks -------------------------------------------------------
    _ = waitNamed(node, "taskrunner_results", 2000) orelse return error.ResultsMissing;
    const worker = waitNamed(node, "taskrunner_worker", 2000) orelse return error.WorkerMissing;
    const names = [_][]const u8{ "task-1", "task-2", "task-3" };
    for (names) |name| {
        const msg: Worker.Msg = .{ .task = .{ .name = name, .items = 1 } };
        if (!runtime.send(worker, msg)) return error.SendFailed;
    }
    const stats_req: Worker.Request = .stats;
    const handled = try WorkerSrv.call(node, worker, stats_req, 3000);
    node.log.info("the runner has handled {d} tasks", .{handled});

    // ---- break the worker, which is not a group member --------------------
    node.log.info("--- breaking the worker, which is not a group member ---", .{});
    const bad: Worker.Msg = .{ .task = .{ .name = "task-bad", .items = 0 } };
    if (!runtime.send(worker, bad)) return error.SendFailed;
    const worker2 = waitNewWorker(node, worker, 2000) orelse return error.NoRestart;
    const handled2 = try WorkerSrv.call(node, worker2, stats_req, 2000);
    node.log.info("the runner answers again, and counts {d} - it started over; app running={}", .{
        handled2, application.isRunning(node, "taskrunner"),
    });

    // ---- what the collector kept ------------------------------------------
    const collector = node.whereis("taskrunner_results") orelse return error.ResultsMissing;
    const list_req: Results.Request = .list;
    const list_reply = try ResultsSrv.call(node, collector, list_req, 1000);
    defer otp.edf.deinit(Results.Reply, alloc, list_reply);
    switch (list_reply) {
        .items => |items| node.log.info("results collector holds {d} results", .{items.len}),
        .count => |c| node.log.info("results count={d}", .{c}),
    }
    const file_data = try std.Io.Dir.cwd().readFileAlloc(io, results_path, alloc, .limited(4096));
    defer alloc.free(file_data);
    node.log.info("results file {s}:\n{s}", .{ results_path, file_data });

    // ---- orderly stop ------------------------------------------------------
    try application.stop(node, "taskrunner", 3000);
    node.log.info("application stopped: running={}", .{application.isRunning(node, "taskrunner")});
}
