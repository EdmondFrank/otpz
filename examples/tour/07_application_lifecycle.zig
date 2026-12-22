//! Tour 07 — application lifecycle.
//!
//! The `runner` application declares an included `audit` application, two
//! start phases, `prep_stop`/`stop` hooks and a layered environment. Starting
//! with `ensureAllStarted` topologically orders the apps, starting included
//! ones first; stopping `runner` stops it and its included apps as a unit.
//! Environment precedence is runtime > config > `App.env` defaults.
const std = @import("std");
const otp = @import("otpz");
const gen_server = otp.gen_server;
const supervisor = otp.supervisor;
const application = otp.application;
const Node = otp.Node;
const Pid = otp.Pid;

const EventLog = struct {
    events: [16][]const u8 = undefined,
    len: usize = 0,

    fn push(self: *EventLog, ev: []const u8) void {
        if (self.len < self.events.len) {
            self.events[self.len] = ev;
            self.len += 1;
        }
    }

    fn items(self: *const EventLog) []const []const u8 {
        return self.events[0..self.len];
    }
};

const PhaseArgs = struct {
    log: *EventLog,
    label: []const u8,
};

const HookCtx = struct {
    log: *EventLog,
    top: ?Pid = null,
};

fn phaseRun(node: *Node, app: *const application.App, args: ?*const anyopaque) anyerror!void {
    const pa: *const PhaseArgs = @ptrCast(@alignCast(args.?));
    pa.log.push(pa.label);
    node.log.info("phase {s}: app {s} prepared", .{ pa.label, app.name });
}

fn hookPrepStop(node: *Node, app: *const application.App, state: ?*anyopaque, ctx: ?*anyopaque) anyerror!void {
    _ = state;
    const hc: *HookCtx = @ptrCast(@alignCast(ctx.?));
    hc.log.push("runner.prep_stop");
    const top_alive = if (hc.top) |top| node.isAlive(top) else false;
    node.log.info("prep_stop: app {s} top supervisor alive={}", .{ app.name, top_alive });
}

fn hookStop(node: *Node, app: *const application.App, state: ?*anyopaque, ctx: ?*anyopaque) anyerror!void {
    _ = state;
    const hc: *HookCtx = @ptrCast(@alignCast(ctx.?));
    hc.log.push("runner.stop");
    const top_alive = if (hc.top) |top| node.isAlive(top) else false;
    node.log.info("stop: app {s} top supervisor alive={}", .{ app.name, top_alive });
}

const Worker = struct {
    pub const State = struct { jobs: u32 = 0 };
    pub const Args = struct { name: ?[]const u8 = null };
    pub const Request = union(enum) { run: []const u8, status };
    pub const Reply = struct { jobs: u32 };

    pub fn init_ctx(alloc: std.mem.Allocator, ctx: *gen_server.Context, args: Args) !State {
        _ = alloc;
        if (args.name) |n| try ctx.node.registerName(ctx.selfPid(), n);
        return .{};
    }

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        _ = from;
        _ = ref;
        switch (req) {
            .run => |label| {
                state.jobs += 1;
                ctx.log("worker processed {s}", .{label});
                return .{ .reply = .{ .jobs = state.jobs } };
            },
            .status => return .{ .reply = .{ .jobs = state.jobs } },
        }
    }
};
const WorkerSrv = gen_server.Server(Worker);

fn freeAppInfos(alloc: std.mem.Allocator, apps: []application.AppInfo) void {
    for (apps) |ai| {
        alloc.free(ai.name);
        alloc.free(ai.description);
        alloc.free(ai.version);
        for (ai.included) |s| alloc.free(s);
        if (ai.included.len > 0) alloc.free(ai.included);
        if (ai.included_by) |s| alloc.free(s);
        for (ai.effective_env) |e| {
            alloc.free(e.key);
            alloc.free(e.value);
        }
        if (ai.effective_env.len > 0) alloc.free(ai.effective_env);
    }
    alloc.free(apps);
}

pub fn main(init: std.process.Init) !void {
    var gpa_state: std.heap.SafeAllocator = .init(init.gpa, .{});
    defer {
        _ = gpa_state.deinit();
    }
    const alloc = gpa_state.allocator();
    const io = init.io;

    const node = try Node.init(alloc, io, "tour07@127.0.0.1:49507", .{
        .log_level = .info,
        .log_sink = .stderr,
    });
    defer node.deinit();

    // Config layer loaded before start; runtime overrides applied later.
    const config = [_]application.ConfigEntry{
        .{ .app = "runner", .key = "runner.label", .value = "config" },
        .{ .app = "runner", .key = "runner.stage", .value = "config" },
    };
    try application.loadConfig(node, &config);
    try application.setAppEnv(node, "runner", "runner.label", "runtime", .runtime);

    var log: EventLog = .{};

    // Included app: started (and stopped) by the controller with `runner`.
    var audit_args = Worker.Args{ .name = "audit_worker" };
    var audit_child = supervisor.ChildSpec.worker(Worker, &audit_args);
    audit_child.id = "audit_worker";
    const audit_children = [_]supervisor.ChildSpec{audit_child};
    var audit_phase_args = PhaseArgs{ .log = &log, .label = "audit.open" };
    const audit_phases = [_]application.Phase{
        .{ .name = "open", .args = &audit_phase_args, .run = phaseRun },
    };
    const audit = application.App{
        .name = "audit",
        .description = "included audit log",
        .version = "0.1.0",
        .start_type = .transient,
        .phases = &audit_phases,
        .spec = .{ .strategy = .one_for_one, .children = &audit_children },
    };

    // Parent app: phases, lifecycle hooks, env defaults and inclusion.
    var runner_args = Worker.Args{ .name = "runner_worker" };
    var runner_child = supervisor.ChildSpec.worker(Worker, &runner_args);
    runner_child.id = "runner_worker";
    const runner_children = [_]supervisor.ChildSpec{runner_child};
    var prepare_args = PhaseArgs{ .log = &log, .label = "runner.prepare" };
    var warmup_args = PhaseArgs{ .log = &log, .label = "runner.warmup" };
    const runner_phases = [_]application.Phase{
        .{ .name = "prepare", .args = &prepare_args, .run = phaseRun },
        .{ .name = "warmup", .args = &warmup_args, .run = phaseRun },
    };
    var hook_ctx = HookCtx{ .log = &log };
    const runner_hooks = application.Hooks{
        .ctx = @ptrCast(&hook_ctx),
        .prep_stop = hookPrepStop,
        .stop = hookStop,
    };
    const runner = application.App{
        .name = "runner",
        .description = "task runner with lifecycle hooks",
        .version = "0.2.0",
        .start_type = .transient,
        .included = &.{"audit"},
        .env = &.{
            .{ .key = "runner.label", .value = "default" },
            .{ .key = "runner.stage", .value = "default" },
            .{ .key = "runner.work_ms", .value = "40" },
        },
        .phases = &runner_phases,
        .hooks = runner_hooks,
        .spec = .{ .strategy = .one_for_one, .children = &runner_children },
    };

    // Supplied out of order: ensureAllStarted starts included apps first.
    try application.ensureAllStarted(node, &.{ runner, audit });
    node.log.info("started: runner={} audit={}", .{
        application.isRunning(node, "runner"), application.isRunning(node, "audit"),
    });

    const rinfo = application.info(node, "runner") orelse return error.NoRunnerInfo;
    const top = rinfo.top orelse return error.NoTopSupervisor;
    hook_ctx.top = top;
    node.log.info("runner state={s} phases={d}/{d} top={f}", .{
        @tagName(rinfo.state), rinfo.phases_completed, rinfo.phases_total, top,
    });
    for (rinfo.included) |name| {
        node.log.info("runner includes {s}: running={}", .{ name, application.isRunning(node, name) });
    }
    if (application.info(node, "audit")) |ainfo| {
        node.log.info("audit included_by={?s} state={s}", .{ ainfo.included_by, @tagName(ainfo.state) });
    }

    const apps = try application.whichApplications(node, alloc);
    defer freeAppInfos(alloc, apps);
    for (apps) |ai| {
        node.log.info("whichApplications: {s} {s} (phases {d}/{d})", .{
            ai.name, @tagName(ai.state), ai.phases_completed, ai.phases_total,
        });
    }

    // Layered env: runtime overrides config, config overrides App.env.
    const keys = [_][]const u8{ "runner.label", "runner.stage", "runner.work_ms" };
    for (keys) |key| {
        const value = application.getAppEnv(node, "runner", key, alloc) orelse return error.MissingAppEnv;
        defer alloc.free(value);
        node.log.info("env {s} = {s}", .{ key, value });
    }

    // An included app cannot be stopped directly while its parent runs.
    if (application.stop(node, "audit", 1000)) |_| {
        return error.IncludedStopAllowed;
    } else |err| {
        node.log.info("direct stop of included app rejected: {s}", .{@errorName(err)});
    }

    const worker = node.whereis("runner_worker") orelse return error.NoWorker;
    const run_req: Worker.Request = .{ .run = "task-1" };
    const handled = try WorkerSrv.call(node, worker, run_req, 1000);
    node.log.info("runner_worker handled {d} task(s)", .{handled.jobs});
    node.log.info("audit_worker alive={}", .{node.whereis("audit_worker") != null});

    // Stopping the parent stops the included apps as a unit.
    try application.stop(node, "runner", 3000);
    node.log.info("after stop: runner={} audit={}", .{
        application.isRunning(node, "runner"), application.isRunning(node, "audit"),
    });

    node.log.info("lifecycle order ({d} events):", .{log.len});
    for (log.items()) |ev| node.log.info("  {s}", .{ev});
}
