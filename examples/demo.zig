//! otpz demo: supervised application, gen_server calls/casts, crash recovery,
//! hot code upgrade and metrics.
const std = @import("std");
const otp = @import("otpz");
const runtime = otp.runtime;
const gen_server = otp.gen_server;
const supervisor = otp.supervisor;
const application = otp.application;
const hotload = otp.hotload;
const Node = runtime.Node;
const Pid = otp.Pid;
const ExitReason = otp.ExitReason;

const Counter = struct {
    pub const State = struct { n: i64 = 0 };
    pub const Args = struct { start: i64 = 0 };
    pub const Request = union(enum) { add: i64, get, crash };
    pub const Msg = union(enum) { reset, add_async: i64 };
    pub const Reply = i64;

    pub fn init(alloc: std.mem.Allocator, args: Args) !State {
        _ = alloc;
        return .{ .n = args.start };
    }
    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        _ = ctx;
        _ = from;
        _ = ref;
        switch (req) {
            .add => |d| {
                state.n += d;
                return .{ .reply = state.n };
            },
            .get => return .{ .reply = state.n },
            .crash => return error.Boom,
        }
    }
    pub fn handle_cast(state: *State, ctx: *gen_server.Context, msg: Msg) !gen_server.CastAction {
        _ = ctx;
        switch (msg) {
            .reset => state.n = 0,
            .add_async => |d| state.n += d,
        }
        return .ok;
    }
};
const CounterSrv = gen_server.Server(Counter);

// ---- hot-loadable module ---------------------------------------------------

const HotV1 = struct {
    pub const name = "hot_counter";
    pub const State = struct { n: i64 = 0 };
    pub const Args = struct { start: i64 = 0 };
    pub const Request = union(enum) { add: i64, get };
    pub const Reply = i64;
    pub fn init(alloc: std.mem.Allocator, args: Args) !State {
        _ = alloc;
        return .{ .n = args.start };
    }
    pub fn handle_call(state: *State, ctx: *hotload.Ctx, req: Request) !gen_server.CallAction(Reply) {
        _ = ctx;
        switch (req) {
            .add => |d| {
                state.n += d;
                return .{ .reply = state.n };
            },
            .get => return .{ .reply = state.n },
        }
    }
};

const HotV2 = struct {
    pub const name = "hot_counter";
    pub const State = struct { n: i64 = 0, version_bonus: i64 = 0 };
    pub const Args = struct { start: i64 = 0 };
    pub const Request = union(enum) { add: i64, get };
    pub const Reply = i64;
    pub fn init(alloc: std.mem.Allocator, args: Args) !State {
        _ = alloc;
        return .{ .n = args.start };
    }
    pub fn handle_call(state: *State, ctx: *hotload.Ctx, req: Request) !gen_server.CallAction(Reply) {
        _ = ctx;
        switch (req) {
            .add => |d| {
                state.n += d;
                return .{ .reply = state.n };
            },
            .get => return .{ .reply = state.n + state.version_bonus },
        }
    }
    pub fn migrate(alloc: std.mem.Allocator, old_vsn: u64, old_state: []const u8) !State {
        _ = old_vsn;
        const old = try otp.edf.decode(HotV1.State, alloc, old_state);
        defer otp.edf.deinit(HotV1.State, alloc, old);
        return .{ .n = old.n, .version_bonus = 1000 };
    }
};

const hot_v1 = hotload.module(HotV1);
const hot_v2 = hotload.module(HotV2);

fn sleepMs(io: std.Io, ms: u64) void {
    std.Io.sleep(io, .fromMilliseconds(@intCast(ms)), .awake) catch {};
}

pub fn main(init: std.process.Init) !void {
    var gpa_state: std.heap.SafeAllocator = .init(init.gpa, .{});
    defer {
        _ = gpa_state.deinit();
    }
    const alloc = gpa_state.allocator();
    const io = init.io;

    const node = try Node.init(alloc, io, "demo@127.0.0.1:49160", .{
        .log_level = .info,
        .log_sink = .stderr,
    });
    defer node.deinit();

    // ---- application with a supervised pair of counters --------------------
    const a1 = Counter.Args{ .start = 0 };
    const a2 = Counter.Args{ .start = 100 };
    var c1 = supervisor.ChildSpec.worker(Counter, &a1);
    c1.id = "counter_a";
    var c2 = supervisor.ChildSpec.worker(Counter, &a2);
    c2.id = "counter_b";
    const children = [_]supervisor.ChildSpec{ c1, c2 };
    const demo_app = application.App{
        .name = "demo_app",
        .description = "otpz demo application",
        .version = "0.1.0",
        .start_type = .temporary,
        .env = &.{.{ .key = "DEMO_GREETING", .value = "hello from otpz" }},
        .spec = .{ .strategy = .one_for_one, .max_restarts = 5, .max_seconds = 5, .children = &children },
    };
    try application.ensureAllStarted(node, &.{demo_app});
    std.debug.print("app running: {}\n", .{application.isRunning(node, "demo_app")});
    const greeting = application.getEnv(node, "DEMO_GREETING", alloc).?;
    defer alloc.free(greeting);
    std.debug.print("env: {s}\n", .{greeting});

    const top = application.info(node, "demo_app").?.top.?;
    const infos = try supervisor.whichChildren(top, alloc, 1000);
    defer {
        for (infos) |ci| alloc.free(ci.id);
        alloc.free(infos);
    }
    var counter_a: Pid = Pid.zero;
    for (infos) |ci| {
        std.debug.print("child {s}: pid {any} restart={s}\n", .{ ci.id, ci.pid.?, @tagName(ci.restart) });
        if (std.mem.eql(u8, ci.id, "counter_a")) counter_a = ci.pid.?;
    }
    const add_req: Counter.Request = .{ .add = 7 };
    std.debug.print("call add 7 -> {d}\n", .{try CounterSrv.call(node, counter_a, add_req, 1000)});
    const msg: Counter.Msg = .{ .add_async = 3 };
    _ = CounterSrv.cast(node, counter_a, msg);
    const get_req: Counter.Request = .get;
    std.debug.print("after cast get -> {d}\n", .{try CounterSrv.call(node, counter_a, get_req, 1000)});

    // Crash the child; the supervisor restarts it with fresh state.
    const crash_req: Counter.Request = .crash;
    _ = CounterSrv.call(node, counter_a, crash_req, 1000) catch {};
    sleepMs(io, 50);
    const infos2 = try supervisor.whichChildren(top, alloc, 1000);
    defer {
        for (infos2) |ci| alloc.free(ci.id);
        alloc.free(infos2);
    }
    for (infos2) |ci| {
        if (std.mem.eql(u8, ci.id, "counter_a")) {
            std.debug.print("counter_a restarted: old={any} new={any} value={d}\n", .{ counter_a, ci.pid.?, try CounterSrv.call(node, ci.pid.?, get_req, 1000) });
        }
    }

    // ---- hot code upgrade ---------------------------------------------------
    try hotload.load(node, hot_v1.name, 1, &hot_v1.vtable);
    const hot_args = HotV1.Args{ .start = 10 };
    const hot_pid = try hotload.start(node, hot_v1.name, hot_args, .{ .name = "hot_counter" });
    const hot_get_req: HotV1.Request = .get;
    const hot_add_req: HotV1.Request = .{ .add = 5 };
    std.debug.print("hot v1 get -> {d}\n", .{try hotload.call(node, hot_pid, hot_get_req, i64, 1000, alloc)});
    try hotload.load(node, hot_v2.name, 2, &hot_v2.vtable);
    const upgraded = try hotload.upgrade(node, hot_v2.name);
    std.debug.print("upgraded processes: {d}\n", .{upgraded});
    std.debug.print("hot v2 get (migrated) -> {d}\n", .{try hotload.call(node, hot_pid, hot_get_req, i64, 1000, alloc)});
    std.debug.print("hot v2 add 5 -> {d}\n", .{try hotload.call(node, hot_pid, hot_add_req, i64, 1000, alloc)});
    std.debug.print("purged old versions: {d}\n", .{hotload.purge(node, hot_v2.name)});

    // ---- metrics ------------------------------------------------------------
    const s = node.snapshot();
    std.debug.print("metrics: spawned={d} exited={d} sent={d} received={d} calls={d} restarts={d}\n", .{
        s.spawned, s.exited, s.messages_sent, s.messages_received, s.calls, s.restarts,
    });

    // ---- orderly shutdown ---------------------------------------------------
    try application.stop(node, "demo_app", 3000);
    std.debug.print("app stopped: {}\n", .{!application.isRunning(node, "demo_app")});
    _ = ExitReason;
}
