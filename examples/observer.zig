//! otpz observer demo: a supervised application with an event producer and a
//! subscriber, started alongside the embedded observer.
//!
//!     zig build run-observer -- [--listen 127.0.0.1:9911] [--seconds 30] [--read-only]
//!
//! Open http://127.0.0.1:9911 in a browser, or query the JSON API:
//!     curl http://127.0.0.1:9911/api/node
//!     curl http://127.0.0.1:9911/api/processes
//!     curl http://127.0.0.1:9911/api/applications
const std = @import("std");
const otp = @import("otpz");
const runtime = otp.runtime;
const gen_server = otp.gen_server;
const supervisor = otp.supervisor;
const application = otp.application;
const observer = otp.observer;
const Node = otp.Node;
const Pid = otp.Pid;

const EVENT_NAME = "demo.tick";

const Worker = struct {
    pub const State = struct {
        ticks: u32 = 0,
        token: otp.Ref = 0,
    };
    pub const Args = struct {
        name: ?[]const u8 = null,
        token: otp.Ref = 0,
    };
    pub const Request = union(enum) { stats };
    pub const Msg = union(enum) { tick };
    pub const Reply = u32;

    pub fn init_ctx(alloc: std.mem.Allocator, ctx: *gen_server.Context, args: Args) !State {
        _ = alloc;
        if (args.name) |n| try ctx.node.registerName(ctx.selfPid(), n);
        return .{ .token = args.token };
    }

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        _ = ctx;
        _ = from;
        _ = ref;
        switch (req) {
            .stats => return .{ .reply = state.ticks },
        }
    }

    pub fn handle_cast(state: *State, ctx: *gen_server.Context, msg: Msg) !gen_server.CastAction {
        switch (msg) {
            .tick => {
                state.ticks += 1;
                try otp.events.sendEvent(ctx.node, EVENT_NAME, state.token, .{ .tick = state.ticks });
            },
        }
        return .ok;
    }
};
const WorkerSrv = gen_server.Server(Worker);

const Subscriber = struct {
    pub const State = struct { received: u32 = 0 };
    pub const Args = struct { name: ?[]const u8 = null };
    pub const EventMsg = struct { tick: u32 };

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: void) !gen_server.CallAction(void) {
        _ = .{ state, ctx, from, ref, req };
        return .noreply;
    }

    pub fn init_ctx(alloc: std.mem.Allocator, ctx: *gen_server.Context, args: Args) !State {
        _ = alloc;
        if (args.name) |n| try ctx.node.registerName(ctx.selfPid(), n);
        try ctx.node.monitorEvent(ctx.selfPid(), .{ .node = ctx.node.id, .name = EVENT_NAME });
        return .{};
    }

    pub fn handle_event(state: *State, ctx: *gen_server.Context, from: Pid, event: otp.Event, timestamp: i64, msg: EventMsg) !gen_server.CastAction {
        _ = from;
        _ = event;
        _ = timestamp;
        state.received += 1;
        ctx.node.log.info("subscriber got tick {d} (received {d})", .{ msg.tick, state.received });
        return .ok;
    }
};
const SubSrv = gen_server.Server(Subscriber);

fn sleepMs(io: std.Io, ms: u64) void {
    std.Io.sleep(io, .fromMilliseconds(@intCast(ms)), .awake) catch {};
}

pub fn main(init: std.process.Init) !void {
    var gpa_state: std.heap.SafeAllocator = .init(init.gpa, .{});
    defer _ = gpa_state.deinit();
    const alloc = gpa_state.allocator();
    const io = init.io;

    var listen: []const u8 = "127.0.0.1:9911";
    var seconds: u64 = 30;
    var read_only = false;
    var args_it = std.process.Args.Iterator.init(init.minimal.args);
    _ = args_it.next(); // program name
    while (args_it.next()) |arg| {
        if (std.mem.startsWith(u8, arg, "--listen=")) {
            listen = arg["--listen=".len..];
        } else if (std.mem.eql(u8, arg, "--listen")) {
            listen = args_it.next() orelse return error.MissingListenValue;
        } else if (std.mem.startsWith(u8, arg, "--seconds=")) {
            seconds = try std.fmt.parseInt(u64, arg["--seconds=".len..], 10);
        } else if (std.mem.eql(u8, arg, "--seconds")) {
            const v = args_it.next() orelse return error.MissingSecondsValue;
            seconds = try std.fmt.parseInt(u64, v, 10);
        } else if (std.mem.eql(u8, arg, "--read-only")) {
            read_only = true;
        } else if (std.mem.eql(u8, arg, "--help") or std.mem.eql(u8, arg, "-h")) {
            std.debug.print("usage: run-observer [--listen host:port] [--seconds N] [--read-only]\n", .{});
            return;
        }
    }

    const node = try Node.init(alloc, io, "observer_demo@127.0.0.1:49520", .{
        .log_level = .info,
        .log_sink = .stderr,
    });
    defer node.deinit();

    // The event is registered up front so both children can reference it.
    const token = try otp.events.registerEvent(node, EVENT_NAME);

    const wargs = Worker.Args{ .name = "demo_worker", .token = token };
    var wc = supervisor.ChildSpec.worker(Worker, &wargs);
    wc.id = "worker";
    const sargs = Subscriber.Args{ .name = "demo_subscriber" };
    var sc = supervisor.ChildSpec.worker(Subscriber, &sargs);
    sc.id = "subscriber";
    const children = [_]supervisor.ChildSpec{ wc, sc };

    const demo_app = application.App{
        .name = "obs_demo",
        .description = "observer demo application",
        .version = "0.1.0",
        .start_type = .transient,
        .env = &.{
            .{ .key = "obs_demo.event", .value = EVENT_NAME },
        },
        .spec = .{
            .strategy = .one_for_one,
            .max_restarts = 5,
            .max_seconds = 5,
            .children = &children,
        },
    };
    try application.ensureAllStarted(node, &.{demo_app});

    const server = try observer.Server.start(node, .{
        .listen = listen,
        .read_only = read_only,
    });
    defer server.deinit();

    std.debug.print("observer demo running at http://{s} (Ctrl-C or --seconds to stop)\n", .{listen});

    const worker = node.whereis("demo_worker") orelse return error.WorkerMissing;
    var elapsed: u64 = 0;
    while (seconds == 0 or elapsed < seconds) : (elapsed += 1) {
        sleepMs(io, 1000);
        const tick_msg: Worker.Msg = .tick;
        _ = runtime.cast(worker, tick_msg);
        if (elapsed % 5 == 0) {
            const stats_req: Worker.Request = .stats;
            node.log.info("demo heartbeat {d}s: ticks={d}", .{ elapsed, (WorkerSrv.call(node, worker, stats_req, 1000) catch 0) });
        }
    }

    try application.stop(node, "obs_demo", 3000);
}
