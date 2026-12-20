//! Ping benchmarks aligned with ergo-services/benchmarks/ping.
//!
//! Ports the four upstream scenarios:
//!   --local11    1 process -> 1 local process (default 3M messages)
//!   --localNN    NCPU processes -> NCPU local processes (default 1M each)
//!   --network11  1 process -> 1 remote process over TCP (default 3M)
//!   --networkNN  NCPU processes -> NCPU remote processes over TCP (1M each)
//!
//! Flags: --quick (small counts for smoke tests), --messages N (override the
//! per-process message count), --senders N (override the N-N sender count),
//! --help. With no scenario flag all four scenarios run.
//!
//! Run with: `zig build bench-ping -- [flags]`.
//!
//! Adaptation notes relative to the Go upstream:
//! - otpz runs processes on a single cooperative scheduler thread, so a
//!   sender yields back to the scheduler every 64 messages (the scheduler's
//!   per-turn receive budget). Without yielding the receiver would never run
//!   and the 4096-entry mailbox would fill and drop messages.
//! - otpz has no remote process spawning. Network pongs are pre-registered on
//!   the server node (`pong_0..`) and reached by name over the TCP wire
//!   protocol. Each network batch is followed by a `count` call on the same
//!   connection, which acts as a FIFO barrier and keeps the remote mailbox
//!   bounded while still measuring steady-state message delivery.
const std = @import("std");
const otp = @import("otpz");
const Allocator = std.mem.Allocator;
const Node = otp.Node;
const Pid = otp.Pid;
const gen_server = otp.gen_server;
const runtime = otp.runtime;

const COOKIE = "otpz-bench-cookie";
const LOCAL_BATCH: u64 = 64;
const NETWORK_BATCH: u64 = 2048;

fn nowNs(io: std.Io) i96 {
    return std.Io.Timestamp.now(io, .awake).nanoseconds;
}

const Mode = enum { local, network };

// ---------------------------------------------------------------------------
// Pong: counts received messages; `count` call is the completion barrier.
// ---------------------------------------------------------------------------

const Pong = struct {
    pub const State = struct { received: u64 = 0 };
    pub const Request = union(enum) { count };
    pub const Reply = u64;
    pub const Msg = u64;

    pub fn init(alloc: Allocator, args: void) !State {
        _ = alloc;
        _ = args;
        return .{};
    }

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        _ = ctx;
        _ = from;
        _ = ref;
        switch (req) {
            .count => return .{ .reply = state.received },
        }
    }

    pub fn handle_info(state: *State, ctx: *gen_server.Context, from: Pid, msg: Msg) !gen_server.CastAction {
        _ = ctx;
        _ = from;
        _ = msg;
        state.received += 1;
        return .ok;
    }
};
const PongSrv = gen_server.Server(Pong);

// ---------------------------------------------------------------------------
// Coordination messages / result types
// ---------------------------------------------------------------------------

const CoordMsg = union(enum) {
    ready: u32,
    done: struct { index: u32, received: u64 },
    failed: struct { index: u32, code: u8 },
};

const Result = struct {
    finished: bool,
    failed: bool,
    fail_code: u8,
    elapsed_ns: u64,
    total_msgs: u64,
    received_msgs: u64,
};

// ---------------------------------------------------------------------------
// Pinger: sends `count` messages to its local pong or remote `pong_{index}`.
// ---------------------------------------------------------------------------

const Pinger = struct {
    pub const Args = struct {
        mode: Mode,
        index: u32,
        count: u64,
        remote_id: u32 = 0,
        batch: u64,
        coordinator: Pid,
    };

    pub const State = struct {
        mode: Mode,
        index: u32,
        count: u64,
        remote_id: u32 = 0,
        batch: u64,
        coordinator: Pid,
        pong: ?Pid = null,
        pong_name_buf: [32]u8 = undefined,
        pong_name_len: usize = 0,
    };

    pub const Msg = u64;
    pub const Request = void;
    pub const Reply = void;

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        _ = .{ state, ctx, from, ref, req };
        return .{ .reply = {} };
    }

    pub fn init_ctx(alloc: Allocator, ctx: *gen_server.Context, args: Args) !State {
        _ = alloc;
        var st = State{
            .mode = args.mode,
            .index = args.index,
            .count = args.count,
            .remote_id = args.remote_id,
            .batch = args.batch,
            .coordinator = args.coordinator,
        };
        if (args.mode == .local) {
            st.pong = try PongSrv.spawn(ctx.node, {}, .{});
        } else {
            const name = try std.fmt.bufPrint(&st.pong_name_buf, "pong_{d}", .{args.index});
            st.pong_name_len = name.len;
        }
        _ = ctx.send(args.coordinator, CoordMsg{ .ready = args.index });
        return st;
    }

    pub fn handle_info(state: *State, ctx: *gen_server.Context, from: Pid, msg: Msg) !gen_server.CastAction {
        _ = from;
        _ = msg;
        const received = sendLoop(state, ctx) catch |err| {
            _ = ctx.send(state.coordinator, CoordMsg{ .failed = .{ .index = state.index, .code = failCode(err) } });
            return .ok;
        };
        _ = ctx.send(state.coordinator, CoordMsg{ .done = .{ .index = state.index, .received = received } });
        return .ok;
    }

    fn sendLoop(state: *const State, ctx: *gen_server.Context) !u64 {
        const node = ctx.node;
        const value: u64 = 1;
        if (state.mode == .local) {
            const pong = state.pong orelse return error.NoPong;
            var sent: u64 = 0;
            while (sent < state.count) {
                const upto = @min(state.batch, state.count - sent);
                var i: u64 = 0;
                while (i < upto) : (i += 1) {
                    if (!runtime.send(pong, value)) return error.SendFailed;
                }
                sent += upto;
                runtime.yield(node);
            }
            const req: Pong.Request = .count;
            const got = PongSrv.call(node, pong, req, 30000) catch return error.CountCallFailed;
            if (got != state.count) return error.CountMismatch;
            return got;
        }
        const name = state.pong_name_buf[0..state.pong_name_len];
        var sent: u64 = 0;
        var received: u64 = 0;
        while (sent < state.count) {
            const upto = @min(state.batch, state.count - sent);
            var i: u64 = 0;
            while (i < upto) : (i += 1) {
                if (!runtime.sendByName(node, state.remote_id, name, .send, value)) return error.SendFailed;
            }
            sent += upto;
            const req: Pong.Request = .count;
            received = runtime.callByName(node, state.remote_id, name, req, u64, 30000, node.alloc) catch return error.CountCallFailed;
            if (received != sent) return error.CountMismatch;
        }
        return received;
    }

    fn failCode(err: anyerror) u8 {
        return switch (err) {
            error.SendFailed => 1,
            error.NoPong => 2,
            error.CountCallFailed => 3,
            error.CountMismatch => 4,
            else => 255,
        };
    }
};
const PingerSrv = gen_server.Server(Pinger);

// ---------------------------------------------------------------------------
// Coordinator: spawns pingers, starts them together and records timings.
// ---------------------------------------------------------------------------

const Coordinator = struct {
    pub const Args = struct {
        mode: Mode,
        senders: usize,
        count: u64,
        remote_id: u32 = 0,
        batch: u64,
    };

    pub const State = struct {
        mode: Mode,
        senders: usize,
        count: u64,
        remote_id: u32 = 0,
        batch: u64,
        pingers: std.ArrayList(Pid) = .empty,
        ready: usize = 0,
        accounted: usize = 0,
        failed: bool = false,
        fail_code: u8 = 0,
        received_total: u64 = 0,
        start_ns: i96 = 0,
        elapsed_ns: u64 = 0,
        finished: bool = false,
    };

    pub const Request = union(enum) { stats };
    pub const Reply = Result;
    pub const Msg = CoordMsg;

    pub fn init_ctx(alloc: Allocator, ctx: *gen_server.Context, args: Args) !State {
        var st = State{
            .mode = args.mode,
            .senders = args.senders,
            .count = args.count,
            .remote_id = args.remote_id,
            .batch = args.batch,
        };
        const coordinator = ctx.selfPid();
        var i: usize = 0;
        while (i < args.senders) : (i += 1) {
            const pargs = Pinger.Args{
                .mode = args.mode,
                .index = @intCast(i),
                .count = args.count,
                .remote_id = args.remote_id,
                .batch = args.batch,
                .coordinator = coordinator,
            };
            const pid = try PingerSrv.spawn(ctx.node, pargs, .{});
            try st.pingers.append(alloc, pid);
        }
        return st;
    }

    pub fn deinit(state: *State, alloc: Allocator) void {
        state.pingers.deinit(alloc);
    }

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        _ = ctx;
        _ = from;
        _ = ref;
        switch (req) {
            .stats => return .{ .reply = .{
                .finished = state.finished,
                .failed = state.failed,
                .fail_code = state.fail_code,
                .elapsed_ns = state.elapsed_ns,
                .total_msgs = state.count * @as(u64, @intCast(state.senders)),
                .received_msgs = state.received_total,
            } },
        }
    }

    pub fn handle_info(state: *State, ctx: *gen_server.Context, from: Pid, msg: Msg) !gen_server.CastAction {
        _ = from;
        switch (msg) {
            .ready => {
                state.ready += 1;
                if (state.ready == state.senders and state.start_ns == 0) {
                    state.start_ns = nowNs(ctx.io());
                    for (state.pingers.items) |pid| {
                        _ = ctx.send(pid, @as(u64, 1));
                    }
                }
            },
            .done => |d| {
                state.received_total += d.received;
                state.accounted += 1;
                if (state.accounted == state.senders) finish(state, ctx.io());
            },
            .failed => |f| {
                if (!state.failed) {
                    state.failed = true;
                    state.fail_code = f.code;
                }
                state.accounted += 1;
                if (state.accounted == state.senders) finish(state, ctx.io());
            },
        }
        return .ok;
    }

    fn finish(state: *State, io: std.Io) void {
        const delta = nowNs(io) - state.start_ns;
        state.elapsed_ns = if (delta > 0) @intCast(delta) else 0;
        state.finished = true;
    }
};
const CoordinatorSrv = gen_server.Server(Coordinator);

// ---------------------------------------------------------------------------
// Scenarios
// ---------------------------------------------------------------------------

const Scenario = struct {
    label: []const u8,
    canonical: []const u8,
    senders: usize,
    count: u64,
    batch: u64,
    node_a: []const u8,
    node_b: []const u8 = "",
    listen: []const u8 = "",
};

fn printResult(sc: Scenario, res: Result) void {
    const total: u64 = sc.count * @as(u64, @intCast(sc.senders));
    const elapsed_ns: u64 = if (res.elapsed_ns > 0) res.elapsed_ns else 1;
    const elapsed_f: f64 = @floatFromInt(elapsed_ns);
    const total_f: f64 = @floatFromInt(total);
    const ns_per_op = elapsed_f / total_f;
    const ops_per_sec = total_f * @as(f64, @floatFromInt(std.time.ns_per_s)) / elapsed_f;
    if (res.failed) {
        std.debug.print("ping failed: fail_code={d}\n", .{res.fail_code});
    }
    std.debug.print("received {d} messages. {d:>12.1} msg/sec\n", .{ res.received_msgs, ops_per_sec });
    std.debug.print("{s:<30} {d:>10} ops  {d:>12.1} ns/op  {d:>12.1} ops/s\n", .{ sc.canonical, total, ns_per_op, ops_per_sec });
    std.debug.print("-------------------------- {s} (end) ----------------------------------\n", .{sc.label});
}

fn waitResult(node: *Node, io: std.Io, coord: Pid, expected_total: u64) !Result {
    var polls: usize = 0;
    while (polls < 600_000) : (polls += 1) {
        const req: Coordinator.Request = .stats;
        const res = try CoordinatorSrv.call(node, coord, req, 5000);
        if (res.finished) {
            if (!res.failed and res.received_msgs != expected_total) {
                std.debug.print("ping count mismatch: expected {d}, got {d}\n", .{ expected_total, res.received_msgs });
                return error.CountMismatch;
            }
            return res;
        }
        std.Io.sleep(io, .fromMilliseconds(1), .awake) catch {};
    }
    return error.PingTimeout;
}

fn runLocal(alloc: Allocator, io: std.Io, sc: Scenario) !void {
    std.debug.print("-------------------------- {s} (start) ----------------------------------\n", .{sc.label});
    std.debug.print("BENCHMARK: {d} process(es) send {d} messages each to {d} process(es) (batch {d})\n", .{ sc.senders, sc.count, sc.senders, sc.batch });
    const node = try Node.init(alloc, io, sc.node_a, .{ .log_sink = .none, .log_level = .err });
    defer node.deinit();
    const coord = try CoordinatorSrv.spawn(node, .{
        .mode = .local,
        .senders = sc.senders,
        .count = sc.count,
        .batch = sc.batch,
    }, .{});
    const res = try waitResult(node, io, coord, sc.count * @as(u64, @intCast(sc.senders)));
    printResult(sc, res);
    if (res.failed) return error.PingFailed;
}

fn runNetwork(alloc: Allocator, io: std.Io, sc: Scenario) !void {
    std.debug.print("-------------------------- {s} (start) ----------------------------------\n", .{sc.label});
    std.debug.print("BENCHMARK: {d} process(es) send {d} messages each to {d} remote process(es) (batch {d})\n", .{ sc.senders, sc.count, sc.senders, sc.batch });
    const pong_node = try Node.init(alloc, io, sc.node_b, .{
        .cookie = COOKIE,
        .listen = sc.listen,
        .log_sink = .none,
        .log_level = .err,
        .mailbox_max = 16384,
    });
    defer pong_node.deinit();
    {
        var name_buf: [32]u8 = undefined;
        var i: usize = 0;
        while (i < sc.senders) : (i += 1) {
            const name = try std.fmt.bufPrint(&name_buf, "pong_{d}", .{i});
            _ = try PongSrv.spawn(pong_node, {}, .{ .name = name });
        }
    }
    const ping_node = try Node.init(alloc, io, sc.node_a, .{
        .cookie = COOKIE,
        .log_sink = .none,
        .log_level = .err,
    });
    defer ping_node.deinit();
    const rid = try ping_node.dist.connect(sc.listen);
    const coord = try CoordinatorSrv.spawn(ping_node, .{
        .mode = .network,
        .senders = sc.senders,
        .count = sc.count,
        .remote_id = rid,
        .batch = sc.batch,
    }, .{});
    const res = try waitResult(ping_node, io, coord, sc.count * @as(u64, @intCast(sc.senders)));
    printResult(sc, res);
    if (res.failed) return error.PingFailed;
}

// ---------------------------------------------------------------------------
// CLI
// ---------------------------------------------------------------------------

const Options = struct {
    local11: bool = false,
    localNN: bool = false,
    network11: bool = false,
    networkNN: bool = false,
    count_11: u64 = 3_000_000,
    count_nn: u64 = 1_000_000,
    senders: usize = 0,
    quick: bool = false,
};

fn usage() void {
    std.debug.print(
        \\usage: zig build bench-ping -- [flags]
        \\  --local11     local 1->1 benchmark (default 3M messages)
        \\  --localNN     local NCPU->NCPU benchmark (default 1M each)
        \\  --network11   network 1->1 benchmark over TCP (default 3M)
        \\  --networkNN   network NCPU->NCPU benchmark over TCP (default 1M each)
        \\  --messages N  override per-process message count
        \\  --senders N   override N-N sender count (default: CPU count)
        \\  --quick       smaller counts for smoke testing
        \\  --help        show this help
        \\
    , .{});
}

pub fn main(init: std.process.Init) !void {
    var gpa_state: std.heap.SafeAllocator = .init(init.gpa, .{});
    defer {
        _ = gpa_state.deinit();
    }
    const alloc = gpa_state.allocator();
    const io = init.io;
    const argv = try init.minimal.args.toSlice(init.arena.allocator());

    var opts = Options{};
    var arg_i: usize = 1;
    while (arg_i < argv.len) : (arg_i += 1) {
        const arg = argv[arg_i];
        if (std.mem.eql(u8, arg, "--local11")) {
            opts.local11 = true;
        } else if (std.mem.eql(u8, arg, "--localNN")) {
            opts.localNN = true;
        } else if (std.mem.eql(u8, arg, "--network11")) {
            opts.network11 = true;
        } else if (std.mem.eql(u8, arg, "--networkNN")) {
            opts.networkNN = true;
        } else if (std.mem.eql(u8, arg, "--quick")) {
            opts.quick = true;
        } else if (std.mem.eql(u8, arg, "--messages")) {
            arg_i += 1;
            if (arg_i >= argv.len) return error.MissingArgument;
            const n = try std.fmt.parseInt(u64, argv[arg_i], 10);
            opts.count_11 = n;
            opts.count_nn = n;
        } else if (std.mem.eql(u8, arg, "--senders")) {
            arg_i += 1;
            if (arg_i >= argv.len) return error.MissingArgument;
            opts.senders = try std.fmt.parseInt(usize, argv[arg_i], 10);
        } else if (std.mem.eql(u8, arg, "--help") or std.mem.eql(u8, arg, "-h")) {
            usage();
            return;
        } else {
            std.debug.print("unknown option: {s}\n", .{arg});
            usage();
            return error.InvalidArgument;
        }
    }
    if (opts.quick) {
        if (opts.count_11 == 3_000_000) opts.count_11 = 200_000;
        if (opts.count_nn == 1_000_000) opts.count_nn = 50_000;
    }
    if (opts.count_11 == 0 or opts.count_nn == 0) return error.InvalidArgument;

    const all = !opts.local11 and !opts.localNN and !opts.network11 and !opts.networkNN;
    const cpu_count: usize = blk: {
        const n = std.Thread.getCpuCount() catch 1;
        break :blk if (n == 0) 1 else n;
    };
    const nn_senders = if (opts.senders > 0) opts.senders else cpu_count;

    std.debug.print("otpz ping benchmark (Zig {s}), CPUs: {d}\n", .{ zig_version_string, cpu_count });
    std.debug.print("scenarios: local11/localNN/network11/networkNN, batch local={d} network={d}\n", .{ LOCAL_BATCH, NETWORK_BATCH });

    if (opts.local11 or all) {
        try runLocal(alloc, io, .{
            .label = "LOCAL 1-1",
            .canonical = "ping.local11",
            .senders = 1,
            .count = opts.count_11,
            .batch = LOCAL_BATCH,
            .node_a = "node_local_11@127.0.0.1",
        });
    }
    if (opts.localNN or all) {
        try runLocal(alloc, io, .{
            .label = "LOCAL N-N",
            .canonical = "ping.localNN",
            .senders = nn_senders,
            .count = opts.count_nn,
            .batch = LOCAL_BATCH,
            .node_a = "node_local_NN@127.0.0.1",
        });
    }
    if (opts.network11 or all) {
        try runNetwork(alloc, io, .{
            .label = "NETWORK 1-1",
            .canonical = "ping.network11",
            .senders = 1,
            .count = opts.count_11,
            .batch = NETWORK_BATCH,
            .node_a = "node_network_11_n1@127.0.0.1",
            .node_b = "node_network_11_n2@127.0.0.1:49532",
            .listen = "127.0.0.1:49532",
        });
    }
    if (opts.networkNN or all) {
        try runNetwork(alloc, io, .{
            .label = "NETWORK N-N",
            .canonical = "ping.networkNN",
            .senders = nn_senders,
            .count = opts.count_nn,
            .batch = NETWORK_BATCH,
            .node_a = "node_network_NN_n1@127.0.0.1",
            .node_b = "node_network_NN_n2@127.0.0.1:49542",
            .listen = "127.0.0.1:49542",
        });
    }
    std.debug.print("\ndone.\n", .{});
}

const zig_version_string = @import("builtin").zig_version_string;
