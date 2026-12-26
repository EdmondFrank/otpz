//! otpz benchmarks: EDF codec (mirroring ergo's net/edf/benchmarks_test.go)
//! plus runtime messaging and metrics micro-benchmarks.
//!
//! Run with: `zig build bench` (compiled ReleaseFast by default; pass
//! `-Doptimize=...` to override).
const std = @import("std");
const otp = @import("otpz");
const Allocator = std.mem.Allocator;
const gen_server = otp.gen_server;
const Node = otp.Node;
const Pid = otp.Pid;

// ---------------------------------------------------------------------------
// Generic EDF encode / decode / parse benchmark contexts
// ---------------------------------------------------------------------------

/// Mirrors Go Ergo's pooled `lib.TakeBuffer()` encode benchmark: the buffer is
/// reused across iterations, so this measures serialization rather than
/// allocating fresh pages for every payload.
fn Encode(comptime T: type) type {
    return struct {
        buf: *otp.edf.Buffer,
        value: T,

        fn run(c: *const @This()) anyerror!void {
            c.buf.reset();
            _ = try c.buf.encode(c.value);
        }
    };
}

fn Decode(comptime T: type) type {
    return struct {
        alloc: Allocator,
        encoded: []u8,

        fn run(c: *const @This()) anyerror!void {
            const v = try otp.edf.decode(T, c.alloc, c.encoded);
            otp.edf.deinit(T, c.alloc, v);
        }
    };
}

const Worker = struct {
    name: []const u8,
    pid: Pid,
    n: u32,
    flag: bool,
    ratio: f64,
};

const TagMsg = union(enum) {
    ping,
    set: i64,
    tag: struct { name: []const u8, pid: Pid },
};

const Color = enum { red, green, blue };

// Shapes from ergo-services/benchmarks/serial (ComplexStructValue,
// NestedStructValue, map[string]...). Zig EDF has no std.HashMap encoder, so
// maps are represented as lists of {key, value} entries; the encoder/decoder
// still walks the same dynamic key/value shape.
const ProcessId = struct { node: []const u8, name: []const u8 };
const TagEntry = struct { key: []const u8, value: []const u8 };
const MapValue = struct { name: []const u8, id: i32 };
const MapEntry = struct { key: []const u8, value: MapValue };

const ComplexStruct = struct {
    name: []const u8,
    id: i32,
    tags: []const []const u8,
    metadata: []const TagEntry,
    pid: Pid,
    process_id: ProcessId,
};

const ComplexEntry = struct { key: []const u8, value: ComplexStruct };

const NestedStruct = struct {
    name: []const u8,
    id: i32,
    complex: ComplexStruct,
    complex_map: []const ComplexEntry,
    nested_map: []const TagEntry,
};

const Roundtrip = struct {
    alloc: Allocator,
    value: Worker,

    fn run(c: *const @This()) anyerror!void {
        const bytes = try otp.edf.encode(c.alloc, c.value);
        defer c.alloc.free(bytes);
        const v = try otp.edf.decode(Worker, c.alloc, bytes);
        otp.edf.deinit(Worker, c.alloc, v);
    }
};

const Parse = struct {
    alloc: Allocator,
    encoded: []u8,

    fn run(c: *const @This()) anyerror!void {
        var arena_state = std.heap.ArenaAllocator.init(c.alloc);
        defer arena_state.deinit();
        const tree = try otp.edf.parse(arena_state.allocator(), c.encoded);
        const n = tree.get("n") orelse return error.MissingField;
        switch (n) {
            .uint, .int => {},
            else => return error.UnexpectedTag,
        }
    }
};

fn benchString(bench: *const Bench, alloc: Allocator, enc_name: []const u8, dec_name: []const u8, value: []const u8) !void {
    var ebuf = otp.edf.Buffer.init(alloc);
    defer ebuf.deinit();
    const enc = Encode([]const u8){ .buf = &ebuf, .value = value };
    try bench.run(enc_name, &enc, Encode([]const u8).run, 1);
    const bytes = try otp.edf.encode(alloc, value);
    defer alloc.free(bytes);
    const dec = Decode([]const u8){ .alloc = alloc, .encoded = bytes };
    try bench.run(dec_name, &dec, Decode([]const u8).run, 1);
}

// ---------------------------------------------------------------------------
// Harness: auto-calibrated wall-clock timing
// ---------------------------------------------------------------------------

const Bench = struct {
    io: std.Io,
    warmup_ns: i96 = 25 * std.time.ns_per_ms,
    measure_ns: i96 = 200 * std.time.ns_per_ms,
    max_iters: u64 = 100_000_000,

    fn run(
        self: *const Bench,
        name: []const u8,
        ctx: anytype,
        comptime func: fn (@TypeOf(ctx)) anyerror!void,
        ops_per_iter: u64,
    ) !void {
        // Warmup.
        var iters: u64 = 0;
        var t0 = std.Io.Timestamp.now(self.io, .awake);
        while (true) {
            try func(ctx);
            iters += 1;
            const elapsed = t0.durationTo(std.Io.Timestamp.now(self.io, .awake)).nanoseconds;
            if (elapsed >= self.warmup_ns or iters >= 1_000_000) break;
        }

        // Measurement.
        iters = 0;
        t0 = std.Io.Timestamp.now(self.io, .awake);
        var elapsed: i96 = 0;
        while (true) {
            try func(ctx);
            iters += 1;
            if (iters < 64 or (iters & 0x3f) == 0) {
                elapsed = t0.durationTo(std.Io.Timestamp.now(self.io, .awake)).nanoseconds;
                if (elapsed >= self.measure_ns or iters >= self.max_iters) break;
            }
        }

        const total_ops: u64 = iters * ops_per_iter;
        const elapsed_f: f64 = @floatFromInt(if (elapsed > 0) elapsed else 1);
        const ops_f: f64 = @floatFromInt(total_ops);
        const ns_per_op = elapsed_f / ops_f;
        const ops_per_sec = ops_f * @as(f64, @floatFromInt(std.time.ns_per_s)) / elapsed_f;
        std.debug.print("{s:<30} {d:>10} ops  {d:>12.1} ns/op  {d:>12.1} ops/s\n", .{
            name, total_ops, ns_per_op, ops_per_sec,
        });
    }
};

// ---------------------------------------------------------------------------
// Runtime benchmark server
// ---------------------------------------------------------------------------

const Sink = struct {
    pub const State = struct { n: u64 = 0 };
    pub const Request = union(enum) { count };
    pub const Msg = union(enum) { noop, cont };
    pub const Reply = u64;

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
            .count => return .{ .reply = state.n },
        }
    }

    pub fn handle_cast(state: *State, ctx: *gen_server.Context, msg: Msg) !gen_server.CastAction {
        _ = ctx;
        switch (msg) {
            .noop => {
                state.n += 1;
                return .ok;
            },
            .cont => return .continue_,
        }
    }

    pub fn handle_continue(state: *State, ctx: *gen_server.Context) !gen_server.CastAction {
        _ = ctx;
        state.n += 1;
        return .ok;
    }
};

const SinkSrv = gen_server.Server(Sink);

const CastCtx = struct {
    node: *Node,
    pid: Pid,
    const batch: u64 = 128;

    fn run(c: *const @This()) anyerror!void {
        var i: usize = 0;
        while (i < batch) : (i += 1) {
            if (!SinkSrv.cast(c.node, c.pid, Sink.Msg.noop)) return error.CastFailed;
        }
        // Synchronous call behind the casts: drains the queue (FIFO mailbox).
        const n = try SinkSrv.call(c.node, c.pid, Sink.Request.count, 5000);
        _ = n;
    }
};

const CallCtx = struct {
    node: *Node,
    pid: Pid,

    fn run(c: *const @This()) anyerror!void {
        const n = try SinkSrv.call(c.node, c.pid, Sink.Request.count, 5000);
        _ = n;
    }
};

const NamedCallCtx = struct {
    node: *Node,

    fn run(c: *const @This()) anyerror!void {
        const req: Sink.Request = .count;
        const n = try otp.runtime.callByName(c.node, c.node.id, "sink", req, u64, 5000, c.node.alloc);
        _ = n;
    }
};

const SpawnCtx = struct {
    node: *Node,

    fn run(c: *const @This()) anyerror!void {
        const pid = try SinkSrv.spawn(c.node, {}, .{});
        c.node.stop(pid, otp.ExitReason.shutdown);
        _ = otp.runtime.waitDead(c.node, pid, 5000);
    }
};

const TimerScheduleCancelCtx = struct {
    node: *Node,
    pid: Pid,

    fn run(c: *const @This()) anyerror!void {
        const id = try c.node.sendAfter(60_000, .{ .pid = c.pid }, Sink.Msg.noop);
        if (!c.node.cancelTimer(id)) return error.CancelFailed;
    }
};

const TimerFireCtx = struct {
    node: *Node,
    pid: Pid,
    const batch: u64 = 64;

    fn run(c: *const @This()) anyerror!void {
        var i: usize = 0;
        while (i < batch) : (i += 1) {
            _ = try c.node.sendAfter(0, .{ .pid = c.pid }, Sink.Msg.noop);
        }
        // The first call yields so the scheduler fires the zero-delay timers;
        // the second is a FIFO barrier behind the timer messages.
        _ = try SinkSrv.call(c.node, c.pid, Sink.Request.count, 5000);
        _ = try SinkSrv.call(c.node, c.pid, Sink.Request.count, 5000);
    }
};

const ContinueCtx = struct {
    node: *Node,
    pid: Pid,
    const batch: u64 = 128;

    fn run(c: *const @This()) anyerror!void {
        var i: usize = 0;
        while (i < batch) : (i += 1) {
            if (!SinkSrv.cast(c.node, c.pid, Sink.Msg.cont)) return error.CastFailed;
        }
        _ = try SinkSrv.call(c.node, c.pid, Sink.Request.count, 5000);
    }
};

const KillCtx = struct {
    node: *Node,

    fn run(c: *const @This()) anyerror!void {
        const pid = try SinkSrv.spawn(c.node, {}, .{});
        c.node.kill(pid);
        if (!otp.runtime.waitDead(c.node, pid, 5000)) return error.KillFailed;
    }
};

// ---- v0.2.0: gen_statem, dynamic supervisors, applications and sys -------

const BenchMachine = struct {
    pub const StateName = enum { a, b };
    pub const State = struct { n: u64 = 0 };
    pub const Args = void;
    pub const Request = union(enum) { count };
    pub const Msg = enum { flip };
    pub const Reply = u64;
    pub const initial_state: StateName = .a;

    pub fn init(alloc: Allocator, args: Args) !State {
        _ = alloc;
        _ = args;
        return .{};
    }

    pub fn handle_event(state: StateName, data: *State, ctx: *otp.gen_statem.Context, event: otp.gen_statem.Event(@This())) !otp.gen_statem.Action(StateName, Reply) {
        _ = ctx;
        switch (event) {
            .call => |c| switch (c.request) {
                .count => return .{ .reply = data.n },
            },
            .cast => |m| switch (m) {
                .flip => {
                    data.n += 1;
                    return .{ .state = if (state == .a) .b else .a };
                },
            },
            .info, .down, .exit, .state_timeout, .event_timeout, .continue_ => return .{},
        }
        return .{};
    }
};
const BenchMachineSrv = otp.gen_statem.Machine(BenchMachine);

const GenStatemCastCtx = struct {
    node: *Node,
    pid: Pid,
    const batch: u64 = 128;

    fn run(c: *const @This()) anyerror!void {
        var i: usize = 0;
        while (i < batch) : (i += 1) {
            if (!BenchMachineSrv.cast(c.node, c.pid, BenchMachine.Msg.flip)) return error.CastFailed;
        }
        _ = try BenchMachineSrv.call(c.node, c.pid, BenchMachine.Request.count, 5000);
    }
};

const DynSupCtx = struct {
    node: *Node,
    sup: Pid,

    fn run(c: *const @This()) anyerror!void {
        var spec = otp.supervisor.ChildSpec.worker(Sink, null);
        spec.id = "dyn";
        spec.shutdown_ms = 100;
        _ = try otp.supervisor.startDynamicChild(c.node, c.sup, spec, 5000);
        try otp.supervisor.terminateChildById(c.node, c.sup, "dyn", 5000);
        try otp.supervisor.deleteChild(c.node, c.sup, "dyn", 5000);
    }
};

const bench_app = otp.application.App{ .name = "bench_app" };

const AppCycleCtx = struct {
    node: *Node,

    fn run(c: *const @This()) anyerror!void {
        try otp.application.start(c.node, bench_app);
        try otp.application.stop(c.node, bench_app.name, 5000);
    }
};

const SysStatusCtx = struct {
    node: *Node,
    pid: Pid,

    fn run(c: *const @This()) anyerror!void {
        var arena_state = std.heap.ArenaAllocator.init(c.node.alloc);
        defer arena_state.deinit();
        const status = try otp.sys.getStatus(c.node, c.pid, 5000, arena_state.allocator());
        _ = status;
    }
};

const SysStateCtx = struct {
    node: *Node,
    pid: Pid,

    fn run(c: *const @This()) anyerror!void {
        var arena_state = std.heap.ArenaAllocator.init(c.node.alloc);
        defer arena_state.deinit();
        const state = try otp.sys.getState(c.node, c.pid, Sink.State, 5000, arena_state.allocator());
        _ = state;
    }
};

const SysSuspendCtx = struct {
    node: *Node,
    pid: Pid,

    fn run(c: *const @This()) anyerror!void {
        try otp.sys.@"suspend"(c.node, c.pid, 5000);
        try otp.sys.@"resume"(c.node, c.pid, 5000);
    }
};

const SysTraceCtx = struct {
    node: *Node,
    pid: Pid,

    fn run(c: *const @This()) anyerror!void {
        try otp.sys.trace(c.node, c.pid, true, 5000);
        if (!SinkSrv.cast(c.node, c.pid, Sink.Msg.noop)) return error.CastFailed;
        _ = try SinkSrv.call(c.node, c.pid, Sink.Request.count, 5000);
        var arena_state = std.heap.ArenaAllocator.init(c.node.alloc);
        defer arena_state.deinit();
        const events = try otp.sys.getLog(c.node, c.pid, 5000, arena_state.allocator());
        _ = events;
        try otp.sys.trace(c.node, c.pid, false, 5000);
    }
};

/// Runs the runtime benchmarks inside a process fiber so timings reflect
/// fiber-to-fiber messaging (pooled payloads, direct slot completion).
const RuntimeDriver = struct {
    pub const Args = struct { bench: *const Bench, node: *Node };
    pub const State = Args;
    pub const Request = void;
    pub const Reply = u32;

    pub fn init(alloc: Allocator, args: Args) !State {
        _ = alloc;
        return args;
    }

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: void) !gen_server.CallAction(Reply) {
        _ = ctx;
        _ = from;
        _ = ref;
        _ = req;
        var fails: u32 = 0;
        const bench = state.bench;
        const node = state.node;
        const sink = node.whereis("sink") orelse return .{ .reply = 1 };
        const cast_ctx = CastCtx{ .node = node, .pid = sink };
        bench.run("runtime.cast", &cast_ctx, CastCtx.run, CastCtx.batch) catch |err| {
            std.debug.print("runtime.cast failed: {s}\n", .{@errorName(err)});
            fails += 1;
        };
        const call_ctx = CallCtx{ .node = node, .pid = sink };
        bench.run("runtime.call", &call_ctx, CallCtx.run, 1) catch |err| {
            std.debug.print("runtime.call failed: {s}\n", .{@errorName(err)});
            fails += 1;
        };
        const named_call_ctx = NamedCallCtx{ .node = node };
        bench.run("runtime.call_named", &named_call_ctx, NamedCallCtx.run, 1) catch |err| {
            std.debug.print("runtime.call_named failed: {s}\n", .{@errorName(err)});
            fails += 1;
        };
        const spawn_ctx = SpawnCtx{ .node = node };
        bench.run("runtime.spawn+stop", &spawn_ctx, SpawnCtx.run, 1) catch |err| {
            std.debug.print("runtime.spawn+stop failed: {s}\n", .{@errorName(err)});
            fails += 1;
        };
        const timer_cancel_ctx = TimerScheduleCancelCtx{ .node = node, .pid = sink };
        bench.run("runtime.send_after+cancel", &timer_cancel_ctx, TimerScheduleCancelCtx.run, 1) catch |err| {
            std.debug.print("runtime.send_after+cancel failed: {s}\n", .{@errorName(err)});
            fails += 1;
        };
        const timer_fire_ctx = TimerFireCtx{ .node = node, .pid = sink };
        bench.run("runtime.send_timer.fire", &timer_fire_ctx, TimerFireCtx.run, TimerFireCtx.batch) catch |err| {
            std.debug.print("runtime.send_timer.fire failed: {s}\n", .{@errorName(err)});
            fails += 1;
        };
        const continue_ctx = ContinueCtx{ .node = node, .pid = sink };
        bench.run("gen_server.continue", &continue_ctx, ContinueCtx.run, ContinueCtx.batch) catch |err| {
            std.debug.print("gen_server.continue failed: {s}\n", .{@errorName(err)});
            fails += 1;
        };
        const kill_ctx = KillCtx{ .node = node };
        bench.run("runtime.kill+wait", &kill_ctx, KillCtx.run, 1) catch |err| {
            std.debug.print("runtime.kill+wait failed: {s}\n", .{@errorName(err)});
            fails += 1;
        };
        const machine = node.whereis("bench_machine") orelse return .{ .reply = 1 };
        const statem_ctx = GenStatemCastCtx{ .node = node, .pid = machine };
        bench.run("gen_statem.cast", &statem_ctx, GenStatemCastCtx.run, GenStatemCastCtx.batch) catch |err| {
            std.debug.print("gen_statem.cast failed: {s}\n", .{@errorName(err)});
            fails += 1;
        };
        const dyn_sup = node.whereis("bench_sup") orelse return .{ .reply = 1 };
        const dyn_ctx = DynSupCtx{ .node = node, .sup = dyn_sup };
        bench.run("supervisor.dynamic", &dyn_ctx, DynSupCtx.run, 1) catch |err| {
            std.debug.print("supervisor.dynamic failed: {s}\n", .{@errorName(err)});
            fails += 1;
        };
        const app_ctx = AppCycleCtx{ .node = node };
        bench.run("application.start+stop", &app_ctx, AppCycleCtx.run, 1) catch |err| {
            std.debug.print("application.start+stop failed: {s}\n", .{@errorName(err)});
            fails += 1;
        };
        const status_ctx = SysStatusCtx{ .node = node, .pid = sink };
        bench.run("sys.get_status", &status_ctx, SysStatusCtx.run, 1) catch |err| {
            std.debug.print("sys.get_status failed: {s}\n", .{@errorName(err)});
            fails += 1;
        };
        const state_ctx = SysStateCtx{ .node = node, .pid = sink };
        bench.run("sys.get_state", &state_ctx, SysStateCtx.run, 1) catch |err| {
            std.debug.print("sys.get_state failed: {s}\n", .{@errorName(err)});
            fails += 1;
        };
        const suspend_ctx = SysSuspendCtx{ .node = node, .pid = sink };
        bench.run("sys.suspend+resume", &suspend_ctx, SysSuspendCtx.run, 1) catch |err| {
            std.debug.print("sys.suspend+resume failed: {s}\n", .{@errorName(err)});
            fails += 1;
        };
        const trace_ctx = SysTraceCtx{ .node = node, .pid = sink };
        bench.run("sys.trace+log", &trace_ctx, SysTraceCtx.run, 1) catch |err| {
            std.debug.print("sys.trace+log failed: {s}\n", .{@errorName(err)});
            fails += 1;
        };
        return .{ .reply = fails };
    }
};

const RuntimeDriverSrv = gen_server.Server(RuntimeDriver);

const IncrCtx = struct { m: *otp.metrics.Metrics };
fn incrRun(c: *const IncrCtx) anyerror!void {
    c.m.incr("bench.counter", 1);
}

const GetCtx = struct { m: *otp.metrics.Metrics };
fn getRun(c: *const GetCtx) anyerror!void {
    if (c.m.getCounter("bench.counter") == null) return error.Missing;
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

const BenchSet = otp.ets.Table(u64, u64);
const SetOwner = struct {
    pub const State = void;
    pub const Reply = u64;
    pub fn init(_: Allocator, _: void) !State {}
    pub fn handle_call(_: *State, ctx: *otp.gen_server.Context, _: Pid, _: otp.Ref, _: void) !otp.gen_server.CallAction(u64) {
        const t = try BenchSet.create(ctx.node, .{ .access = .public });
        for (0..1024) |key| try t.put(key, key);
        return .{ .reply = t.id };
    }
};
fn readSet(t: *const BenchSet) anyerror!void {
    if ((try t.get(512)) != 512) return error.InvalidValue;
}
fn addSet(t: *const BenchSet) anyerror!void {
    _ = try t.add(0, 1);
}
const RegistryBench = struct {
    node: *Node,
    owner: Pid,
    fn read(c: *const RegistryBench) anyerror!void {
        const entry = (try otp.registry.lookup(c.node, "bench-owner", c.node.alloc)) orelse return error.Missing;
        defer entry.deinit(c.node.alloc);
        if (!entry.pid.eql(c.owner) or !std.mem.eql(u8, entry.metadata, "active")) return error.BadResolution;
    }
    fn reader(c: *const RegistryBench, failed: *std.atomic.Value(bool)) void {
        for (0..1000) |_| c.read() catch return failed.store(true, .release);
    }
    fn concurrent(c: *const RegistryBench) anyerror!void {
        var failed = std.atomic.Value(bool).init(false);
        var threads: [4]std.Thread = undefined;
        var started: usize = 0;
        {
            defer for (threads[0..started]) |t| t.join();
            for (&threads) |*t| {
                t.* = try std.Thread.spawn(.{}, reader, .{ c, &failed });
                started += 1;
            }
        }
        if (failed.load(.acquire)) return error.BadResolution;
    }
};

const TermBench = struct {
    cache: *otp.persistent_term.Cache,
    fn read(c: *const TermBench) anyerror!void {
        var lease = c.cache.get("feature") orelse return error.Missing;
        defer lease.release();
        if (lease.bytes().len != 2) return error.InvalidValue;
    }
    fn unchanged(c: *const TermBench) anyerror!void {
        if (try c.cache.put("feature", "on")) return error.UnexpectedUpdate;
    }
    fn replace(c: *const TermBench) anyerror!void {
        _ = try c.cache.put("feature", "off");
        _ = try c.cache.put("feature", "on");
    }
};
fn tableBench(bench: *const Bench, alloc: Allocator, io: std.Io) !void {
    const n = try Node.init(alloc, io, "bench-ets", .{ .log_sink = .none });
    defer n.deinit();
    const S = otp.gen_server.Server(SetOwner);
    const owner = try S.start(n, {}, .{});
    const table = BenchSet{ .node = n, .id = try S.call(n, owner, {}, 2000) };
    try bench.run("ets.get", &table, readSet, 1);
    try bench.run("ets.add", &table, addSet, 1);
    try otp.registry.register(n, "bench-owner", owner, "active");
    const registry = RegistryBench{ .node = n, .owner = owner };
    try bench.run("registry.lookup", &registry, RegistryBench.read, 1);
    try bench.run("registry.lookup.four_readers", &registry, RegistryBench.concurrent, 4000);
    const terms = TermBench{ .cache = &n.persistent_term };
    _ = try terms.cache.put("feature", "on");
    try bench.run("term.get_release", &terms, TermBench.read, 1);
    try bench.run("term.unchanged", &terms, TermBench.unchanged, 1);
    try bench.run("term.replace_pair", &terms, TermBench.replace, 1);
}

const JsonBench = struct {
    alloc: Allocator,
    text: []const u8,
    const value = Worker{ .name = "worker", .pid = .{ .node = 3, .id = 99 }, .n = 42, .flag = true, .ratio = 0.5 };
    fn encode(c: *const JsonBench) anyerror!void {
        const bytes = try otp.json.encode(c.alloc, value);
        defer c.alloc.free(bytes);
        if (!std.mem.eql(u8, bytes, c.text)) return error.BadEncoding;
    }
    fn check(w: Worker) !void {
        if (!w.pid.eql(value.pid) or !std.mem.eql(u8, w.name, value.name) or w.n != value.n or w.flag != value.flag or w.ratio != value.ratio) return error.BadValue;
    }
    fn owned(c: *const JsonBench) anyerror!void {
        const doc = try otp.json.decode(Worker, c.alloc, c.text);
        defer doc.deinit();
        try check(doc.value);
    }
    fn borrowed(c: *const JsonBench) anyerror!void {
        const doc = try otp.json.decodeBorrowed(Worker, c.alloc, c.text);
        defer doc.deinit();
        try check(doc.value);
    }
    fn roundtrip(c: *const JsonBench) anyerror!void {
        const bytes = try otp.json.encode(c.alloc, value);
        defer c.alloc.free(bytes);
        const doc = try otp.json.decode(Worker, c.alloc, bytes);
        defer doc.deinit();
        try check(doc.value);
    }
    fn run(bench: *const Bench, a: Allocator) !void {
        const c = JsonBench{ .alloc = a, .text = try otp.json.encode(a, value) };
        defer a.free(c.text);
        try bench.run("json.encode.struct", &c, encode, 1);
        try bench.run("json.decode.owned", &c, owned, 1);
        try bench.run("json.decode.borrowed", &c, borrowed, 1);
        try bench.run("json.roundtrip.struct", &c, roundtrip, 1);
    }
};

const SagaBench = struct {
    const Flow = otp.saga.Saga(SagaBench);
    balance: usize = 0,
    reject: bool = false,
    fail_undo: bool = false,
    plan: []const Flow.Step = &steps,
    fn add(c: *SagaBench) !void {
        c.balance += 1;
    }
    fn undo(c: *SagaBench) !void {
        if (c.fail_undo) return error.CannotUndo;
        c.balance -= 1;
    }
    fn finish(c: *SagaBench) !void {
        if (c.reject) return error.Refused;
        c.balance += 1;
    }
    const steps = [_]Flow.Step{
        .{ .name = "reserve", .apply = add, .compensate = undo },
        .{ .name = "charge", .apply = add, .compensate = undo },
        .{ .name = "dispatch", .apply = finish, .compensate = undo },
    };
    noinline fn attempt(c: *SagaBench) anyerror!void {
        c.balance = 0;
        const report = try Flow.run(c, c.plan);
        std.mem.doNotOptimizeAway(&report);
        if (!c.reject) {
            if (report.status() != .committed or c.balance != 3) return error.BadCommit;
        } else {
            const expected: usize = if (c.fail_undo) 2 else 0;
            if (report.failure.?.cause != error.Refused or report.compensated != 2 - expected or c.balance != expected or report.compensationFailures().len != expected) return error.BadRollback;
        }
    }
    fn run(bench: *const Bench) !void {
        var c = SagaBench{};
        try bench.run("saga.commit", &c, attempt, 1);
        c.reject = true;
        try bench.run("saga.compensate", &c, attempt, 1);
        c.fail_undo = true;
        try bench.run("saga.incomplete", &c, attempt, 1);
    }
};

const PipelineBench = struct {
    const Add = struct {
        pub const State = void;
        pub const Task = u64;
        pub const Result = u64;
        pub fn init(_: Allocator) !State {}
        pub fn run(_: *State, value: Task) !?Result {
            if (value == 0) return null;
            return value + 1;
        }
    };
    const P = otp.pipeline.Pipeline(&.{ Add, Add, Add, Add });
    pool: *P,

    fn roundtrip(c: *const PipelineBench) anyerror!void {
        var ticket = try c.pool.submit(1, 0);
        if (try ticket.collect() != 5) return error.BadResult;
    }
    fn filtered(c: *const PipelineBench) anyerror!void {
        var ticket = try c.pool.submit(0, 0);
        if (try ticket.collect() != null) return error.BadResult;
    }
    fn batch(c: *const PipelineBench) anyerror!void {
        var tickets: [64]P.Ticket = undefined;
        var submitted: usize = 0;
        defer for (tickets[0..submitted]) |*ticket| ticket.deinit();
        for (&tickets, 1..) |*ticket, i| {
            ticket.* = try c.pool.submit(i, 0);
            submitted += 1;
        }
        for (&tickets, 1..) |*ticket, i| {
            if (try ticket.collect() != i + 4) return error.BadResult;
        }
    }
    fn run(bench: *const Bench, a: Allocator, io: std.Io) !void {
        const pool = try P.init(a, io, .{ .workers = 1, .queue_capacity = 63 });
        defer pool.deinit();
        const c = PipelineBench{ .pool = pool };
        try bench.run("pipeline.four", &c, roundtrip, 1);
        try bench.run("pipeline.filtered", &c, filtered, 1);
        try bench.run("pipeline.batch64", &c, batch, 64);
        var samples: [4096]u64 = undefined;
        for (&samples) |*ns| {
            const start = std.Io.Timestamp.now(io, .awake);
            try c.roundtrip();
            ns.* = @intCast(start.durationTo(std.Io.Timestamp.now(io, .awake)).nanoseconds);
        }
        std.mem.sortUnstable(u64, &samples, {}, std.sort.asc(u64));
        std.debug.print("pipeline.four latency: p50={d} ns p95={d} ns p99={d} ns\n", .{
            samples[2047], samples[3891], samples[4055],
        });
    }
};

const WorkerBench = struct {
    const Gate = struct { io: std.Io, started: std.Io.Event = .unset, go: std.Io.Event = .unset };
    const Impl = struct {
        pub const State = u64;
        pub const Task = ?*Gate;
        pub const Result = u64;
        pub fn init(_: Allocator) !State {
            return 0;
        }
        pub fn run(s: *State, task: Task) !Result {
            if (task) |g| {
                g.started.set(g.io);
                g.go.waitUncancelable(g.io);
            }
            s.* += 1;
            return s.*;
        }
    };
    const Pool = otp.worker_pool.Pool(Impl);
    pool: *Pool,
    fn roundtrip(c: *const WorkerBench) anyerror!void {
        var ticket = try c.pool.submit(null, 0);
        _ = try ticket.collect();
    }
    fn reject(c: *const WorkerBench) anyerror!void {
        if (c.pool.submit(null, 0)) |ticket| {
            var t = ticket;
            t.deinit();
            return error.UnexpectedAdmission;
        } else |err| if (err != error.Overloaded) return err;
    }
    fn run(bench: *const Bench, a: Allocator, io: std.Io) !void {
        var gate = Gate{ .io = io };
        const p = try Pool.init(a, io, .{ .workers = 1, .queue_capacity = 256 });
        defer p.deinit();
        const c = WorkerBench{ .pool = p };
        try bench.run("worker_pool.roundtrip", &c, roundtrip, 1);
        var blocker = try p.submit(&gate, 0);
        defer blocker.deinit();
        defer gate.go.set(io);
        gate.started.waitUncancelable(io);
        for (0..256) |_| {
            var queued = try p.submit(null, 0);
            queued.deinit();
        }
        try bench.run("worker_pool.reject_full", &c, reject, 1);
        p.close();
        if (p.stats().cancelled != 256) return error.UnexpectedAdmission;
    }
};

const DumpBench = struct {
    node: *Node,
    fn snapshot(c: *const DumpBench) anyerror!void {
        const view = try otp.crash_dump.snapshot(c.node, 64, c.node.alloc);
        defer c.node.alloc.free(view.records);
        if (view.records.len != 64) return error.MissingRecord;
    }
    fn json(c: *const DumpBench) anyerror!void {
        const view = try otp.crash_dump.snapshot(c.node, 64, c.node.alloc);
        defer c.node.alloc.free(view.records);
        var buf: [otp.crash_dump.max_bytes]u8 = undefined;
        var w = std.Io.Writer.fixed(&buf);
        try std.json.Stringify.value(view, .{}, &w);
        if (w.buffered().len == 0) return error.EmptyDump;
    }
    fn run(bench: *const Bench, a: Allocator, io: std.Io) !void {
        const n = try Node.init(a, io, "dump-bench", .{ .crash_capacity = 64, .log_sink = .none });
        defer n.deinit();
        for (0..64) |_| {
            const pid = try SinkSrv.start(n, {}, .{});
            n.kill(pid);
            if (!otp.runtime.waitDead(n, pid, 1000)) return error.Timeout;
        }
        const c = DumpBench{ .node = n };
        try bench.run("dump.snapshot64", &c, snapshot, 1);
        try bench.run("dump.json64", &c, json, 1);
    }
};

const ModuleBench = struct {
    const Impl = struct {
        pub const State = u64;
        pub const Reply = u64;
        pub fn handle_call(state: *State, _: *otp.hotload.Ctx, _: void) !gen_server.CallAction(Reply) {
            return .{ .reply = state.* };
        }
        pub fn init(_: Allocator, _: void) !State {
            return 1;
        }
    };
    const vt = &otp.hotload.module(Impl).vtable;
    const hot = otp.hotload;
    node: *Node,
    version: u64 = 1,

    leases: usize = 0,

    fn acquire(raw: *anyopaque, name: []const u8, vsn: u64) !hot.LoadedModule {
        const c: *ModuleBench = @ptrCast(@alignCast(raw));
        c.leases += 1;
        return .{ .name = name, .vsn = vsn, .vt = vt, .handle = c, .release = releaseLease };
    }
    fn releaseLease(raw: *anyopaque) void {
        const c: *ModuleBench = @ptrCast(@alignCast(raw));
        c.leases -= 1;
    }
    fn leased(c: *ModuleBench) anyerror!void {
        c.version += 1;
        try hot.loadWith(c.node, "leased", c.version, .{ .context = c, .acquire = acquire });
        if (!try hot.softPurge(c.node, "leased") or c.leases != 1) return error.BadLeaseCount;
    }
    fn cycle(c: *ModuleBench) anyerror!void {
        c.version += 1;
        try hot.load(c.node, "idle", c.version, vt);
        if (!try hot.softPurge(c.node, "idle")) return error.NotPurged;
    }
    fn pinned(c: *ModuleBench) anyerror!void {
        _ = hot.softPurge(c.node, "live") catch |err| {
            if (err == error.ModuleBusy) return;
            return err;
        };
        return error.LostReference;
    }
    fn migrate(c: *ModuleBench) anyerror!void {
        c.version += 1;
        try hot.load(c.node, "live", c.version, vt);
        if (try hot.upgrade(c.node, "live") != 1) return error.NotMigrated;
        if (!try hot.softPurge(c.node, "live")) return error.NotPurged;
    }
    fn run(bench: *const Bench, a: Allocator, io: std.Io) !void {
        const n = try Node.init(a, io, "module-bench", .{ .log_sink = .none });
        defer n.deinit();
        var c = ModuleBench{ .node = n };
        try hot.load(n, "idle", 1, vt);
        try bench.run("modules.load_purge", &c, cycle, 1);
        try hot.load(n, "live", 1, vt);
        _ = try hot.start(n, "live", {}, .{});
        try hot.load(n, "live", 2, vt);
        try bench.run("modules.pinned", &c, pinned, 1);
        if (try hot.upgrade(n, "live") != 1 or !try hot.softPurge(n, "live")) return error.NotMigrated;
        c.version = 2;
        try bench.run("modules.load_upgrade_purge", &c, migrate, 1);
        try hot.loadWith(n, "leased", c.version, .{ .context = &c, .acquire = acquire });
        try bench.run("modules.leased_load_purge", &c, leased, 1);
    }
};

const ReleaseBench = struct {
    node: *Node,
    steps: []const otp.release.Step,

    fn preview(c: *const ReleaseBench) anyerror!void {
        const indices = try otp.release.plan(c.node.alloc, c.steps, .upgrade);
        defer c.node.alloc.free(indices);
        if (!std.mem.eql(usize, indices, &.{ 1, 0 })) return error.BadOrder;
    }
    fn cycle(c: *const ReleaseBench) anyerror!void {
        try otp.release.apply(c.node, c.steps, .upgrade);
        try otp.release.apply(c.node, c.steps, .downgrade);
    }
    fn rollback(c: *const ReleaseBench) anyerror!void {
        otp.release.apply(c.node, c.steps, .upgrade) catch |err| {
            if (err == error.Refused) return;
            return err;
        };
        return error.UnexpectedCommit;
    }
    fn run(bench: *const Bench, a: Allocator, io: std.Io) !void {
        const n = try Node.init(a, io, "release-bench", .{ .log_sink = .none });
        defer n.deinit();
        const S = UpgradeBench.Server;
        const M = UpgradeBench.Machine;
        const db = try S.start(n, {}, .{});
        const api = try M.start(n, {}, .{});
        _ = try S.call(n, db, .count, 2000);
        _ = try M.call(n, api, .count, 2000);
        var steps = [_]otp.release.Step{
            .{ .app = .{ .name = "api", .deps = &.{"db"} }, .targets = &.{api}, .from = 1, .to = 7 },
            .{ .app = .{ .name = "db" }, .targets = &.{db}, .from = 1, .to = 3 },
        };
        const c = ReleaseBench{ .node = n, .steps = &steps };
        try bench.run("release.plan", &c, preview, 1);
        try bench.run("release.roundtrip", &c, cycle, 1);
        steps[0].upgrade_extra = "reject";
        try bench.run("release.rollback", &c, rollback, 1);
        if (try S.call(n, db, .count, 2000) != 0 or try M.call(n, api, .count, 2000) != 1) return error.BadState;
    }
};

const UpgradeBench = struct {
    node: *Node,
    ids: []const Pid,
    const Migration = otp.runtime.Migration;
    const up = Migration{ .from = 1, .to = 2 };
    const down = Migration{ .from = 2, .to = 1 };
    const Server = gen_server.Server(struct {
        pub const State = Sink.State;
        pub const Request = Sink.Request;
        pub const Reply = Sink.Reply;
        pub const init = Sink.init;
        pub const handle_call = Sink.handle_call;
        pub fn code_change(_: Allocator, m: Migration, old: *const State) !State {
            if (old.n != m.from - 1) return error.BadState;
            return .{ .n = m.to - 1 };
        }
    });
    const Machine = otp.gen_statem.Machine(struct {
        pub const State = u64;
        pub const StateName = enum { ready };
        pub const initial_state: StateName = .ready;
        pub const Request = Sink.Request;
        pub const Reply = u64;
        pub fn init(_: Allocator, _: void) !State {
            return 1;
        }
        pub fn handle_event(_: StateName, s: *State, _: *otp.gen_statem.Context, _: otp.gen_statem.Event(@This())) !otp.gen_statem.Action(StateName, Reply) {
            return .{ .reply = s.* };
        }
        pub fn code_change(_: Allocator, m: Migration, _: StateName, old: *const State) !State {
            if (old.* != m.from) return error.BadState;
            if (m.extra.len != 0) return error.Refused;
            return m.to;
        }
    });
    fn cycle(c: *const UpgradeBench) anyerror!void {
        try otp.hotload.changeCode(c.node, c.ids, up);
        try otp.hotload.changeCode(c.node, c.ids, down);
    }
    fn rollback(c: *const UpgradeBench) anyerror!void {
        otp.hotload.changeCode(c.node, c.ids, .{ .from = 1, .to = 2, .extra = "fail" }) catch |err| {
            if (err == error.Refused) return;
            return err;
        };
        return error.UnexpectedCommit;
    }
    fn run(bench: *const Bench, a: Allocator, io: std.Io) !void {
        const n = try Node.init(a, io, "upgrade-bench", .{ .log_sink = .none });
        defer n.deinit();
        const ids = [_]Pid{ try Server.start(n, {}, .{}), try Machine.start(n, {}, .{}) };
        _ = try Server.call(n, ids[0], .count, 2000);
        _ = try Machine.call(n, ids[1], .count, 2000);
        var c = UpgradeBench{ .node = n, .ids = ids[0..1] };
        try bench.run("upgrade.server.roundtrip", &c, cycle, 1);
        c.ids = ids[1..];
        try bench.run("upgrade.statem.roundtrip", &c, cycle, 1);
        c.ids = &ids;
        try bench.run("upgrade.batch.roundtrip", &c, cycle, 1);
        try bench.run("upgrade.rollback", &c, rollback, 1);
        if (try Server.call(n, ids[0], .count, 2000) != 0 or try Machine.call(n, ids[1], .count, 2000) != 1) return error.BadState;
    }
};

const TraceBench = struct {
    node: *Node,
    pid: Pid,
    fn call(c: *const TraceBench) anyerror!void {
        _ = try SinkSrv.call(c.node, c.pid, .count, 2000);
    }
    fn read(c: *const TraceBench) anyerror!void {
        const result = try otp.sys.traceSnapshot(c.node, c.pid, 64, c.node.alloc);
        defer c.node.alloc.free(result.events);
        if (result.events.len != 64) return error.ShortTrace;
    }
    fn run(bench: *const Bench, a: Allocator, io: std.Io) !void {
        const n = try Node.init(a, io, "trace-bench", .{ .log_sink = .none });
        defer n.deinit();
        const c = TraceBench{ .node = n, .pid = try SinkSrv.start(n, {}, .{}) };
        try bench.run("trace.disabled", &c, call, 1);
        try otp.sys.configureTrace(n, c.pid, .{ .kind = .cast });
        try bench.run("trace.filtered", &c, call, 1);
        try otp.sys.configureTrace(n, c.pid, .{ .kind = .call });
        try bench.run("trace.recorded", &c, call, 1);
        try bench.run("trace.snapshot64", &c, read, 1);
    }
};

const MetricsBench = struct {
    node: *Node,
    fn observe(c: *const MetricsBench) anyerror!void {
        c.node.metrics.sync_call_latency.observe(12500);
    }
    fn scrape(c: *const MetricsBench) anyerror!void {
        var w = std.Io.Writer.Allocating.init(c.node.alloc);
        defer w.deinit();
        try otp.inspect.prometheus(c.node, c.node.alloc, &w.writer);
        if (w.written().len == 0) return error.EmptyScrape;
    }
    fn run(bench: *const Bench, a: Allocator, io: std.Io) !void {
        const n = try Node.init(a, io, "bench-scrape", .{ .log_sink = .none });
        defer n.deinit();
        const c = MetricsBench{ .node = n };
        try bench.run("metrics.observe", &c, observe, 1);
        try bench.run("metrics.scrape.empty", &c, scrape, 1);
    }
};

const LoggingBench = struct {
    logger: *otp.log.Logger,
    fn filtered(c: *const LoggingBench) anyerror!void {
        c.logger.debug("filtered", .{});
    }
    fn record(c: *const LoggingBench) anyerror!void {
        c.logger.scoped("bench", .info, &.{.{ .key = "status", .value = "ok" }}, "processed {d}", .{42});
    }
    fn run(bench: *const Bench, a: Allocator, io: std.Io) !void {
        var logger = otp.log.Logger.initOptions(a, io, .info, .none, .{ .format = .json });
        defer logger.deinit();
        logger.enableRing(64);
        const ctx = LoggingBench{ .logger = &logger };
        try bench.run("log.filtered", &ctx, filtered, 1);
        try bench.run("log.json_ring", &ctx, record, 1);
        if (logger.ring.items.len != 64 or logger.stats().dropped != 0) return error.MissingRecord;
    }
};

const EventBench = struct {
    const Manager = otp.gen_event.Manager(u32);
    const Handler = struct {
        pub const State = u64;
        pub fn init(_: Allocator) !State {
            return 0;
        }
        pub fn handle_event(s: *State, value: u32) !otp.gen_event.Action {
            s.* +%= value;
            return .keep;
        }
    };
    node: *Node,
    pid: Pid,
    fn sync(c: *const EventBench) anyerror!void {
        const reply = try Manager.Server.call(c.node, c.pid, .{ .notify = 1 }, 2000);
        if (reply.stats.failures != 0) return error.HandlerFailed;
    }
    fn batch(c: *const EventBench) anyerror!void {
        for (0..127) |_| if (!Manager.Server.cast(c.node, c.pid, 1)) return error.Dropped;
        try c.sync();
    }
    fn run(bench: *const Bench, a: Allocator, io: std.Io) !void {
        const n = try Node.init(a, io, "bench-events", .{ .log_sink = .none });
        defer n.deinit();
        const catalog = [_]Manager.Handler{ Manager.handler(Handler, 1), Manager.handler(Handler, 2), Manager.handler(Handler, 3), Manager.handler(Handler, 4) };
        const pid = try Manager.Server.start(n, &catalog, .{});
        const c = EventBench{ .node = n, .pid = pid };
        for (catalog) |h| {
            const reply = try Manager.Server.call(n, pid, .{ .add = h.id }, 2000);
            if (reply.status != .ok) return error.HandlerFailed;
            if (h.id == 1) try bench.run("gen_event.sync.one", &c, sync, 1);
        }
        try bench.run("gen_event.sync.four", &c, sync, 1);
        try bench.run("gen_event.batch.four", &c, batch, 128);
    }
};

const Handoff = struct {
    placement: *otp.distributed_application.Placement,
    local: otp.distributed_application.Host,
    remote: otp.distributed_application.Host,
    fn run(ctx: *const Handoff) anyerror!void {
        try ctx.placement.takeover(ctx.remote);
        try ctx.placement.takeover(ctx.local);
    }
};

const FaultBench = struct {
    node: *Node,
    pid: Pid,
    fn cast(c: *const FaultBench) anyerror!void {
        if (!SinkSrv.cast(c.node, c.pid, .noop)) return error.CastFailed;
    }
    fn delay(c: *const FaultBench) anyerror!void {
        try cast(c);
        try c.node.advanceClock(1);
    }
    fn partition(c: *const otp.testing.Cluster) anyerror!void {
        try c.partition(0, 1);
        try c.heal(0, 1);
    }
    fn run(bench: *const Bench, alloc: Allocator, io: std.Io) !void {
        var cluster = try otp.testing.Cluster.initWith(alloc, io, &.{
            .{ .label = "receiver", .options = .{ .manual_clock = true, .log_sink = .none } },
            .{ .label = "peer" },
        });
        defer cluster.deinit();
        const n = try cluster.node(0);
        const c = FaultBench{ .node = n, .pid = try SinkSrv.start(n, {}, .{}) };
        const budget = std.math.maxInt(u32);
        try otp.testing.inject(n, .{ .target = c.pid, .kind = .cast, .action = .drop, .remaining = budget });
        try bench.run("faults.cast.drop", &c, cast, 1);
        const dropped = budget - (try otp.testing.snapshot(n, c.pid)).fault_remaining;
        if (dropped == 0 or dropped != n.snapshot().drops or try SinkSrv.call(n, c.pid, .count, 2000) != 0) return error.UnexpectedDelivery;
        try otp.testing.inject(n, .{ .target = c.pid, .kind = .cast, .action = .{ .delay_ms = 1 }, .remaining = budget });
        try bench.run("faults.cast.delay_tick", &c, delay, 1);
        const view = try otp.testing.snapshot(n, c.pid);
        if (view.delayed != 0 or view.now_ms.? != budget - view.fault_remaining or try SinkSrv.call(n, c.pid, .count, 2000) != view.now_ms.?) return error.MissingDelivery;
        try cluster.connect(0, 1);
        // Bound TCP churn so repeated comparisons leave ephemeral ports available.
        var network = bench.*;
        network.max_iters = @min(network.max_iters, 256);
        try network.run("faults.partition_heal", &cluster, partition, 1);
    }
};

const ClockBench = struct {
    node: *Node,
    pid: Pid,
    fn advance(c: *const ClockBench) anyerror!void {
        try c.node.advanceClock(1);
    }
    fn snapshot(c: *const ClockBench) anyerror!void {
        const view = try otp.testing.snapshot(c.node, c.pid);
        try view.expectMailbox(0);
        try view.expectTimers(0, null);
    }
    fn expire(c: *const ClockBench) anyerror!void {
        _ = try c.node.sendAfter(1, .{ .pid = c.pid }, @as(Sink.Msg, .noop));
        try c.node.advanceClock(1);
    }
    fn armCancel(c: *const ClockBench) anyerror!void {
        const id = try c.node.sendAfter(60000, .{ .pid = c.pid }, @as(Sink.Msg, .noop));
        if (!c.node.cancelTimer(id)) return error.NotArmed;
    }
    fn run(bench: *const Bench, alloc: Allocator, io: std.Io) !void {
        const n = try Node.init(alloc, io, "clock-bench", .{ .manual_clock = true, .log_sink = .none });
        defer n.deinit();
        const c = ClockBench{ .node = n, .pid = try SinkSrv.start(n, {}, .{}) };
        try bench.run("clock.advance", &c, advance, 1);
        try bench.run("clock.snapshot", &c, snapshot, 1);
        try bench.run("clock.arm_cancel", &c, armCancel, 1);
        const before = (try otp.testing.snapshot(n, c.pid)).now_ms.?;
        try bench.run("clock.arm_expire", &c, expire, 1);
        const ticks = (try otp.testing.snapshot(n, c.pid)).now_ms.? - before;
        if (try SinkSrv.call(n, c.pid, .count, 2000) != ticks) return error.MissingDelivery;
        try (try otp.testing.snapshot(n, c.pid)).expectTimers(0, null);
        if (n.snapshot().drops != 0) return error.Dropped;
    }
};

const HarnessBench = struct {
    alloc: Allocator,
    io: std.Io,
    fn cycle(c: *const HarnessBench) anyerror!void {
        var fixture = try otp.testing.Cluster.init(c.alloc, c.io, &.{ "a", "b" });
        defer fixture.deinit();
        try fixture.connect(0, 1);
    }
    fn probe(c: *const otp.testing.Cluster) anyerror!void {
        try c.waitLink(0, 1, true, 0);
    }
    fn run(bench: *const Bench, alloc: Allocator, io: std.Io) !void {
        const ctx = HarnessBench{ .alloc = alloc, .io = io };
        // Bound TCP churn so repeated comparisons leave ephemeral ports available.
        var network = bench.*;
        network.max_iters = @min(network.max_iters, 256);
        try network.run("harness.pair.lifecycle", &ctx, cycle, 1);
        var fixture = try otp.testing.Cluster.init(alloc, io, &.{ "a", "b" });
        defer fixture.deinit();
        try fixture.connect(0, 1);
        try bench.run("harness.link.probe", &fixture, probe, 1);
    }
};

const ClusterBench = struct {
    node: *Node,
    owner: Pid,
    sources: otp.discovery.Sources,

    fn refresh(c: *const ClusterBench) anyerror!void {
        const results = try otp.discovery.refresh(c.node, c.sources, c.node.alloc);
        defer c.node.alloc.free(results);
        try results[0].result;
    }
    fn membership(c: *const ClusterBench) anyerror!void {
        const list = try otp.pg.members(c.node, "workers", c.node.alloc);
        defer c.node.alloc.free(list);
        if (list.len != 1 or !list[0].eql(c.owner)) return error.BadMembership;
    }
    fn resolve(c: *const ClusterBench) anyerror!void {
        const result = try otp.global.resolve(c.node, "sink", 2000);
        if (result.unavailable != 0 or result.claims != 1 or !result.winner.?.eql(c.owner)) return error.BadResolution;
    }
};

fn clusterBench(bench: *const Bench, alloc: Allocator, io: std.Io) !void {
    var cluster = try otp.testing.Cluster.init(alloc, io, &.{ "bench-host", "bench-client" });
    defer cluster.deinit();
    const host = try cluster.node(0);
    const client = try cluster.node(1);
    const address = try cluster.address(0);
    _ = try otp.global.start(host);
    _ = try otp.global.start(client);
    const owner = try SinkSrv.start(host, {}, .{});
    try otp.global.register(host, "sink", owner);
    const ctx = ClusterBench{ .node = client, .owner = owner, .sources = .{ .peers = &.{.{ .name = host.name, .address = address }} } };
    try otp.pg.join(host, "workers", owner);
    try ctx.refresh();
    // The directory reply follows the initial membership announcement on TCP.
    try ctx.resolve();
    try bench.run("pg.members.remote", &ctx, ClusterBench.membership, 1);
    try bench.run("discovery.refresh.connected", &ctx, ClusterBench.refresh, 1);
    try bench.run("global.resolve.two_nodes", &ctx, ClusterBench.resolve, 1);
    const D = otp.distributed_application;
    const config = D.Config{ .coordinator = D.Host.of(client), .applications = &.{.{ .name = "bench-handoff" }}, .allow_unencrypted_control = true };
    _ = try D.install(host, config);
    _ = try D.install(client, config);
    var placement = D.Placement{ .coordinator = client, .name = "bench-handoff" };
    const handoff = Handoff{ .placement = &placement, .local = D.Host.of(client), .remote = D.Host.of(host) };
    try placement.start(handoff.local);
    try bench.run("application.takeover.roundtrip", &handoff, Handoff.run, 1);
    try placement.stop();
}

pub fn main(init: std.process.Init) !void {
    var gpa_state: std.heap.SafeAllocator = .init(init.gpa, .{});
    defer {
        _ = gpa_state.deinit();
    }
    const alloc = gpa_state.allocator();
    const io = init.io;
    const bench = Bench{ .io = io };
    var args = init.minimal.args.iterate();
    _ = args.next();
    if (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--pool")) return WorkerBench.run(&bench, alloc, io);
        if (std.mem.eql(u8, arg, "--pipeline")) return PipelineBench.run(&bench, alloc, io);
        if (std.mem.eql(u8, arg, "--saga")) return SagaBench.run(&bench);
        if (std.mem.eql(u8, arg, "--json")) return JsonBench.run(&bench, alloc);
        if (std.mem.eql(u8, arg, "--profile")) return @import("profile.zig").run(alloc, io);
        if (std.mem.eql(u8, arg, "--dumps")) return DumpBench.run(&bench, alloc, io);
        if (std.mem.eql(u8, arg, "--trace")) return TraceBench.run(&bench, alloc, io);
        if (std.mem.eql(u8, arg, "--upgrade")) return UpgradeBench.run(&bench, alloc, io);
        if (std.mem.eql(u8, arg, "--release")) return ReleaseBench.run(&bench, alloc, io);
        if (std.mem.eql(u8, arg, "--modules")) return ModuleBench.run(&bench, alloc, io);
        if (std.mem.eql(u8, arg, "--metrics")) return MetricsBench.run(&bench, alloc, io);
        if (std.mem.eql(u8, arg, "--logging")) return LoggingBench.run(&bench, alloc, io);
        if (std.mem.eql(u8, arg, "--events")) return EventBench.run(&bench, alloc, io);
        if (std.mem.eql(u8, arg, "--tables")) return tableBench(&bench, alloc, io);
        if (std.mem.eql(u8, arg, "--cluster")) return clusterBench(&bench, alloc, io);
        if (std.mem.eql(u8, arg, "--harness")) return HarnessBench.run(&bench, alloc, io);
        if (std.mem.eql(u8, arg, "--clock")) return ClockBench.run(&bench, alloc, io);
        if (std.mem.eql(u8, arg, "--faults")) return FaultBench.run(&bench, alloc, io);
    }
    var encbuf = otp.edf.Buffer.init(alloc);
    defer encbuf.deinit();

    // ---- EDF: strings / binary blobs -------------------------------------
    std.debug.print("-- EDF codec --\n", .{});
    try benchString(&bench, alloc, "edf.encode.string", "edf.decode.string", "Ergo Framework");
    {
        const sizes = [_]struct { suffix: []const u8, len: usize }{
            .{ .suffix = "string_16", .len = 16 },
            .{ .suffix = "string_64", .len = 64 },
            .{ .suffix = "string_1k", .len = 1024 },
            .{ .suffix = "string_32k", .len = 32 * 1024 },
        };
        for (sizes) |sz| {
            const buf = try alloc.alloc(u8, sz.len);
            defer alloc.free(buf);
            @memset(buf, 'x');
            const enc_name = try std.fmt.allocPrint(alloc, "edf.encode.{s}", .{sz.suffix});
            defer alloc.free(enc_name);
            const dec_name = try std.fmt.allocPrint(alloc, "edf.decode.{s}", .{sz.suffix});
            defer alloc.free(dec_name);
            try benchString(&bench, alloc, enc_name, dec_name, buf);
        }
    }

    // ---- EDF: scalars ----------------------------------------------------
    {
        const enc = Encode(i64){ .buf = &encbuf, .value = -42 };
        try bench.run("edf.encode.int", &enc, Encode(i64).run, 1);
        const bytes = try otp.edf.encode(alloc, @as(i64, -42));
        defer alloc.free(bytes);
        const dec = Decode(i64){ .alloc = alloc, .encoded = bytes };
        try bench.run("edf.decode.int", &dec, Decode(i64).run, 1);
    }
    {
        const enc = Encode(otp.Pid){ .buf = &encbuf, .value = .{ .node = 3, .id = 99 } };
        try bench.run("edf.encode.pid", &enc, Encode(otp.Pid).run, 1);
        const bytes = try otp.edf.encode(alloc, otp.Pid{ .node = 3, .id = 99 });
        defer alloc.free(bytes);
        const dec = Decode(otp.Pid){ .alloc = alloc, .encoded = bytes };
        try bench.run("edf.decode.pid", &dec, Decode(otp.Pid).run, 1);
    }
    {
        const enc = Encode(otp.Ref){ .buf = &encbuf, .value = 0xdeadbeef };
        try bench.run("edf.encode.ref", &enc, Encode(otp.Ref).run, 1);
        const bytes = try otp.edf.encode(alloc, @as(otp.Ref, 0xdeadbeef));
        defer alloc.free(bytes);
        const dec = Decode(otp.Ref){ .alloc = alloc, .encoded = bytes };
        try bench.run("edf.decode.ref", &dec, Decode(otp.Ref).run, 1);
    }
    {
        const enc = Encode(Color){ .buf = &encbuf, .value = .green };
        try bench.run("edf.encode.enum", &enc, Encode(Color).run, 1);
        const bytes = try otp.edf.encode(alloc, Color.green);
        defer alloc.free(bytes);
        const dec = Decode(Color){ .alloc = alloc, .encoded = bytes };
        try bench.run("edf.decode.enum", &dec, Decode(Color).run, 1);
    }

    // ---- EDF: composites -------------------------------------------------
    {
        const nums = [_]i32{ 12345, -67890, 12345, -67890 };
        const sl: []const i32 = &nums;
        const enc = Encode([]const i32){ .buf = &encbuf, .value = sl };
        try bench.run("edf.encode.slice", &enc, Encode([]const i32).run, 1);
        const bytes = try otp.edf.encode(alloc, sl);
        defer alloc.free(bytes);
        const dec = Decode([]const i32){ .alloc = alloc, .encoded = bytes };
        try bench.run("edf.decode.slice", &dec, Decode([]const i32).run, 1);
    }
    {
        const nums = [_]i32{ 12345, -67890, 12345, -67890 };
        const enc = Encode([4]i32){ .buf = &encbuf, .value = nums };
        try bench.run("edf.encode.array", &enc, Encode([4]i32).run, 1);
        const bytes = try otp.edf.encode(alloc, nums);
        defer alloc.free(bytes);
        const dec = Decode([4]i32){ .alloc = alloc, .encoded = bytes };
        try bench.run("edf.decode.array", &dec, Decode([4]i32).run, 1);
    }
    {
        const w = Worker{ .name = "worker", .pid = .{ .node = 3, .id = 99 }, .n = 7, .flag = true, .ratio = 0.25 };
        const enc = Encode(Worker){ .buf = &encbuf, .value = w };
        try bench.run("edf.encode.struct", &enc, Encode(Worker).run, 1);
        const bytes = try otp.edf.encode(alloc, w);
        defer alloc.free(bytes);
        const dec = Decode(Worker){ .alloc = alloc, .encoded = bytes };
        try bench.run("edf.decode.struct", &dec, Decode(Worker).run, 1);
        const rt = Roundtrip{ .alloc = alloc, .value = w };
        try bench.run("edf.roundtrip.struct", &rt, Roundtrip.run, 1);
        const parse = Parse{ .alloc = alloc, .encoded = bytes };
        try bench.run("edf.parse.struct", &parse, Parse.run, 1);
    }
    {
        var workers: [8]Worker = undefined;
        for (&workers, 0..) |*w, i| {
            w.* = .{
                .name = "worker",
                .pid = .{ .node = 1, .id = i },
                .n = @intCast(i),
                .flag = i % 2 == 0,
                .ratio = 0.5,
            };
        }
        const ws: []const Worker = &workers;
        const enc = Encode([]const Worker){ .buf = &encbuf, .value = ws };
        try bench.run("edf.encode.slice_struct", &enc, Encode([]const Worker).run, 1);
        const bytes = try otp.edf.encode(alloc, ws);
        defer alloc.free(bytes);
        const dec = Decode([]const Worker){ .alloc = alloc, .encoded = bytes };
        try bench.run("edf.decode.slice_struct", &dec, Decode([]const Worker).run, 1);
    }
    {
        const m: TagMsg = .{ .tag = .{ .name = "x", .pid = .{ .node = 3, .id = 99 } } };
        const enc = Encode(TagMsg){ .buf = &encbuf, .value = m };
        try bench.run("edf.encode.union", &enc, Encode(TagMsg).run, 1);
        const bytes = try otp.edf.encode(alloc, m);
        defer alloc.free(bytes);
        const dec = Decode(TagMsg){ .alloc = alloc, .encoded = bytes };
        try bench.run("edf.decode.union", &dec, Decode(TagMsg).run, 1);
    }

    // ---- EDF: serial suite shapes (complex / nested / maps) --------------
    {
        const tags = [_][]const u8{ "tag1", "tag2" };
        const metadata = [_]TagEntry{
            .{ .key = "key1", .value = "value1" },
            .{ .key = "key2", .value = "value2" },
        };
        const cs = ComplexStruct{
            .name = "test",
            .id = 123,
            .tags = &tags,
            .metadata = &metadata,
            .pid = .{ .node = 3, .id = 99 },
            .process_id = .{ .node = "node1", .name = "process1" },
        };
        const enc = Encode(ComplexStruct){ .buf = &encbuf, .value = cs };
        try bench.run("edf.encode.complex_struct", &enc, Encode(ComplexStruct).run, 1);
        const bytes = try otp.edf.encode(alloc, cs);
        defer alloc.free(bytes);
        const dec = Decode(ComplexStruct){ .alloc = alloc, .encoded = bytes };
        try bench.run("edf.decode.complex_struct", &dec, Decode(ComplexStruct).run, 1);
    }
    {
        const tags = [_][]const u8{"tag1"};
        const metadata = [_]TagEntry{.{ .key = "key1", .value = "value1" }};
        const inner = ComplexStruct{
            .name = "complex_value",
            .id = 789,
            .tags = &tags,
            .metadata = &metadata,
            .pid = .{ .node = 4, .id = 12 },
            .process_id = .{ .node = "nested_node", .name = "nested_process" },
        };
        const complex_entries = [_]ComplexEntry{
            .{ .key = "complex1", .value = inner },
            .{ .key = "complex2", .value = inner },
        };
        const nested_map = [_]TagEntry{
            .{ .key = "key1", .value = "value1" },
            .{ .key = "key2", .value = "value2" },
        };
        const ns = NestedStruct{
            .name = "nested_test",
            .id = 456,
            .complex = inner,
            .complex_map = &complex_entries,
            .nested_map = &nested_map,
        };
        const enc = Encode(NestedStruct){ .buf = &encbuf, .value = ns };
        try bench.run("edf.encode.nested_struct", &enc, Encode(NestedStruct).run, 1);
        const bytes = try otp.edf.encode(alloc, ns);
        defer alloc.free(bytes);
        const dec = Decode(NestedStruct){ .alloc = alloc, .encoded = bytes };
        try bench.run("edf.decode.nested_struct", &dec, Decode(NestedStruct).run, 1);
    }
    {
        const entries = [_]MapEntry{
            .{ .key = "key1", .value = .{ .name = "value1", .id = 1 } },
            .{ .key = "key2", .value = .{ .name = "value2", .id = 2 } },
        };
        const m: []const MapEntry = &entries;
        const enc = Encode([]const MapEntry){ .buf = &encbuf, .value = m };
        try bench.run("edf.encode.map", &enc, Encode([]const MapEntry).run, 1);
        const bytes = try otp.edf.encode(alloc, m);
        defer alloc.free(bytes);
        const dec = Decode([]const MapEntry){ .alloc = alloc, .encoded = bytes };
        try bench.run("edf.decode.map", &dec, Decode([]const MapEntry).run, 1);
    }
    {
        const pid_val: ProcessId = .{ .node = "demo@127.0.0.1", .name = "example" };
        const enc = Encode(ProcessId){ .buf = &encbuf, .value = pid_val };
        try bench.run("edf.encode.process_id", &enc, Encode(ProcessId).run, 1);
        const bytes = try otp.edf.encode(alloc, pid_val);
        defer alloc.free(bytes);
        const dec = Decode(ProcessId){ .alloc = alloc, .encoded = bytes };
        try bench.run("edf.decode.process_id", &dec, Decode(ProcessId).run, 1);
    }

    // ---- Runtime messaging + lifecycle -----------------------------------
    std.debug.print("\n-- runtime --\n", .{});
    const node = try Node.init(alloc, io, "bench@127.0.0.1", .{ .log_sink = .none, .log_level = .err });
    defer node.deinit();
    _ = try SinkSrv.start(node, {}, .{ .name = "sink" });
    _ = try BenchMachineSrv.start(node, {}, .{ .name = "bench_machine" });
    const no_children = [_]otp.supervisor.ChildSpec{};
    const bench_sup_spec = otp.supervisor.Spec{ .strategy = .one_for_one, .children = &no_children };
    _ = try otp.supervisor.Sup.start(node, bench_sup_spec, .{ .name = "bench_sup" });
    const driver = try RuntimeDriverSrv.start(node, .{ .bench = &bench, .node = node }, .{});
    const fails = try RuntimeDriverSrv.call(node, driver, {}, 300_000);
    if (fails != 0) return error.BenchmarkFailed;

    // ---- Metrics ----------------------------------------------------------
    std.debug.print("\n-- metrics --\n", .{});
    var metrics = otp.metrics.Metrics.init(alloc);
    defer metrics.deinit();
    const incr_ctx = IncrCtx{ .m = &metrics };
    try bench.run("metrics.incr", &incr_ctx, incrRun, 1);
    const get_ctx = GetCtx{ .m = &metrics };
    try bench.run("metrics.getCounter", &get_ctx, getRun, 1);

    std.debug.print("\ndone.\n", .{});
}
