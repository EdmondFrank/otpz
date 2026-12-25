//! Memory usage benchmark aligned with ergo-services/benchmarks/memusage.
//!
//! The upstream Go benchmark spawns 1,000,000 simple actors and reads the
//! node's reported memory per process. otpz processes are stackful fibers on
//! pooled stacks: Node.init reserves `max_procs * stack_bytes` up front, so
//! 1M processes at the default 256 KiB stack is 256 GiB of address space and
//! not practical. This tool measures a configurable process count and reports
//! both OS resident memory (touched pages) and virtual address space (the
//! fiber stack reservation), plus the static per-process struct sizes.
//!
//! Retention: `zig build bench-memusage -- --retention [--retain-bytes N]`.
//! Run with: `zig build bench-memusage -- [--procs N] [--stack-bytes N]`.
const std = @import("std");
const builtin = @import("builtin");
const otp = @import("otpz");
const Allocator = std.mem.Allocator;
const Node = otp.Node;
const Pid = otp.Pid;
const gen_server = otp.gen_server;

var started = std.atomic.Value(u64).init(0);

const Idle = struct {
    pub const State = struct {};
    pub const Request = void;
    pub const Reply = void;
    pub const Msg = void;

    pub fn init(alloc: Allocator, args: void) !State {
        _ = alloc;
        _ = args;
        _ = started.fetchAdd(1, .monotonic);
        return .{};
    }

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        _ = .{ state, ctx, from, ref, req };
        return .{ .reply = {} };
    }

    pub fn handle_cast(state: *State, ctx: *gen_server.Context, msg: Msg) !gen_server.CastAction {
        _ = .{ state, ctx, msg };
        return .ok;
    }
};
const IdleSrv = gen_server.Server(Idle);

const Mem = struct {
    resident: u64 = 0,
    virtual: u64 = 0,
};

fn readMem(io: std.Io, alloc: Allocator) !Mem {
    if (builtin.os.tag == .macos) {
        var info: std.c.mach_task_basic_info = undefined;
        var count: std.c.mach_msg_type_number_t = std.c.MACH.TASK.BASIC.INFO_COUNT;
        const kr = std.c.task_info(
            std.c.mach_task_self(),
            std.c.MACH.TASK.BASIC.INFO,
            @ptrCast(&info),
            &count,
        );
        if (kr != 0) return error.MemoryInfoUnavailable;
        return .{
            .resident = @intCast(info.resident_size),
            .virtual = @intCast(info.virtual_size),
        };
    }
    if (builtin.os.tag == .linux) {
        const data = try std.Io.Dir.cwd().readFileAlloc(io, "/proc/self/statm", alloc, .limited(256));
        defer alloc.free(data);
        var it = std.mem.tokenizeAny(u8, data, " \t\r\n");
        const size_s = it.next() orelse return error.MemoryInfoUnavailable;
        const rss_s = it.next() orelse return error.MemoryInfoUnavailable;
        const size_pages = try std.fmt.parseInt(u64, size_s, 10);
        const rss_pages = try std.fmt.parseInt(u64, rss_s, 10);
        return .{
            .resident = rss_pages * 4096,
            .virtual = size_pages * 4096,
        };
    }
    return .{};
}

fn mib(bytes: u64) f64 {
    return @as(f64, @floatFromInt(bytes)) / (1024.0 * 1024.0);
}

fn kib(bytes: u64) f64 {
    return @as(f64, @floatFromInt(bytes)) / 1024.0;
}

fn sub(a: u64, b: u64) u64 {
    return if (a > b) a - b else 0;
}

const Options = struct {
    procs: u32 = 10_000,
    stack_bytes: u32 = 16 * 1024,
};

fn usage() void {
    std.debug.print(
        \\usage: zig build bench-memusage -- [flags]
        \\  --procs N        number of idle processes to spawn (default 10000)
        \\  --stack-bytes N  per-process fiber stack reservation (default 16384)
        \\  --retention     run the 256-actor burst and recovery workload instead
        \\  --retain-bytes N  per-actor retention in burst mode (default unlimited)
        \\  --help           show this help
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
    var retention = false;
    var limit: ?usize = null;
    var idle_options = false;
    var arg_i: usize = 1;
    while (arg_i < argv.len) : (arg_i += 1) {
        const arg = argv[arg_i];
        if (std.mem.eql(u8, arg, "--procs")) {
            arg_i += 1;
            if (arg_i >= argv.len) return error.MissingArgument;
            idle_options = true;
            opts.procs = try std.fmt.parseInt(u32, argv[arg_i], 10);
        } else if (std.mem.eql(u8, arg, "--stack-bytes")) {
            arg_i += 1;
            if (arg_i >= argv.len) return error.MissingArgument;
            idle_options = true;
            opts.stack_bytes = try std.fmt.parseInt(u32, argv[arg_i], 10);
        } else if (std.mem.eql(u8, arg, "--retention")) {
            retention = true;
        } else if (std.mem.eql(u8, arg, "--retain-bytes")) {
            arg_i += 1;
            if (arg_i >= argv.len) return error.MissingArgument;
            limit = try std.fmt.parseInt(usize, argv[arg_i], 10);
        } else if (std.mem.eql(u8, arg, "--help") or std.mem.eql(u8, arg, "-h")) {
            usage();
            return;
        } else {
            std.debug.print("unknown option: {s}\n", .{arg});
            usage();
            return error.InvalidArgument;
        }
    }
    if (retention) {
        if (idle_options) return error.InvalidArgument;
        return benchRetention(io, limit);
    }
    if (limit != null) return error.InvalidArgument;
    if (opts.procs == 0 or opts.stack_bytes == 0) return error.InvalidArgument;
    if (opts.procs > (1 << 24)) return error.TooManyProcesses;

    std.debug.print("-------------------------- MEMORY USAGE (start) ----------------------------------\n", .{});
    std.debug.print("configured: procs={d} stack_bytes={d} (reserved stacks {d:.2} MiB)\n", .{
        opts.procs, opts.stack_bytes, mib(@as(u64, opts.procs) * opts.stack_bytes),
    });
    std.debug.print("static: sizeof(Proc)={d} B  sizeof(IdleSrv)={d} B  stack={d} B\n", .{
        @sizeOf(otp.runtime.Proc), @sizeOf(IdleSrv), opts.stack_bytes,
    });

    const baseline = try readMem(io, alloc);
    std.debug.print("baseline:  resident {d:.2} MiB  virtual {d:.2} MiB\n", .{
        mib(baseline.resident), mib(baseline.virtual),
    });

    const node = try Node.init(alloc, io, "mem@127.0.0.1", .{
        .log_sink = .none,
        .log_level = .err,
        .max_procs = opts.procs,
        .stack_bytes = opts.stack_bytes,
    });
    defer node.deinit();

    const after_init = try readMem(io, alloc);
    std.debug.print("node init: resident +{d:.2} MiB  virtual +{d:.2} MiB (pools + reserved stacks)\n", .{
        mib(sub(after_init.resident, baseline.resident)),
        mib(sub(after_init.virtual, baseline.virtual)),
    });

    started.store(0, .monotonic);
    const spawn_t0 = std.Io.Timestamp.now(io, .awake);
    var i: u32 = 0;
    while (i < opts.procs) : (i += 1) {
        _ = try IdleSrv.spawn(node, {}, .{});
    }
    const spawn_send_ns = spawn_t0.durationTo(std.Io.Timestamp.now(io, .awake)).nanoseconds;

    var waited: usize = 0;
    while (started.load(.monotonic) < opts.procs and waited < 60_000) : (waited += 1) {
        std.Io.sleep(io, .fromMilliseconds(1), .awake) catch {};
    }
    if (started.load(.monotonic) < opts.procs) return error.StartTimeout;
    const spawn_elapsed_ns = spawn_t0.durationTo(std.Io.Timestamp.now(io, .awake)).nanoseconds;

    const after_spawn = try readMem(io, alloc);
    const resident_delta = sub(after_spawn.resident, after_init.resident);
    const virtual_delta = sub(after_spawn.virtual, after_init.virtual);
    const resident_per_proc = resident_delta / opts.procs;
    const virtual_per_proc = virtual_delta / opts.procs;
    const spawned = node.snapshot().spawned;

    std.debug.print("spawned {d} processes (spawn calls {d:.2} ms, all initialized {d:.2} ms)\n", .{
        spawned,
        @as(f64, @floatFromInt(spawn_send_ns)) / 1_000_000.0,
        @as(f64, @floatFromInt(spawn_elapsed_ns)) / 1_000_000.0,
    });
    std.debug.print("after spawn: resident +{d:.2} MiB ({d} B/process, {d:.2} KiB/proc)  virtual +{d:.2} MiB ({d} B/process)\n", .{
        mib(resident_delta),
        resident_per_proc,
        kib(resident_per_proc),
        mib(virtual_delta),
        virtual_per_proc,
    });
    std.debug.print("total:       resident {d:.2} MiB  virtual {d:.2} MiB\n", .{
        mib(after_spawn.resident), mib(after_spawn.virtual),
    });
    std.debug.print("memusage.per_proc {d} ops {d:.1} B/op {d:.2} MiB\n", .{
        opts.procs,
        @as(f64, @floatFromInt(resident_per_proc)),
        mib(after_spawn.resident),
    });
    std.debug.print("-------------------------- MEMORY USAGE (end) ----------------------------------\n", .{});
    std.debug.print("\ndone.\n", .{});
}

// Mutable slices force a decode allocation; EDF borrows immutable bytes.
const Probe = struct {
    pub const State = void;
    pub const Args = void;
    pub const Request = []u8;
    pub const Reply = u32;

    pub fn init(_: Allocator, _: Args) !State {
        return {};
    }

    pub fn handle_call(_: *State, _: *gen_server.Context, _: Pid, _: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        return .{ .reply = @intCast(req.len) };
    }
};
const ProbeSrv = gen_server.Server(Probe);
const actor_count = 256;

fn reportRetention(node: *Node, io: std.Io, label: []const u8, times: []u64, limit: ?usize) !void {
    const mem = try readMem(io, std.heap.c_allocator);
    var arena = std.heap.ArenaAllocator.init(std.heap.c_allocator);
    defer arena.deinit();
    const list = try otp.inspect.processList(node, arena.allocator(), .{ .limit = actor_count });
    if (list.processes.len != actor_count) return error.ProcessCount;
    var bytes: u64 = 0;
    for (list.processes) |proc| {
        if (limit) |cap| if (proc.arena_bytes > cap) return error.RetentionExceeded;
        bytes += proc.arena_bytes;
    }
    std.mem.sort(u64, times, {}, std.sort.asc(u64));
    std.debug.print("{s} calls={d} p50_ns={d} p99_ns={d} rss_mib={d:.3} arena_mib={d:.3}\n", .{
        label, times.len, times[times.len / 2], times[times.len * 99 / 100], mib(mem.resident), mib(bytes),
    });
}

fn benchRetention(io: std.Io, limit: ?usize) !void {
    const alloc = std.heap.c_allocator;
    const node = try Node.init(alloc, io, "bench-retain", .{ .log_sink = .none, .message_arena_retain_bytes = limit });
    defer node.deinit();
    var ids: [actor_count]Pid = undefined;
    const buf = try alloc.alloc(u8, 256 * 1024);
    defer alloc.free(buf);
    @memset(buf, 42);
    for (&ids) |*pid| pid.* = try ProbeSrv.spawn(node, {}, .{});
    var times: [8192]u64 = undefined;
    const Phase = struct { name: []const u8, size: usize, count: usize = actor_count };
    for ([_]Phase{
        .{ .name = "warm", .size = 64 },
        .{ .name = "burst", .size = buf.len },
        .{ .name = "small", .size = 64, .count = times.len },
        .{ .name = "repeat", .size = buf.len },
    }) |phase| {
        for (times[0..phase.count], 0..) |*elapsed, i| {
            const start = std.Io.Timestamp.now(io, .awake);
            const len = try ProbeSrv.call(node, ids[i % ids.len], buf[0..phase.size], 3000);
            elapsed.* = @intCast(start.durationTo(std.Io.Timestamp.now(io, .awake)).nanoseconds);
            if (len != phase.size) return error.WrongLength;
        }
        try reportRetention(node, io, phase.name, times[0..phase.count], limit);
    }
}
