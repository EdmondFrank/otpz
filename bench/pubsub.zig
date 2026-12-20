//! Distributed pub/sub benchmark aligned with
//! ergo-services/benchmarks/distributed-pub-sub-1M: one producer node publishes
//! one event to N consumer nodes with M subscribers each, relying on
//! subscription sharing (one network frame per consumer node).
//!
//! Run with: `zig build bench-pubsub -- [--quick]` (default 10 x 100,000 = 1M).
const std = @import("std");
const builtin = @import("builtin");
const otp = @import("otpz");
const gen_server = otp.gen_server;
const Node = otp.Node;
const Pid = otp.Pid;
const Allocator = std.mem.Allocator;

const COOKIE = "otpz-pubsub-cookie";
const EVENT_NAME = "benchmark.event";
const LISTEN = "127.0.0.1:49610";
const PRODUCER_NAME = "producer@127.0.0.1";

const EventPayload = struct { payload: []const u8 };

const Consumer = struct {
    pub const State = struct {
        received: *std.atomic.Value(u64),
    };
    pub const Args = struct {
        event: otp.Event,
        ready: *std.atomic.Value(u64),
        received: *std.atomic.Value(u64),
    };
    pub const Request = void;
    pub const Reply = void;
    pub const Msg = void;
    pub const EventMsg = EventPayload;

    pub fn init_ctx(alloc: Allocator, ctx: *gen_server.Context, args: Args) !State {
        _ = alloc;
        try otp.events.monitorEvent(ctx.node, ctx.selfPid(), args.event);
        _ = args.ready.fetchAdd(1, .monotonic);
        return .{ .received = args.received };
    }

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: void) !gen_server.CallAction(Reply) {
        _ = state;
        _ = ctx;
        _ = from;
        _ = ref;
        _ = req;
        return .{ .reply = {} };
    }

    pub fn handle_event(
        state: *State,
        ctx: *gen_server.Context,
        from: Pid,
        event: otp.Event,
        timestamp: i64,
        message: EventMsg,
    ) !gen_server.CastAction {
        _ = ctx;
        _ = from;
        _ = event;
        _ = timestamp;
        _ = message;
        _ = state.received.fetchAdd(1, .monotonic);
        return .ok;
    }
};
const ConsumerSrv = gen_server.Server(Consumer);

const Options = struct {
    nodes: usize = 10,
    per_node: usize = 100_000,
    stack_bytes: u32 = 4096,
    quick: bool = false,
};

fn usage() void {
    std.debug.print(
        \\usage: zig build bench-pubsub -- [flags]
        \\  --nodes N         consumer nodes (default 10)
        \\  --per-node N      subscribers per consumer node (default 100000)
        \\  --stack-bytes N   fiber stack size per process (default 4096)
        \\  --quick           smoke test: 10 nodes x 10000 subscribers
        \\  --help            show this help
        \\
    , .{});
}

fn waitCount(io: std.Io, counter: *std.atomic.Value(u64), target: u64, timeout_ms: u64) !void {
    var waited: u64 = 0;
    while (counter.load(.monotonic) < target) {
        std.Io.sleep(io, .fromMilliseconds(1), .awake) catch {};
        waited += 1;
        if (waited >= timeout_ms) return error.Timeout;
    }
}

fn spinWait(io: std.Io, counter: *std.atomic.Value(u64), target: u64, start: std.Io.Timestamp) !i96 {
    var spins: u64 = 0;
    while (counter.load(.monotonic) < target) : (spins += 1) {
        std.atomic.spinLoopHint();
        if (spins % 200_000 == 0) {
            const elapsed = start.durationTo(std.Io.Timestamp.now(io, .awake)).nanoseconds;
            if (elapsed > 120 * std.time.ns_per_s) return error.Timeout;
        }
    }
    return start.durationTo(std.Io.Timestamp.now(io, .awake)).nanoseconds;
}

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

fn sub(a: u64, b: u64) u64 {
    return if (a > b) a - b else 0;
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
        if (std.mem.eql(u8, arg, "--nodes")) {
            arg_i += 1;
            if (arg_i >= argv.len) return error.MissingArgument;
            opts.nodes = try std.fmt.parseInt(usize, argv[arg_i], 10);
        } else if (std.mem.eql(u8, arg, "--per-node")) {
            arg_i += 1;
            if (arg_i >= argv.len) return error.MissingArgument;
            opts.per_node = try std.fmt.parseInt(usize, argv[arg_i], 10);
        } else if (std.mem.eql(u8, arg, "--stack-bytes")) {
            arg_i += 1;
            if (arg_i >= argv.len) return error.MissingArgument;
            opts.stack_bytes = try std.fmt.parseInt(u32, argv[arg_i], 10);
        } else if (std.mem.eql(u8, arg, "--quick")) {
            opts.quick = true;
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
        opts.nodes = 10;
        opts.per_node = 10_000;
    }
    if (opts.nodes == 0 or opts.per_node == 0) return error.InvalidArgument;
    if (opts.stack_bytes < 1024) return error.InvalidArgument;
    const total: usize = std.math.mul(usize, opts.nodes, opts.per_node) catch return error.InvalidArgument;

    std.debug.print("=================================================================\n", .{});
    std.debug.print("Distributed Pub/Sub Benchmark: 1 Event -> {d} Subscribers\n", .{total});
    std.debug.print("=================================================================\n", .{});
    std.debug.print("Consumer nodes: {d}, subscribers per node: {d}, stack bytes: {d}\n\n", .{ opts.nodes, opts.per_node, opts.stack_bytes });

    std.debug.print("Step 1-2: Starting producer and {d} consumer nodes...\n", .{opts.nodes});
    const producer = try Node.init(alloc, io, PRODUCER_NAME, .{
        .cookie = COOKIE,
        .listen = LISTEN,
        .log_sink = .none,
        .log_level = .err,
        .max_procs = 8,
    });
    defer producer.deinit();

    var consumer_nodes: std.ArrayList(*Node) = .empty;
    defer {
        for (consumer_nodes.items) |n| n.deinit();
        consumer_nodes.deinit(alloc);
    }

    std.debug.print("Step 3: Starting and connecting consumer nodes...\n", .{});
    var node_i: usize = 0;
    while (node_i < opts.nodes) : (node_i += 1) {
        var name_buf: [64]u8 = undefined;
        const name = try std.fmt.bufPrint(&name_buf, "consumer{d}@127.0.0.1", .{node_i + 1});
        const cnode = try Node.init(alloc, io, name, .{
            .cookie = COOKIE,
            .log_sink = .none,
            .log_level = .err,
            .max_procs = @intCast(opts.per_node),
            .stack_bytes = opts.stack_bytes,
            .mailbox_max = 8,
        });
        errdefer cnode.deinit();
        try consumer_nodes.append(alloc, cnode);
        const remote_id = try cnode.dist.connect(LISTEN);
        if (remote_id != producer.id) return error.NodeIdMismatch;
    }

    std.debug.print("Step 4: Registering event...\n", .{});
    const token = try otp.events.registerEvent(producer, EVENT_NAME);
    const event = otp.Event{ .node = producer.id, .name = EVENT_NAME };

    const mem_before = try readMem(io, alloc);
    std.debug.print("Step 5: Spawning {d} consumers ({d} per node)...\n", .{ total, opts.per_node });
    var ready = std.atomic.Value(u64).init(0);
    var received = std.atomic.Value(u64).init(0);
    const spawn_start = std.Io.Timestamp.now(io, .awake);
    for (consumer_nodes.items) |cnode| {
        var j: usize = 0;
        while (j < opts.per_node) : (j += 1) {
            _ = try ConsumerSrv.spawn(cnode, .{
                .event = event,
                .ready = &ready,
                .received = &received,
            }, .{});
        }
    }
    std.debug.print("Step 6: Waiting for all consumers to subscribe...\n", .{});
    try waitCount(io, &ready, @intCast(total), 180_000);
    // Wait for the owner node to acknowledge each consumer node's single
    // subscription frame (subscription sharing: one ack per node).
    var acked_nodes: usize = 0;
    var ack_spins: u64 = 0;
    while (acked_nodes < consumer_nodes.items.len) {
        acked_nodes = 0;
        for (consumer_nodes.items) |cnode| {
            if (cnode.events.acked.load(.acquire) > 0) acked_nodes += 1;
        }
        ack_spins += 1;
        if (ack_spins > 180_000) return error.Timeout;
        std.Io.sleep(io, .fromMilliseconds(1), .awake) catch {};
    }
    const mem_after_sub = try readMem(io, alloc);
    const spawn_ns = spawn_start.durationTo(std.Io.Timestamp.now(io, .awake)).nanoseconds;
    std.debug.print("All {d} consumers subscribed in {d:.2} ms\n\n", .{ total, @as(f64, @floatFromInt(spawn_ns)) / 1_000_000.0 });

    std.debug.print("=================================================================\n", .{});
    std.debug.print("BENCHMARK START: Publishing 1 event to {d} subscribers\n", .{total});
    std.debug.print("=================================================================\n", .{});

    const t0 = std.Io.Timestamp.now(io, .awake);
    try otp.events.sendEvent(producer, EVENT_NAME, token, EventPayload{ .payload = "test" });
    const publish_ns = t0.durationTo(std.Io.Timestamp.now(io, .awake)).nanoseconds;
    const total_ns = try spinWait(io, &received, @intCast(total), t0);
    const mem_after_deliver = try readMem(io, alloc);

    const elapsed_f: f64 = @floatFromInt(if (total_ns > 0) total_ns else 1);
    const total_f: f64 = @floatFromInt(total);
    const ns_per_op = elapsed_f / total_f;
    const ops_per_sec = total_f * @as(f64, @floatFromInt(std.time.ns_per_s)) / elapsed_f;
    const publish_f: f64 = @floatFromInt(publish_ns);

    std.debug.print("\n=================================================================\n", .{});
    std.debug.print("BENCHMARK RESULTS\n", .{});
    std.debug.print("=================================================================\n", .{});
    std.debug.print("Total subscribers:       {d}\n", .{total});
    std.debug.print("Consumer nodes:          {d}\n", .{opts.nodes});
    std.debug.print("Subscribers per node:    {d}\n\n", .{opts.per_node});
    std.debug.print("Time to publish:         {d:.2} µs\n", .{publish_f / 1000.0});
    std.debug.print("Time to deliver all:     {d:.3} ms\n", .{@as(f64, @floatFromInt(total_ns)) / 1_000_000.0});
    std.debug.print("Network messages sent:   {d} (1 per consumer node)\n", .{opts.nodes});
    std.debug.print("Delivery rate:           {d:.0} msg/sec\n", .{ops_per_sec});
    std.debug.print("Resident memory:         before spawn {d:.2} MiB, after subscribers +{d:.2} MiB ({d:.2} MiB), after delivery {d:.2} MiB\n", .{
        mib(mem_before.resident),
        mib(sub(mem_after_sub.resident, mem_before.resident)),
        mib(mem_after_sub.resident),
        mib(mem_after_deliver.resident),
    });
    std.debug.print("Virtual memory:          after subscribers {d:.2} MiB, after delivery {d:.2} MiB\n", .{
        mib(mem_after_sub.virtual), mib(mem_after_deliver.virtual),
    });
    std.debug.print("=================================================================\n", .{});
    std.debug.print("{s:<30} {d:>10} ops  {d:>12.1} ns/op  {d:>12.1} ops/s\n", .{ "pubsub.deliver", total, ns_per_op, ops_per_sec });
    std.debug.print("\ndone.\n", .{});
}
