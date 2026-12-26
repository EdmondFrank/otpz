//! Serial latency and throughput, with allocation counters in a separate pass.
const std = @import("std");
const otp = @import("otpz");
const Allocator = std.mem.Allocator;
const Alignment = std.mem.Alignment;
const Node = otp.Node;
const Meter = struct {
    backing: Allocator,
    calls: std.atomic.Value(usize) = .init(0),
    bytes: std.atomic.Value(usize) = .init(0),
    fn get(raw: *anyopaque) *Meter {
        return @ptrCast(@alignCast(raw));
    }
    fn alloc(raw: *anyopaque, len: usize, alignment: Alignment, pc: usize) ?[*]u8 {
        const m = get(raw);
        const ptr = m.backing.rawAlloc(len, alignment, pc) orelse return null;
        _ = m.calls.fetchAdd(1, .monotonic);
        _ = m.bytes.fetchAdd(len, .monotonic);
        return ptr;
    }
    fn resize(raw: *anyopaque, bytes: []u8, alignment: Alignment, len: usize, pc: usize) bool {
        return get(raw).backing.rawResize(bytes, alignment, len, pc);
    }
    fn remap(raw: *anyopaque, bytes: []u8, alignment: Alignment, len: usize, pc: usize) ?[*]u8 {
        return get(raw).backing.rawRemap(bytes, alignment, len, pc);
    }
    fn free(raw: *anyopaque, bytes: []u8, alignment: Alignment, pc: usize) void {
        get(raw).backing.rawFree(bytes, alignment, pc);
    }
    fn allocator(m: *Meter) Allocator {
        return .{ .ptr = m, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }
};
const Echo = otp.gen_server.Server(struct {
    pub const State = void;
    pub const Request = u32;
    pub const Reply = u32;
    pub fn init(_: Allocator, _: void) !State {}
    pub fn handle_call(_: *State, _: *otp.gen_server.Context, _: otp.Pid, _: otp.Ref, req: Request) !otp.gen_server.CallAction(Reply) {
        return .{ .reply = req };
    }
});
const Counters = struct {
    idle: u64 = 0,
    fallback: u64 = 0,
    fn read(n: *Node, raw: *anyopaque) void {
        const c: *Counters = @ptrCast(@alignCast(raw));
        c.* = .{ .idle = n.scheduler_idle_ns, .fallback = n.buffers.fallback_allocations };
    }
    fn sample(n: *Node) Counters {
        var c = Counters{};
        n.runOnScheduler(read, &c);
        return c;
    }
};
const Target = struct {
    caller: *Node,
    host: *Node,
    pid: otp.Pid,
    fn call(c: Target, value: u32) !void {
        const result = if (c.caller == c.host) try Echo.call(c.host, c.pid, value, 2000) else try c.caller.dist.callByName(c.host.id, "echo", value, u32, 2000, c.caller.alloc);
        if (result != value) return error.WrongReply;
    }
    fn measure(c: Target, meter: ?*Meter) !void {
        const name: []const u8 = if (c.host == c.caller) "local" else "loopback";
        for (0..512) |i| try c.call(@intCast(i));
        if (meter) |m| {
            const before = Counters.sample(c.host);
            const calls = m.calls.load(.monotonic);
            const bytes = m.bytes.load(.monotonic);
            const start = std.Io.Timestamp.now(c.host.io, .awake);
            for (0..1024) |i| try c.call(@intCast(i));
            const after = Counters.sample(c.host);
            const elapsed = start.durationTo(std.Io.Timestamp.now(c.host.io, .awake)).nanoseconds;
            std.debug.print("{s} 1024 calls: allocs={d} bytes={d} fallback={d} host_idle_pct={d}\n", .{ name, m.calls.load(.monotonic) - calls, m.bytes.load(.monotonic) - bytes, after.fallback - before.fallback, @divTrunc(@as(i96, after.idle - before.idle) * 100, elapsed) });
            return;
        }
        var samples: [8192]u64 = undefined;
        const start = std.Io.Timestamp.now(c.host.io, .awake);
        for (&samples, 0..) |*ns, i| {
            const t = std.Io.Timestamp.now(c.host.io, .awake);
            try c.call(@intCast(i));
            ns.* = @intCast(t.durationTo(std.Io.Timestamp.now(c.host.io, .awake)).nanoseconds);
        }
        const elapsed = start.durationTo(std.Io.Timestamp.now(c.host.io, .awake)).nanoseconds;
        std.mem.sortUnstable(u64, &samples, {}, std.sort.asc(u64));
        std.debug.print("{s} calls/s={d} p50_ns={d} p95_ns={d} p99_ns={d}\n", .{ name, @divTrunc(samples.len * std.time.ns_per_s, elapsed), samples[4095], samples[7782], samples[8110] });
    }
};
pub fn run(a: Allocator, io: std.Io) !void {
    var meter = Meter{ .backing = a };
    for ([_]?*Meter{ null, &meter }) |m| {
        var cluster = try otp.testing.Cluster.init(if (m) |counter| counter.allocator() else a, io, &.{ "client", "host" });
        defer cluster.deinit();
        const host = try cluster.node(1);
        const pid = try Echo.start(host, {}, .{ .name = "echo" });
        var c = Target{ .caller = host, .host = host, .pid = pid };
        try c.measure(m);
        try cluster.connect(0, 1);
        c.caller = try cluster.node(0);
        try c.measure(m);
    }
}
