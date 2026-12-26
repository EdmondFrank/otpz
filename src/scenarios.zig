//! Reproducible integration scenarios shared by smoke and extended tests.
const std = @import("std");
const otp = @import("otpz");
const t = std.testing;
const f = otp.testing;
const edf = otp.edf;

const Counter = struct {
    pub const State = u64;
    pub const Request = enum { read };
    pub const Reply = u64;
    pub const Msg = u32;
    pub fn init(_: std.mem.Allocator, _: void) !State {
        return 0;
    }
    pub fn handle_call(s: *State, _: *otp.gen_server.Context, _: otp.Pid, _: otp.Ref, _: Request) !otp.gen_server.CallAction(Reply) {
        return .{ .reply = s.* };
    }
    pub fn handle_cast(s: *State, _: *otp.gen_server.Context, amount: Msg) !otp.gen_server.CastAction {
        s.* += amount;
        return .ok;
    }
};
const S = otp.gen_server.Server(Counter);
const Event = enum { cast, drop, delay, cancel, crash, partition, timeout, remote };
const Action = struct { event: Event, amount: u32 };

fn clean(node: *otp.runtime.Node, pid: ?otp.Pid) !void {
    const view = try f.snapshot(node, pid);
    try view.expectTimers(0, null);
    if (pid != null) try view.expectMailbox(0);
    try t.expectEqual(0, view.pending_calls);
    try t.expectEqual(0, view.delayed);
    try t.expectEqual(0, view.fault_remaining);
}

pub fn lifecycle(seed: u64, steps: u32) !void {
    var prng = std.Random.DefaultPrng.init(seed);
    const random = prng.random();
    var history: [32]Action = undefined;
    var count: usize = 0;
    errdefer {
        std.debug.print("replay: zig build soak -Dscenario-seed={d} -Dsoak-rounds=1 -Dsoak-steps={d}\n", .{ seed, steps });
        for (count -| history.len..count) |i| {
            const a = history[i % history.len];
            std.debug.print("step {d}: {s} {d}\n", .{ i, @tagName(a.event), a.amount });
        }
    }
    var cluster = try f.Cluster.initWith(t.allocator, t.io, &.{
        .{ .label = "caller" },
        .{ .label = "receiver", .options = .{ .manual_clock = true, .log_sink = .none } },
    });
    defer cluster.deinit();
    const client = try cluster.node(0);
    const n = try cluster.node(1);
    try cluster.connect(0, 1);
    const name = "scenario";
    const read = Counter.Request.read;
    var pid = try S.start(n, {}, .{ .name = name });
    var expected: u64 = 0;
    for (0..steps) |_| {
        const event = random.enumValue(Event);
        const amount = random.intRangeAtMost(u32, 1, 100);
        history[count % history.len] = .{ .event = event, .amount = amount };
        count += 1;
        switch (event) {
            .cast => {
                try t.expect(S.cast(n, pid, amount));
                expected += amount;
            },
            .drop => {
                try f.inject(n, .{ .target = pid, .kind = .cast, .action = .drop });
                try t.expect(S.cast(n, pid, amount));
            },
            .delay => {
                try f.inject(n, .{ .target = pid, .kind = .cast, .action = .{ .delay_ms = amount } });
                try t.expect(S.cast(n, pid, amount));
                try n.advanceClock(amount - 1);
                try t.expectEqual(expected, try S.call(n, pid, .read, 2000));
                try n.advanceClock(1);
                expected += amount;
            },
            .cancel => {
                const id = try n.sendAfter(amount, .{ .pid = pid }, amount);
                try t.expect(n.cancelTimer(id));
                try n.advanceClock(amount);
            },
            .crash => {
                try f.crash(n, pid, 2000);
                const old = pid;
                pid = try S.start(n, {}, .{ .name = name });
                try t.expect(!old.eql(pid));
                try t.expect(!S.cast(n, old, amount));
                expected = 0;
            },
            .partition => {
                try cluster.partition(0, 1);
                try t.expectError(error.Transport, otp.rpc.call(client, n.id, name, read, u64, 2000, t.allocator));
                try cluster.heal(0, 1);
                try t.expectEqual(expected, try otp.rpc.call(client, n.id, name, read, u64, 2000, t.allocator));
            },
            .timeout => {
                try otp.sys.@"suspend"(n, pid, 2000);
                var pending = try otp.rpc.request(n, n.id, name, read, u64, amount);
                defer pending.deinit();
                try n.advanceClock(amount);
                try t.expect(pending.ready());
                try t.expectError(error.Timeout, pending.collect(t.allocator));
                try otp.sys.@"resume"(n, pid, 2000);
            },
            .remote => {
                try otp.rpc.cast(client, n.id, name, amount);
                expected += amount;
                try t.expectEqual(expected, try otp.rpc.call(client, n.id, name, read, u64, 2000, t.allocator));
            },
        }
        try t.expectEqual(expected, try S.call(n, pid, .read, 2000));
        try clean(n, pid);
        try clean(client, null);
    }
    n.stop(pid, otp.ExitReason.shutdown);
    try t.expect(otp.runtime.waitDead(n, pid, 2000));
    try clean(n, null);
    const stats = n.snapshot();
    try t.expectEqual(stats.spawned, stats.exited);
}

const Record = struct {
    owner: otp.Pid,
    amount: i64,
    enabled: bool,
    data: []const u8,
    samples: []const u32,
    status: union(enum) { idle, ready: u32 },
};

fn checkRecord(value: Record) !void {
    const bytes = try edf.encode(t.allocator, value);
    defer t.allocator.free(bytes);
    try t.expectEqual(try edf.encodedSize(value), bytes.len);
    var storage: [1024]u8 = undefined;
    try t.expectEqualSlices(u8, bytes, try edf.encodeInto(&storage, value));
    const owned = try edf.decode(Record, t.allocator, bytes);
    defer edf.deinit(Record, t.allocator, owned);
    const borrowed = try edf.decodeBorrowed(Record, t.allocator, bytes);
    defer edf.deinitBorrowed(Record, t.allocator, borrowed);
    try t.expectEqualDeep(value, owned);
    try t.expectEqualDeep(value, borrowed);
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const tree = try edf.parse(arena.allocator(), bytes);
    try t.expectEqual(value.owner, tree.get("owner").?.pid);
    try t.expectEqual(value.amount, tree.get("amount").?.int);
    try t.expectEqual(value.enabled, tree.get("enabled").?.boolean);
    try t.expectEqualSlices(u8, value.data, tree.get("data").?.string);
    const items = tree.get("samples").?.list;
    try t.expectEqual(value.samples.len, items.len);
    for (items, value.samples) |item, expected| try t.expectEqual(expected, item.uint);
    const status = tree.get("status").?.union_value;
    try t.expectEqualStrings(@tagName(value.status), status.tag);
    switch (value.status) {
        .idle => try t.expect(status.payload.* == .nil),
        .ready => |expected| try t.expectEqual(expected, status.payload.uint),
    }
}

pub fn codec(seed: u64, cases: u32) !void {
    var prng = std.Random.DefaultPrng.init(seed);
    const random = prng.random();
    var bytes: [256]u8 = undefined;
    var samples: [32]u32 = undefined;
    for (0..cases) |i| {
        errdefer std.debug.print("EDF case {d}; replay: zig build fuzz-edf -Dscenario-seed={d} -Dedf-cases={d}\n", .{ i, seed, i + 1 });
        // Independently generate a valid, fixed-width EDF scalar frame. This
        // also checks decoding without relying on the encoder as the oracle.
        const scalar = random.int(i64);
        var frame: [10]u8 = undefined;
        frame[0] = edf.version;
        frame[1] = @backingInt(edf.Tag.int);
        std.mem.writeInt(i64, frame[2..10], scalar, .little);
        try t.expectEqual(scalar, try edf.decode(i64, t.allocator, &frame));
        try t.expectEqual(scalar, try edf.decodeBorrowed(i64, t.allocator, &frame));
        random.bytes(&bytes);
        for (&samples) |*item| item.* = random.int(u32);
        const len = switch (i % 8) {
            0 => 0,
            1 => bytes.len,
            else => random.uintAtMost(usize, bytes.len),
        };
        const size = switch (i % 8) {
            0 => samples.len,
            1 => 0,
            else => random.uintAtMost(usize, samples.len),
        };
        try checkRecord(.{
            .owner = .{ .node = random.int(u32), .id = random.int(u64) },
            .amount = switch (i % 8) {
                0 => std.math.minInt(i64),
                1 => std.math.maxInt(i64),
                else => random.int(i64),
            },
            .enabled = random.boolean(),
            .data = bytes[0..len],
            .samples = samples[0..size],
            .status = if (random.boolean()) .idle else .{ .ready = random.int(u32) },
        });
    }
}
