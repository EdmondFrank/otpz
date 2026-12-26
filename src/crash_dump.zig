//! Bounded abnormal process exits, not native fault or memory dumps.
const std = @import("std");
const runtime = @import("runtime.zig");
const sys = @import("sys.zig");
const Allocator = std.mem.Allocator;
pub const max_records = 64;
pub const max_bytes = 64 * 1024;

// Keep only numeric metadata and closed enums: no borrowed user data.
pub const Record = struct {
    sequence: u64,
    timestamp_ms: i64,
    pid: runtime.Pid,
    behavior: runtime.BehaviorKind,
    reason: runtime.ExitReason.Kind,
    mailbox_depth: u32,
    mailbox_bytes: u64,
    reductions: u64,
    links: usize,
    watchers: usize,
    trace_count: usize,
    last_kind: ?sys.TraceKind,
};
pub const Snapshot = struct {
    schema_version: u32 = 1,
    capacity: usize,
    total: u64,
    records: []const Record,
};

pub const History = struct {
    slots: []Record,
    total: u64 = 0,
    head: usize = 0,

    pub fn init(a: Allocator, capacity: usize) !History {
        if (capacity > max_records) return error.InvalidCrashCapacity;
        return .{ .slots = try a.alloc(Record, capacity) };
    }
    pub fn deinit(self: *History, a: Allocator) void {
        a.free(self.slots);
    }

    /// Scheduler only, before mailbox and trace teardown.
    pub fn capture(self: *History, p: *runtime.Proc) void {
        if (self.slots.len == 0 or !p.exit_reason.isAbnormal()) return;
        self.total +|= 1;
        self.slots[self.head] = .{
            .sequence = self.total,
            .timestamp_ms = @intCast(@divTrunc(std.Io.Timestamp.now(p.io, .real).nanoseconds, 1_000_000)),
            .pid = p.pid,
            .behavior = p.behavior.kind,
            .reason = p.exit_reason.kind,
            .mailbox_depth = p.mb_count,
            .mailbox_bytes = p.mailbox_payload_bytes,
            .reductions = p.total_reductions,
            .links = p.links.items.len,
            .watchers = p.watchers.items.len,
            .trace_count = if (p.trace_ring) |ring| ring.len else 0,
            .last_kind = sys.lastMessageKind(p),
        };
        self.head = (self.head + 1) % self.slots.len;
    }
};

/// Caller frees snapshot.records. Newest matching suffix, oldest first.
pub fn snapshot(node: *runtime.Node, limit: usize, a: Allocator) !Snapshot {
    if (limit > max_records) return error.InvalidLimit;
    const Read = struct {
        limit: usize,
        alloc: Allocator,
        result: anyerror!Snapshot = undefined,
        fn run(n: *runtime.Node, raw: *anyopaque) void {
            const request: *@This() = @ptrCast(@alignCast(raw));
            const h = &n.crashes;
            const capacity = h.slots.len;
            const count: usize = @intCast(@min(request.limit, capacity, h.total));
            const records = request.alloc.alloc(Record, count) catch |err| {
                request.result = err;
                return;
            };
            for (records, 0..) |*out, i| out.* = h.slots[(h.head + capacity - count + i) % capacity];
            request.result = .{ .capacity = capacity, .total = h.total, .records = records };
        }
    };
    var read = Read{ .alloc = a, .limit = limit };
    node.runOnScheduler(Read.run, &read);
    return read.result;
}

/// Encode completely before creating a new file in a trusted directory.
pub fn writeFile(node: *runtime.Node, dir: std.Io.Dir, name: []const u8, limit: usize) !void {
    if (runtime.currentProc() != null) return error.WouldBlock;
    if (name.len == 0 or std.mem.eql(u8, name, ".") or std.mem.eql(u8, name, "..") or std.mem.indexOfAny(u8, name, "/\\\x00") != null) return error.InvalidPath;
    const view = try snapshot(node, limit, node.alloc);
    defer node.alloc.free(view.records);
    const buf = try node.alloc.alloc(u8, max_bytes);
    defer node.alloc.free(buf);
    var w = std.Io.Writer.fixed(buf);
    try std.json.Stringify.value(view, .{}, &w);
    try w.writeByte('\n');
    const file = try dir.createFile(node.io, name, .{ .exclusive = true, .permissions = .fromMode(0o600) });
    errdefer dir.deleteFile(node.io, name) catch {};
    defer file.close(node.io);
    try file.writeStreamingAll(node.io, w.buffered());
}
