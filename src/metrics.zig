//! Atomic runtime counters plus a named (string-keyed) counter/gauge registry.
const std = @import("std");
const Allocator = std.mem.Allocator;

fn spinLock(m: *std.atomic.Value(bool)) void {
    while (m.cmpxchgWeak(false, true, .acquire, .monotonic) != null) {
        std.atomic.spinLoopHint();
    }
}
fn spinUnlock(m: *std.atomic.Value(bool)) void {
    m.store(false, .release);
}

pub const Snapshot = struct {
    spawned: u64,
    exited: u64,
    messages_sent: u64,
    messages_received: u64,
    calls: u64,
    call_timeouts: u64,
    remote_sent: u64,
    remote_received: u64,
    restarts: u64,
    drops: u64,
};

pub const Named = struct { name: []const u8, value: i64 };

pub const Metrics = struct {
    alloc: Allocator,
    lock: std.atomic.Value(bool) = .init(false),
    counters: std.StringHashMapUnmanaged(u64) = .empty,
    gauges: std.StringHashMapUnmanaged(i64) = .empty,

    spawned: std.atomic.Value(u64) = .init(0),
    exited: std.atomic.Value(u64) = .init(0),
    messages_sent: std.atomic.Value(u64) = .init(0),
    messages_received: std.atomic.Value(u64) = .init(0),
    calls: std.atomic.Value(u64) = .init(0),
    call_timeouts: std.atomic.Value(u64) = .init(0),
    remote_sent: std.atomic.Value(u64) = .init(0),
    remote_received: std.atomic.Value(u64) = .init(0),
    restarts: std.atomic.Value(u64) = .init(0),
    drops: std.atomic.Value(u64) = .init(0),

    pub fn init(alloc: Allocator) Metrics {
        return .{ .alloc = alloc };
    }

    pub fn deinit(self: *Metrics) void {
        var it = self.counters.iterator();
        while (it.next()) |e| self.alloc.free(e.key_ptr.*);
        self.counters.deinit(self.alloc);
        var it2 = self.gauges.iterator();
        while (it2.next()) |e| self.alloc.free(e.key_ptr.*);
        self.gauges.deinit(self.alloc);
    }

    /// Add to a named counter (creating it on first use).
    pub fn incr(self: *Metrics, name: []const u8, delta: u64) void {
        spinLock(&self.lock);
        defer spinUnlock(&self.lock);
        const gop = self.counters.getOrPut(self.alloc, name) catch return;
        if (!gop.found_existing) {
            gop.key_ptr.* = self.alloc.dupe(u8, name) catch {
                _ = self.counters.remove(name);
                return;
            };
            gop.value_ptr.* = 0;
        }
        gop.value_ptr.* += delta;
    }

    pub fn setGauge(self: *Metrics, name: []const u8, value: i64) void {
        spinLock(&self.lock);
        defer spinUnlock(&self.lock);
        const gop = self.gauges.getOrPut(self.alloc, name) catch return;
        if (!gop.found_existing) {
            gop.key_ptr.* = self.alloc.dupe(u8, name) catch {
                _ = self.gauges.remove(name);
                return;
            };
        }
        gop.value_ptr.* = value;
    }

    pub fn getCounter(self: *Metrics, name: []const u8) ?u64 {
        spinLock(&self.lock);
        defer spinUnlock(&self.lock);
        return self.counters.get(name);
    }

    pub fn getGauge(self: *Metrics, name: []const u8) ?i64 {
        spinLock(&self.lock);
        defer spinUnlock(&self.lock);
        return self.gauges.get(name);
    }

    pub fn snapshot(self: *const Metrics) Snapshot {
        return .{
            .spawned = self.spawned.load(.monotonic),
            .exited = self.exited.load(.monotonic),
            .messages_sent = self.messages_sent.load(.monotonic),
            .messages_received = self.messages_received.load(.monotonic),
            .calls = self.calls.load(.monotonic),
            .call_timeouts = self.call_timeouts.load(.monotonic),
            .remote_sent = self.remote_sent.load(.monotonic),
            .remote_received = self.remote_received.load(.monotonic),
            .restarts = self.restarts.load(.monotonic),
            .drops = self.drops.load(.monotonic),
        };
    }

    /// Copy named gauges (caller frees names with `alloc`).
    pub fn listGauges(self: *Metrics, alloc: Allocator) ![]Named {
        spinLock(&self.lock);
        defer spinUnlock(&self.lock);
        var out: std.ArrayList(Named) = .empty;
        errdefer out.deinit(alloc);
        var it = self.gauges.iterator();
        while (it.next()) |e| {
            try out.append(alloc, .{ .name = try alloc.dupe(u8, e.key_ptr.*), .value = e.value_ptr.* });
        }
        return out.toOwnedSlice(alloc);
    }

    /// Copy named counters into `out` (caller frees names with `alloc`).
    pub fn listCounters(self: *Metrics, alloc: Allocator) ![]Named {
        spinLock(&self.lock);
        defer spinUnlock(&self.lock);
        var out: std.ArrayList(Named) = .empty;
        errdefer out.deinit(alloc);
        var it = self.counters.iterator();
        while (it.next()) |e| {
            try out.append(alloc, .{ .name = try alloc.dupe(u8, e.key_ptr.*), .value = @intCast(e.value_ptr.*) });
        }
        return out.toOwnedSlice(alloc);
    }
};
