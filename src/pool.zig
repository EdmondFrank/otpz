//! Fixed-capacity object pool (zoxy-style): slots allocated once, an intrusive
//! LIFO free list for cache-warm reuse, and no growth path. Exhaustion returns
//! null; callers decide whether to shed or fall back.
const std = @import("std");
const Allocator = std.mem.Allocator;
const assert = std.debug.assert;

pub const sentinel_none: u32 = std.math.maxInt(u32);

pub fn Pool(comptime T: type) type {
    return struct {
        slots: []T,
        next: []u32,
        free_head: u32 = sentinel_none,
        in_use: u32 = 0,
        peak: u32 = 0,

        const Self = @This();

        pub fn init(alloc: Allocator, count: u32) !Self {
            assert(count <= (1 << 24));
            const slots = try alloc.alloc(T, count);
            errdefer alloc.free(slots);
            const next = try alloc.alloc(u32, count);
            for (0..count) |i| {
                const nx: u32 = if (i + 1 < count) @intCast(i + 1) else sentinel_none;
                next[i] = nx;
            }
            return .{
                .slots = slots,
                .next = next,
                .free_head = if (count == 0) sentinel_none else 0,
            };
        }

        pub fn deinit(self: *Self, alloc: Allocator) void {
            alloc.free(self.slots);
            alloc.free(self.next);
            self.* = undefined;
        }

        pub fn acquire(self: *Self) ?*T {
            assert(self.in_use <= self.slots.len);
            if (self.free_head == sentinel_none) return null;
            const idx = self.free_head;
            assert(idx < self.slots.len);
            self.free_head = self.next[idx];
            self.next[idx] = sentinel_none;
            self.in_use += 1;
            if (self.in_use > self.peak) self.peak = self.in_use;
            return &self.slots[idx];
        }

        pub fn release(self: *Self, item: *T) void {
            assert(self.in_use >= 1);
            const idx = self.indexOf(item);
            assert(self.next[idx] == sentinel_none);
            self.next[idx] = self.free_head;
            self.free_head = idx;
            self.in_use -= 1;
        }

        pub fn indexOf(self: *const Self, item: *const T) u32 {
            const base = @intFromPtr(self.slots.ptr);
            const addr = @intFromPtr(item);
            assert(addr >= base);
            const off = addr - base;
            assert(off % @sizeOf(T) == 0);
            const idx = off / @sizeOf(T);
            assert(idx < self.slots.len);
            return @intCast(idx);
        }

        pub fn capacity(self: *const Self) u32 {
            return @intCast(self.slots.len);
        }

        pub fn isFullyReleased(self: *const Self) bool {
            return self.in_use == 0;
        }

        pub fn isAcquired(self: *const Self, item: *const T) bool {
            return self.next[self.indexOf(item)] == sentinel_none;
        }
    };
}

const Item = struct { v: u64 = 0 };

test "pool: acquire, exhaust, release LIFO" {
    var p = try Pool(Item).init(std.testing.allocator, 3);
    defer p.deinit(std.testing.allocator);
    const a = p.acquire().?;
    const b = p.acquire().?;
    const c = p.acquire().?;
    try std.testing.expectEqual(@as(?*Item, null), p.acquire());
    a.v = 1;
    b.v = 2;
    c.v = 3;
    p.release(b);
    try std.testing.expectEqual(b, p.acquire().?);
    p.release(a);
    p.release(c);
    p.release(b);
    try std.testing.expect(p.isFullyReleased());
    try std.testing.expectEqual(@as(u32, 3), p.peak);
}
