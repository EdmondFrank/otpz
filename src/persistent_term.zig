//! Read-mostly, node-local configuration bytes. Shared lookup pins a version;
//! writers never wait for readers to finish using a returned lease.
const std = @import("std");
const Allocator = std.mem.Allocator;

pub const Options = struct {
    max_entries: usize = 4096,
    /// Live key bytes plus all value bytes, including retired versions pinned
    /// by readers. Excludes map overhead and temporary replacement storage.
    max_bytes: usize = 16 * 1024 * 1024,
};

const Version = struct {
    refs: std.atomic.Value(usize) = .init(1),
    bytes: []const u8,

    fn release(self: *Version, cache: *Cache) void {
        if (self.refs.fetchSub(1, .acq_rel) != 1) return;
        const size = self.bytes.len;
        cache.alloc.free(self.bytes);
        cache.alloc.destroy(self);
        _ = cache.charged.fetchSub(size, .release);
    }
};

/// Single owner. Do not copy a lease. The borrowed slice remains valid until
/// release, including across erase or replacement. Release before node teardown.
pub const Lease = struct {
    cache: *Cache,
    version: ?*Version,

    pub fn bytes(self: *const Lease) []const u8 {
        return self.version.?.bytes;
    }
    pub fn release(self: *Lease) void {
        const v = self.version orelse return;
        self.version = null;
        v.release(self.cache);
        _ = self.cache.readers.fetchSub(1, .release);
    }
};

pub const Stats = struct { entries: usize, charged_bytes: usize, leases: usize };

pub const Cache = struct {
    alloc: Allocator,
    io: std.Io,
    options: Options,
    guard: std.Io.RwLock = .init,
    entries: std.StringHashMapUnmanaged(*Version) = .empty,
    charged: std.atomic.Value(usize) = .init(0),
    readers: std.atomic.Value(usize) = .init(0),

    pub fn init(alloc: Allocator, io: std.Io, options: Options) Cache {
        return .{ .alloc = alloc, .io = io, .options = options };
    }
    pub fn deinit(self: *Cache) void {
        std.debug.assert(self.readers.load(.acquire) == 0);
        var it = self.entries.iterator();
        while (it.next()) |entry| {
            self.alloc.free(entry.key_ptr.*);
            entry.value_ptr.*.release(self);
        }
        self.entries.deinit(self.alloc);
        self.* = undefined;
    }
    pub fn stats(self: *Cache) Stats {
        self.guard.lockSharedUncancelable(self.io);
        defer self.guard.unlockShared(self.io);
        return .{ .entries = self.entries.count(), .charged_bytes = self.charged.load(.acquire), .leases = self.readers.load(.acquire) };
    }
    pub fn get(self: *Cache, key: []const u8) ?Lease {
        self.guard.lockSharedUncancelable(self.io);
        defer self.guard.unlockShared(self.io);
        const v = self.entries.get(key) orelse return null;
        _ = v.refs.fetchAdd(1, .monotonic);
        _ = self.readers.fetchAdd(1, .monotonic);
        return .{ .cache = self, .version = v };
    }
    /// Returns false for an identical value. Allocation and capacity failures
    /// leave the published entry unchanged. Keys and values are copied.
    pub fn put(self: *Cache, key: []const u8, value: []const u8) !bool {
        if (key.len == 0) return error.InvalidKey;
        self.guard.lockUncancelable(self.io);
        defer self.guard.unlock(self.io);
        const previous = self.entries.get(key);
        if (previous) |old| {
            if (std.mem.eql(u8, old.bytes, value)) return false;
        } else if (self.entries.count() >= self.options.max_entries) return error.CacheFull;
        // With the exclusive guard, an unpinned version cannot gain readers.
        const reclaim = if (previous) |old| if (old.refs.load(.acquire) == 1) old.bytes.len else 0 else 0;
        const key_cost = if (previous == null) key.len else 0;
        const available = self.options.max_bytes - (self.charged.load(.acquire) - reclaim);
        if (key_cost > available or value.len > available - key_cost) return error.CacheFull;
        const next = try self.alloc.create(Version);
        errdefer self.alloc.destroy(next);
        next.* = .{ .bytes = try self.alloc.dupe(u8, value) };
        errdefer self.alloc.free(next.bytes);
        if (previous) |old| {
            self.entries.getPtr(key).?.* = next;
            old.release(self);
        } else {
            const owned = try self.alloc.dupe(u8, key);
            errdefer self.alloc.free(owned);
            try self.entries.put(self.alloc, owned, next);
        }
        _ = self.charged.fetchAdd(key_cost + value.len, .monotonic);
        return true;
    }
    pub fn erase(self: *Cache, key: []const u8) bool {
        self.guard.lockUncancelable(self.io);
        defer self.guard.unlock(self.io);
        const entry = self.entries.fetchRemove(key) orelse return false;
        _ = self.charged.fetchSub(entry.key.len, .monotonic);
        self.alloc.free(entry.key);
        entry.value.release(self);
        return true;
    }
};
