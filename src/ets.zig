//! Node-local typed sets. Handles are copyable, non-owning and valid only
//! during the node lifetime. Never return pointers into a table to a caller.
const std = @import("std");
const runtime = @import("runtime.zig");
const Node = runtime.Node;
const Pid = runtime.Pid;
const Allocator = std.mem.Allocator;

pub const Access = enum { private, protected, public };
pub const Options = struct { access: Access = .protected, max_entries: usize = 65536 };
const Entry = struct {
    owner: Pid,
    data: *anyopaque,
    tag: *const u8,
    destroy: *const fn (*anyopaque, Allocator) void,
};

/// A shared registry guard pins a table for an entire operation. Transfer,
/// deletion and owner exit take the exclusive guard, never a table lock.
pub const Registry = struct {
    guard: std.Io.RwLock = .init,
    entries: std.AutoHashMapUnmanaged(u64, Entry) = .empty,
    // Scheduler-owned fast path: avoid locking on nodes without tables.
    pub fn exited(self: *Registry, node: *Node, owner: Pid) void {
        if (self.entries.count() == 0) return;
        self.guard.lockUncancelable(node.io);
        defer self.guard.unlock(node.io);
        var it = self.entries.iterator();
        while (it.next()) |e| {
            if (!e.value_ptr.owner.eql(owner)) continue;
            const entry = self.entries.fetchRemove(e.key_ptr.*).?.value;
            entry.destroy(entry.data, node.alloc);
        }
    }
    pub fn deinit(self: *Registry, alloc: Allocator) void {
        var it = self.entries.valueIterator();
        while (it.next()) |entry| entry.destroy(entry.data, alloc);
        self.entries.deinit(alloc);
    }
};

fn byValue(comptime T: type) bool {
    return switch (@typeInfo(T)) {
        .int, .float, .bool, .@"enum", .void => true,
        .optional => |opt| byValue(opt.child),
        .array => |arr| byValue(arr.child),
        .@"struct", .@"union" => |info| blk: {
            inline for (info.field_types) |F| if (!byValue(F)) break :blk false;
            break :blk true;
        },
        else => false,
    };
}

pub fn Table(comptime K: type, comptime V: type) type {
    const strings = K == []const u8;
    if (!strings and !byValue(K)) @compileError("ETS keys must be value types or []const u8");
    if (!byValue(V)) @compileError("ETS values must be pointer-free value types");
    return struct {
        const Self = @This();
        var type_tag: u8 = 0;
        const Map = if (strings) std.StringHashMapUnmanaged(V) else std.AutoHashMapUnmanaged(K, V);
        const Storage = struct {
            lock: std.Io.RwLock = .init,
            map: Map = .empty,
            options: Options,
            fn destroy(raw: *anyopaque, a: Allocator) void {
                const s: *Storage = @ptrCast(@alignCast(raw));
                if (strings) {
                    var keys = s.map.keyIterator();
                    while (keys.next()) |key| a.free(key.*);
                }
                s.map.deinit(a);
                a.destroy(s);
            }
        };
        node: *Node,
        id: u64,

        /// The current process owns the new set. External callers cannot
        /// supply a PID as authority, even for a public set.
        pub fn create(node: *Node, options: Options) !Self {
            const proc = runtime.currentProc() orelse return error.NotInProcess;
            if (proc.node != node) return error.WrongNode;
            const registry = &node.tables;
            const s = try node.alloc.create(Storage);
            errdefer node.alloc.destroy(s);
            s.* = .{ .options = options };
            const id = node.newRef();
            registry.guard.lockUncancelable(node.io);
            defer registry.guard.unlock(node.io);
            try registry.entries.put(node.alloc, id, .{ .owner = proc.pid, .data = s, .tag = &type_tag, .destroy = Storage.destroy });
            return .{ .node = node, .id = id };
        }
        fn entry(self: Self) !*Entry {
            const e = self.node.tables.entries.getPtr(self.id) orelse return error.TableGone;
            if (e.tag != &type_tag) return error.WrongTableType;
            return e;
        }
        fn isOwner(self: Self, e: *Entry) bool {
            const p = runtime.currentProc() orelse return false;
            return p.node == self.node and p.pid.eql(e.owner);
        }
        fn acquire(self: Self, comptime write: bool) !*Storage {
            const n = self.node;
            if (runtime.currentProc()) |p| if (p.node != n) return error.WrongNode;
            n.tables.guard.lockSharedUncancelable(n.io);
            errdefer n.tables.guard.unlockShared(n.io);
            const e = try self.entry();
            const s: *Storage = @ptrCast(@alignCast(e.data));
            if (!self.isOwner(e) and (s.options.access == .private or (write and s.options.access != .public))) return error.AccessDenied;
            if (write) s.lock.lockUncancelable(n.io) else s.lock.lockSharedUncancelable(n.io);
            return s;
        }
        fn release(self: Self, s: *Storage, comptime write: bool) void {
            if (write) s.lock.unlock(self.node.io) else s.lock.unlockShared(self.node.io);
            self.node.tables.guard.unlockShared(self.node.io);
        }
        pub fn get(self: Self, key: K) !?V {
            const s = try self.acquire(false);
            defer self.release(s, false);
            return s.map.get(key);
        }
        pub fn count(self: Self) !usize {
            const s = try self.acquire(false);
            defer self.release(s, false);
            return s.map.count();
        }
        fn insert(self: Self, key: K, value: V, replace: bool) !bool {
            const s = try self.acquire(true);
            defer self.release(s, true);
            if (s.map.getPtr(key)) |old| {
                if (replace) old.* = value;
                return false;
            }
            if (s.map.count() >= s.options.max_entries) return error.TableFull;
            const stored = if (strings) try self.node.alloc.dupe(u8, key) else key;
            errdefer if (strings) self.node.alloc.free(stored);
            try s.map.put(self.node.alloc, stored, value);
            return true;
        }
        pub fn put(self: Self, key: K, value: V) !void {
            _ = try self.insert(key, value, true);
        }
        pub fn insertNew(self: Self, key: K, value: V) !bool {
            return self.insert(key, value, false);
        }
        pub fn take(self: Self, key: K) !?V {
            const s = try self.acquire(true);
            defer self.release(s, true);
            const kv = s.map.fetchRemove(key) orelse return null;
            if (strings) self.node.alloc.free(kv.key);
            return kv.value;
        }
        pub fn compareExchange(self: Self, key: K, expected: V, replacement: V) !bool {
            const s = try self.acquire(true);
            defer self.release(s, true);
            const ptr = s.map.getPtr(key) orelse return false;
            if (!std.meta.eql(ptr.*, expected)) return false;
            ptr.* = replacement;
            return true;
        }
        pub fn add(self: Self, key: K, delta: V) !V {
            if (@typeInfo(V) != .int) @compileError("ETS add requires an integer value");
            const s = try self.acquire(true);
            defer self.release(s, true);
            const ptr = s.map.getPtr(key) orelse return error.NotFound;
            const result = @addWithOverflow(ptr.*, delta);
            if (result[1] != 0) return error.Overflow;
            ptr.* = result[0];
            return ptr.*;
        }
        pub fn giveAway(self: Self, to: Pid) !void {
            const n = self.node;
            const proc = runtime.currentProc() orelse return error.AccessDenied;
            if (proc.node != n) return error.WrongNode;
            if (proc.pid.eql(to)) return error.SameOwner;
            if (!n.isAlive(to)) return error.NoProcess;
            n.tables.guard.lockUncancelable(n.io);
            defer n.tables.guard.unlock(n.io);
            const e = try self.entry();
            if (!self.isOwner(e)) return error.AccessDenied;
            e.owner = to;
        }
        pub fn drop(self: Self) !void {
            const n = self.node;
            n.tables.guard.lockUncancelable(n.io);
            defer n.tables.guard.unlock(n.io);
            const e = try self.entry();
            if (!self.isOwner(e)) return error.AccessDenied;
            const old = n.tables.entries.fetchRemove(self.id).?.value;
            old.destroy(old.data, n.alloc);
        }
    };
}
