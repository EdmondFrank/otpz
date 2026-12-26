//! Local registration metadata and name-scoped subscriptions. All mutations
//! run on the node scheduler; no borrowed process storage escapes a lookup.
const std = @import("std");
const runtime = @import("runtime.zig");
const edf = @import("edf.zig");
const Node = runtime.Node;
const Pid = runtime.Pid;
const Ref = runtime.Ref;
const Allocator = std.mem.Allocator;

pub const Options = struct {
    max_metadata_bytes: usize = 4096,
    max_subscriptions: usize = 4096,
};
pub const Entry = struct {
    pid: Pid,
    metadata: []const u8,
    pub fn deinit(self: Entry, alloc: Allocator) void {
        alloc.free(self.metadata);
    }
};
pub const Subscription = struct { ref: Ref, initial: ?Entry };
pub const Event = struct {
    ref: Ref,
    name: []const u8,
    kind: enum { registered, updated, unregistered, exited },
    pid: Pid,
    metadata: []const u8,
};
const Watch = struct { ref: Ref, pid: Pid, name: []const u8 };

pub const Manager = struct {
    metadata: std.AutoHashMapUnmanaged(u64, []const u8) = .empty,
    watches: std.ArrayList(Watch) = .empty,

    pub fn deinit(self: *Manager, a: Allocator) void {
        var values = self.metadata.valueIterator();
        while (values.next()) |value| a.free(value.*);
        self.metadata.deinit(a);
        for (self.watches.items) |watch| a.free(watch.name);
        self.watches.deinit(a);
    }
    fn valueFor(self: *Manager, pid: Pid) []const u8 {
        return self.metadata.get(pid.id) orelse "";
    }
    fn clear(self: *Manager, node: *Node, pid: Pid) void {
        if (self.metadata.fetchRemove(pid.id)) |kv| node.alloc.free(kv.value);
    }
    fn set(self: *Manager, node: *Node, pid: Pid, value: []const u8) !void {
        if (value.len > node.options.registry.max_metadata_bytes) return error.MetadataTooLarge;
        if (value.len == 0) return self.clear(node, pid);
        const copy = try node.alloc.dupe(u8, value);
        errdefer node.alloc.free(copy);
        const entry = try self.metadata.getOrPut(node.alloc, pid.id);
        if (entry.found_existing) node.alloc.free(entry.value_ptr.*);
        entry.value_ptr.* = copy;
    }
    pub fn changed(self: *Manager, node: *Node, name: []const u8, pid: Pid, kind: @FieldType(Event, "kind")) void {
        for (self.watches.items) |w| {
            if (!std.mem.eql(u8, w.name, name)) continue;
            const event = Event{ .ref = w.ref, .name = name, .pid = pid, .kind = kind, .metadata = self.valueFor(pid) };
            const bytes = edf.encode(node.alloc, event) catch continue;
            _ = node.enqueueLocal(w.pid, .{ .kind = .send, .to = w.pid, .payload = .{ .bytes = bytes } });
        }
        if (kind == .unregistered or kind == .exited) self.clear(node, pid);
    }
    pub fn exited(self: *Manager, node: *Node, pid: Pid) void {
        var i = self.watches.items.len;
        while (i > 0) {
            i -= 1;
            if (self.watches.items[i].pid.eql(pid)) node.alloc.free(self.watches.swapRemove(i).name);
        }
    }
};

const Command = struct {
    op: enum { register, update, unregister, lookup, subscribe, unsubscribe },
    name: []const u8 = "",
    pid: Pid = .zero,
    value: []const u8 = "",
    alloc: ?Allocator = null,
    ref: Ref = 0,
    result: anyerror!?Entry = null,

    fn exec(self: *Command, node: *Node) !?Entry {
        if (self.name.len > 128) return error.NameTooLong;
        node.runOnScheduler(run, self);
        return self.result;
    }
    fn run(node: *Node, raw: *anyopaque) void {
        const cmd: *Command = @ptrCast(@alignCast(raw));
        cmd.result = cmd.apply(node);
    }
    fn snapshot(self: *Command, node: *Node) !?Entry {
        const pid = node.whereis(self.name) orelse return null;
        return .{ .pid = pid, .metadata = try self.alloc.?.dupe(u8, node.registry.valueFor(pid)) };
    }
    fn apply(self: *Command, node: *Node) !?Entry {
        const mgr = &node.registry;
        if (self.op == .lookup) return self.snapshot(node);
        if (!node.isAlive(self.pid)) return error.NoProcess;
        switch (self.op) {
            .lookup => unreachable,
            .register => {
                const p = node.lookupProc(self.pid) orelse return error.NoProcess;
                if (p.name != null or node.whereis(self.name) != null) return error.NameTaken;
                // Stage metadata before registerName emits the first event.
                try mgr.set(node, self.pid, self.value);
                errdefer mgr.clear(node, self.pid);
                try node.registerName(self.pid, self.name);
            },
            .update, .unregister => {
                const owner = node.whereis(self.name) orelse return error.NotRegistered;
                if (!owner.eql(self.pid)) return error.NotOwner;
                if (self.op == .unregister) {
                    node.unregisterName(self.name);
                } else if (!std.mem.eql(u8, mgr.valueFor(owner), self.value)) {
                    try mgr.set(node, owner, self.value);
                    mgr.changed(node, self.name, owner, .updated);
                }
            },
            .subscribe => {
                if (mgr.watches.items.len >= node.options.registry.max_subscriptions) return error.SubscriptionLimit;
                try mgr.watches.ensureUnusedCapacity(node.alloc, 1);
                const name = try node.alloc.dupe(u8, self.name);
                errdefer node.alloc.free(name);
                const initial = try self.snapshot(node);
                self.ref = node.newRef();
                mgr.watches.appendAssumeCapacity(.{ .name = name, .pid = self.pid, .ref = self.ref });
                return initial;
            },
            .unsubscribe => {
                for (mgr.watches.items, 0..) |watch, i| {
                    if (watch.ref != self.ref or !watch.pid.eql(self.pid)) continue;
                    node.alloc.free(mgr.watches.swapRemove(i).name);
                    return null;
                }
                return error.NotSubscribed;
            },
        }
        return null;
    }
};

pub fn register(n: *Node, name: []const u8, pid: Pid, metadata: []const u8) !void {
    var cmd = Command{ .op = .register, .name = name, .pid = pid, .value = metadata };
    _ = try cmd.exec(n);
}
pub fn update(n: *Node, name: []const u8, owner: Pid, metadata: []const u8) !void {
    var cmd = Command{ .op = .update, .name = name, .pid = owner, .value = metadata };
    _ = try cmd.exec(n);
}
pub fn unregister(n: *Node, name: []const u8, owner: Pid) !void {
    var cmd = Command{ .op = .unregister, .name = name, .pid = owner };
    _ = try cmd.exec(n);
}
/// Free a non-null result with Entry.deinit(alloc).
pub fn lookup(n: *Node, name: []const u8, alloc: Allocator) !?Entry {
    var cmd = Command{ .op = .lookup, .name = name, .alloc = alloc };
    return cmd.exec(n);
}
/// The initial entry and the first subsequent event share a scheduler boundary.
pub fn subscribe(n: *Node, name: []const u8, watcher: Pid, alloc: Allocator) !Subscription {
    var cmd = Command{ .op = .subscribe, .name = name, .pid = watcher, .alloc = alloc };
    const initial = try cmd.exec(n);
    return .{ .initial = initial, .ref = cmd.ref };
}
pub fn unsubscribe(n: *Node, watcher: Pid, ref: Ref) !void {
    var cmd = Command{ .op = .unsubscribe, .pid = watcher, .ref = ref };
    _ = try cmd.exec(n);
}
