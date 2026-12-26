//! Scheduler-owned process groups. Only the owning node publishes a PID.
const std = @import("std");
const runtime = @import("runtime.zig");
const edf = @import("edf.zig");
const Node = runtime.Node;
const Pid = runtime.Pid;
const Ref = runtime.Ref;
const Allocator = std.mem.Allocator;

pub const Event = struct {
    ref: Ref,
    group: []const u8,
    kind: enum { join, leave },
    pid: Pid,
    count: u32,
};
pub const Subscription = struct { ref: Ref, initial: []Pid };
const Watch = struct { pid: Pid, ref: Ref };
const Group = struct {
    counts: std.AutoHashMapUnmanaged(Pid, u32) = .empty,
    watches: std.ArrayList(Watch) = .empty,

    fn snapshot(self: *Group, alloc: Allocator, local: ?u32) ![]Pid {
        var out: std.ArrayList(Pid) = .empty;
        errdefer out.deinit(alloc);
        var it = self.counts.iterator();
        while (it.next()) |entry| {
            const pid = entry.key_ptr.*;
            if (local) |id| if (pid.node != id) continue;
            try out.appendNTimes(alloc, pid, entry.value_ptr.*);
        }
        return out.toOwnedSlice(alloc);
    }

    fn update(self: *Group, node: *Node, name: []const u8, pid: Pid, count: u32) !void {
        const old = self.counts.get(pid) orelse 0;
        if (old == count) return;
        if (count == 0) {
            _ = self.counts.remove(pid);
        } else try self.counts.put(node.alloc, pid, count);
        const joining = count > old;
        const delta = if (joining) count - old else old - count;
        for (self.watches.items) |watch| {
            const event = Event{ .ref = watch.ref, .group = name, .kind = if (joining) .join else .leave, .pid = pid, .count = delta };
            const bytes = edf.encode(node.alloc, event) catch continue;
            _ = node.enqueueLocal(watch.pid, .{ .kind = .send, .to = watch.pid, .payload = .{ .bytes = bytes } });
        }
        if (pid.node == node.id) {
            node.pg.local_count = node.pg.local_count - old + count;
            node.dist.announceGroup(null, name, pid.id, count);
        }
    }
};

pub const Manager = struct {
    local_count: usize = 0,
    groups: std.StringHashMapUnmanaged(Group) = .empty,

    fn get(self: *Manager, a: Allocator, name: []const u8) !*Group {
        if (self.groups.getPtr(name)) |g| return g;
        const key = try a.dupe(u8, name);
        errdefer a.free(key);
        try self.groups.put(a, key, .{});
        return self.groups.getPtr(key).?;
    }
    fn prune(self: *Manager, a: Allocator, name: []const u8, g: *Group) void {
        if (g.counts.count() != 0 or g.watches.items.len != 0) return;
        g.counts.deinit(a);
        g.watches.deinit(a);
        a.free(self.groups.fetchRemove(name).?.key);
    }
    pub fn deinit(self: *Manager, a: Allocator) void {
        var it = self.groups.iterator();
        while (it.next()) |entry| {
            entry.value_ptr.counts.deinit(a);
            entry.value_ptr.watches.deinit(a);
            a.free(entry.key_ptr.*);
        }
        self.groups.deinit(a);
    }
    pub fn exited(self: *Manager, node: *Node, pid: Pid) void {
        var it = self.groups.iterator();
        while (it.next()) |entry| {
            const g = entry.value_ptr;
            var i = g.watches.items.len;
            while (i > 0) {
                i -= 1;
                if (g.watches.items[i].pid.eql(pid)) _ = g.watches.swapRemove(i);
            }
            g.update(node, entry.key_ptr.*, pid, 0) catch unreachable;
            self.prune(node.alloc, entry.key_ptr.*, g);
        }
    }
    pub fn peerChange(self: *Manager, node: *Node, id: u32, up: bool) void {
        var it = self.groups.iterator();
        while (it.next()) |entry| {
            const g = entry.value_ptr;
            const name = entry.key_ptr.*;
            var members_it = g.counts.iterator();
            while (members_it.next()) |member| {
                const pid = member.key_ptr.*;
                if (up and pid.node == node.id) node.dist.announceGroup(id, name, pid.id, member.value_ptr.*);
                if (!up and pid.node == id) g.update(node, name, pid, 0) catch unreachable;
            }
            if (!up) self.prune(node.alloc, name, g);
        }
    }
    pub fn receive(self: *Manager, node: *Node, id: u32, body: []const u8, total: *usize) !void {
        if (body.len < 13 or body.len > 140 or id == node.id) return error.BadGroup;
        const pid = Pid{ .node = id, .id = std.mem.readInt(u64, body[0..8], .little) };
        if (pid.id == 0) return error.BadGroup;
        const count = std.mem.readInt(u32, body[8..12], .little);
        const name = body[12..];
        if (count == 0 and !self.groups.contains(name)) return;
        const g = try self.get(node.alloc, name);
        defer self.prune(node.alloc, name, g);
        const next = total.* - (g.counts.get(pid) orelse 0) + count;
        if (next > node.options.distribution.max_group_memberships) return error.GroupLimit;
        try g.update(node, name, pid, count);
        total.* = next;
    }
};

const Command = struct {
    op: enum { join, leave, members, local, subscribe, unsubscribe },
    group: []const u8,
    pid: Pid = .zero,
    alloc: ?Allocator = null,
    ref: Ref = 0,
    result: anyerror![]Pid = &.{},
    fn run(node: *Node, raw: *anyopaque) void {
        const cmd: *Command = @ptrCast(@alignCast(raw));
        cmd.result = cmd.apply(node);
    }
    fn exec(self: *Command, node: *Node) ![]Pid {
        if (self.group.len == 0 or self.group.len > 128) return error.InvalidGroup;
        node.runOnScheduler(run, self);
        return self.result;
    }
    fn apply(self: *Command, node: *Node) ![]Pid {
        const mgr = &node.pg;
        if (self.op != .members and self.op != .local and !node.isAlive(self.pid)) return error.NoProcess;
        const g = mgr.groups.getPtr(self.group) orelse switch (self.op) {
            .join, .subscribe => try mgr.get(node.alloc, self.group),
            .members, .local => return &.{},
            else => return error.NotMember,
        };
        defer mgr.prune(node.alloc, self.group, g);
        switch (self.op) {
            .members, .local => return g.snapshot(self.alloc.?, if (self.op == .local) node.id else null),
            .subscribe => {
                try g.watches.ensureUnusedCapacity(node.alloc, 1);
                const initial = try g.snapshot(self.alloc.?, null);
                self.ref = node.newRef();
                g.watches.appendAssumeCapacity(.{ .pid = self.pid, .ref = self.ref });
                return initial;
            },
            .unsubscribe => {
                for (g.watches.items, 0..) |w, i| if (w.ref == self.ref and w.pid.eql(self.pid)) {
                    _ = g.watches.swapRemove(i);
                    return &.{};
                };
                return error.NotMember;
            },
            .join, .leave => {
                const old = g.counts.get(self.pid) orelse 0;
                if (self.op == .leave and old == 0) return error.NotMember;
                if (self.op == .join and (old == std.math.maxInt(u32) or mgr.local_count >= node.options.distribution.max_group_memberships)) return error.GroupLimit;
                try g.update(node, self.group, self.pid, if (self.op == .join) old + 1 else old - 1);
            },
        }
        return &.{};
    }
};

pub fn join(node: *Node, name: []const u8, pid: Pid) !void {
    var cmd = Command{ .op = .join, .group = name, .pid = pid };
    _ = try cmd.exec(node);
}
pub fn leave(node: *Node, name: []const u8, pid: Pid) !void {
    var cmd = Command{ .op = .leave, .group = name, .pid = pid };
    _ = try cmd.exec(node);
}
pub fn members(node: *Node, name: []const u8, alloc: Allocator) ![]Pid {
    var cmd = Command{ .op = .members, .group = name, .alloc = alloc };
    return cmd.exec(node);
}
pub fn localMembers(node: *Node, name: []const u8, alloc: Allocator) ![]Pid {
    var cmd = Command{ .op = .local, .group = name, .alloc = alloc };
    return cmd.exec(node);
}
pub fn subscribe(node: *Node, name: []const u8, pid: Pid, alloc: Allocator) !Subscription {
    var cmd = Command{ .op = .subscribe, .group = name, .pid = pid, .alloc = alloc };
    const initial = try cmd.exec(node);
    return .{ .ref = cmd.ref, .initial = initial };
}
pub fn unsubscribe(node: *Node, name: []const u8, pid: Pid, ref: Ref) !void {
    var cmd = Command{ .op = .unsubscribe, .group = name, .pid = pid, .ref = ref };
    _ = try cmd.exec(node);
}
