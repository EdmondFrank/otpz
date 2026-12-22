//! Event pub/sub for local and distributed processes. Mirrors Ergo's
//! `RegisterEvent` / `SendEvent` / `MonitorEvent` API and its
//! subscription-sharing optimization: a consumer node sends one `event_sub`
//! frame per event regardless of subscriber count, and the owner node sends
//! one `event_send` frame per subscribed consumer node. Local fan-out shares
//! a ref-counted payload buffer so each subscriber does not own an encoded copy.
const std = @import("std");
const types = @import("types.zig");
const edf = @import("edf.zig");
const runtime = @import("runtime.zig");
const Allocator = std.mem.Allocator;
const Node = runtime.Node;
const Pid = types.Pid;
const Ref = types.Ref;
pub const Event = types.Event;
pub const EventEnvelope = types.EventEnvelope;

pub const Error = error{
    EventUnknown,
    EventTaken,
    EventOwner,
    EventUnreachable,
    NoProcess,
    OutOfMemory,
};

/// A per-process subscription node. Intrusive in both its event's subscriber
/// list (prev/next) and the owning process's subscription list (proc_next).
pub const Sub = struct {
    pid: Pid,
    list: *SubList,
    prev: ?*Sub = null,
    next: ?*Sub = null,
    proc_next: ?*Sub = null,
};

pub const SubList = struct {
    head: ?*Sub = null,
    tail: ?*Sub = null,
    /// True for remote-event lists stored in `Manager.subscribed`.
    remote: bool = false,
    event_node: u32 = 0,
    name: []const u8 = "",
};

const Owned = struct {
    owner: Pid,
    token: Ref,
    subs: SubList = .{},
    remote_nodes: std.ArrayList(u32) = .empty,
    published: u64 = 0,
    local_sent: u64 = 0,
    remote_sent: u64 = 0,
};

const EventKey = struct { node: u32, name: []const u8 };
const KeyContext = struct {
    pub fn hash(_: KeyContext, k: EventKey) u64 {
        var h = std.hash.Wyhash.init(0);
        h.update(std.mem.asBytes(&k.node));
        h.update(k.name);
        return h.final();
    }
    pub fn eql(_: KeyContext, a: EventKey, b: EventKey) bool {
        return a.node == b.node and std.mem.eql(u8, a.name, b.name);
    }
};

fn linkSub(list: *SubList, sub: *Sub) void {
    sub.prev = list.tail;
    sub.next = null;
    if (list.tail) |t| t.next = sub else list.head = sub;
    list.tail = sub;
}

fn unlinkSub(sub: *Sub) void {
    const list = sub.list;
    if (sub.prev) |p| p.next = sub.next else list.head = sub.next;
    if (sub.next) |n| n.prev = sub.prev else list.tail = sub.prev;
    sub.prev = null;
    sub.next = null;
}

fn attachProcSub(proc: *runtime.Proc, sub: *Sub) void {
    sub.proc_next = proc.event_subs;
    proc.event_subs = sub;
}

fn detachFromProc(node: *Node, sub: *Sub) void {
    const proc = node.lookupProc(sub.pid) orelse return;
    var link: *?*Sub = &proc.event_subs;
    while (link.*) |cur| {
        if (cur == sub) {
            link.* = cur.proc_next;
            return;
        }
        link = &cur.proc_next;
    }
}

fn procHasSub(proc: *runtime.Proc, list: *SubList) bool {
    var cur = proc.event_subs;
    while (cur) |sub| : (cur = sub.proc_next) {
        if (sub.list == list) return true;
    }
    return false;
}

pub const Manager = struct {
    /// Events owned by this node, keyed by event name (owned copy).
    owned: std.StringHashMapUnmanaged(*Owned) = .empty,
    /// Remote events this node has local subscribers for, keyed by
    /// {owner node, name}; one entry per event regardless of subscriber count.
    subscribed: std.HashMapUnmanaged(EventKey, *SubList, KeyContext, 80) = .empty,
    /// Number of remote `event_sub` frames acknowledged by owner nodes.
    acked: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),

    pub fn deinit(self: *Manager, node: *Node) void {
        const alloc = node.alloc;
        var oit = self.owned.iterator();
        while (oit.next()) |e| {
            const owned = e.value_ptr.*;
            var cur = owned.subs.head;
            while (cur) |sub| {
                cur = sub.next;
                alloc.destroy(sub);
            }
            owned.remote_nodes.deinit(alloc);
            alloc.destroy(owned);
            alloc.free(@constCast(e.key_ptr.*));
        }
        self.owned.deinit(alloc);
        var sit = self.subscribed.iterator();
        while (sit.next()) |e| {
            const list = e.value_ptr.*;
            var cur = list.head;
            while (cur) |sub| {
                cur = sub.next;
                alloc.destroy(sub);
            }
            alloc.free(@constCast(e.key_ptr.name));
            alloc.destroy(list);
        }
        self.subscribed.deinit(alloc);
    }

    pub fn register(self: *Manager, node: *Node, name: []const u8, owner: Pid) Error!Ref {
        if (self.owned.contains(name)) return error.EventTaken;
        const key = try node.alloc.dupe(u8, name);
        errdefer node.alloc.free(key);
        const owned = try node.alloc.create(Owned);
        errdefer node.alloc.destroy(owned);
        owned.* = .{ .owner = owner, .token = node.newRef() };
        owned.subs.name = key;
        owned.subs.event_node = node.id;
        try self.owned.put(node.alloc, key, owned);
        return owned.token;
    }

    pub fn unregister(self: *Manager, node: *Node, name: []const u8) void {
        const kv = self.owned.fetchRemove(name) orelse return;
        const owned = kv.value;
        var cur = owned.subs.head;
        while (cur) |sub| {
            cur = sub.next;
            detachFromProc(node, sub);
            node.alloc.destroy(sub);
        }
        owned.remote_nodes.deinit(node.alloc);
        node.alloc.destroy(owned);
        node.alloc.free(@constCast(kv.key));
    }

    fn getOrCreateList(self: *Manager, node: *Node, event: Event) Error!*SubList {
        if (self.subscribed.get(.{ .node = event.node, .name = event.name })) |list| return list;
        const name_copy = try node.alloc.dupe(u8, event.name);
        errdefer node.alloc.free(name_copy);
        const list = try node.alloc.create(SubList);
        errdefer node.alloc.destroy(list);
        list.* = .{ .remote = true, .event_node = event.node, .name = name_copy };
        try self.subscribed.put(node.alloc, .{ .node = event.node, .name = name_copy }, list);
        return list;
    }

    fn removeSubscribed(self: *Manager, node: *Node, key: EventKey) void {
        if (self.subscribed.fetchRemove(.{ .node = key.node, .name = key.name })) |kv| {
            node.alloc.free(@constCast(kv.key.name));
            node.alloc.destroy(kv.value);
        }
    }

    pub fn monitor(self: *Manager, node: *Node, pid: Pid, event: Event) Error!void {
        if (pid.node != node.id) return error.NoProcess;
        const proc = node.lookupProc(pid) orelse return error.NoProcess;
        if (event.node == node.id) {
            const owned = self.owned.get(event.name) orelse return error.EventUnknown;
            if (procHasSub(proc, &owned.subs)) return;
            const sub = try node.alloc.create(Sub);
            sub.* = .{ .pid = pid, .list = &owned.subs };
            linkSub(&owned.subs, sub);
            attachProcSub(proc, sub);
            return;
        }
        if (!node.dist.connected(event.node)) return error.EventUnreachable;
        const list = try self.getOrCreateList(node, event);
        if (procHasSub(proc, list)) return;
        const was_empty = list.head == null;
        const sub = try node.alloc.create(Sub);
        sub.* = .{ .pid = pid, .list = list };
        linkSub(list, sub);
        attachProcSub(proc, sub);
        if (was_empty and !node.dist.sendEventSub(event.node, event.name)) {
            unlinkSub(sub);
            detachFromProc(node, sub);
            node.alloc.destroy(sub);
            self.removeSubscribed(node, .{ .node = event.node, .name = event.name });
            return error.EventUnreachable;
        }
    }

    fn maybeDropRemoteList(self: *Manager, node: *Node, list: *SubList) void {
        if (!list.remote or list.head != null) return;
        _ = node.dist.sendEventUnsub(list.event_node, list.name);
        self.removeSubscribed(node, .{ .node = list.event_node, .name = list.name });
    }

    fn removePidFromList(self: *Manager, node: *Node, pid: Pid, list: *SubList) void {
        var cur = list.head;
        while (cur) |sub| {
            const next = sub.next;
            if (sub.pid.eql(pid)) {
                unlinkSub(sub);
                detachFromProc(node, sub);
                node.alloc.destroy(sub);
            }
            cur = next;
        }
        self.maybeDropRemoteList(node, list);
    }

    pub fn demonitor(self: *Manager, node: *Node, pid: Pid, event: Event) void {
        if (event.node == node.id) {
            const owned = self.owned.get(event.name) orelse return;
            self.removePidFromList(node, pid, &owned.subs);
            return;
        }
        const list = self.subscribed.get(.{ .node = event.node, .name = event.name }) orelse return;
        self.removePidFromList(node, pid, list);
    }

    /// Remove every subscription held by an exiting process.
    pub fn onProcExit(self: *Manager, node: *Node, proc: *runtime.Proc) void {
        while (proc.event_subs) |sub| {
            proc.event_subs = sub.proc_next;
            const list = sub.list;
            unlinkSub(sub);
            node.alloc.destroy(sub);
            self.maybeDropRemoteList(node, list);
        }
    }

    /// A consumer node subscribed to an event owned by this node.
    pub fn remoteSub(self: *Manager, node: *Node, consumer_node: u32, name: []const u8) void {
        const owned = self.owned.get(name) orelse return;
        for (owned.remote_nodes.items) |n| {
            if (n == consumer_node) return;
        }
        owned.remote_nodes.append(node.alloc, consumer_node) catch {};
    }

    pub fn remoteSubAck(self: *Manager, node: *Node, name: []const u8) void {
        _ = node;
        _ = name;
        _ = self.acked.fetchAdd(1, .monotonic);
    }

    pub fn remoteUnsub(self: *Manager, node: *Node, consumer_node: u32, name: []const u8) void {
        _ = node;
        const owned = self.owned.get(name) orelse return;
        var i: usize = 0;
        while (i < owned.remote_nodes.items.len) {
            if (owned.remote_nodes.items[i] == consumer_node) {
                _ = owned.remote_nodes.swapRemove(i);
            } else i += 1;
        }
    }

    /// Deliver an encoded event to local subscribers. Takes ownership of
    /// `payload` and of the heap-allocated `name` slice.
    pub fn remoteDeliver(
        self: *Manager,
        node: *Node,
        event_node: u32,
        name: []u8,
        from: Pid,
        payload: []u8,
    ) void {
        defer node.alloc.free(name);
        const list = self.subscribed.get(.{ .node = event_node, .name = name }) orelse {
            node.alloc.free(payload);
            return;
        };
        const shared = runtime.SharedPayload.createOwned(node.alloc, payload) catch {
            node.alloc.free(payload);
            return;
        };
        var cur = list.head;
        while (cur) |sub| : (cur = sub.next) {
            _ = node.enqueueEventShared(sub.pid, from, shared);
        }
        shared.release();
    }

    /// Route an already-encoded event envelope from its owner process.
    /// Takes ownership of `bytes` (freed on error as well).
    pub fn sendEncoded(
        self: *Manager,
        node: *Node,
        name: []const u8,
        token: Ref,
        from: Pid,
        bytes: []u8,
    ) Error!void {
        const owned = self.owned.get(name) orelse {
            node.alloc.free(bytes);
            return error.EventUnknown;
        };
        if (owned.token != token) {
            node.alloc.free(bytes);
            return error.EventOwner;
        }
        const shared = runtime.SharedPayload.createOwned(node.alloc, bytes) catch {
            node.alloc.free(bytes);
            return error.OutOfMemory;
        };
        owned.published += 1;
        var cur = owned.subs.head;
        while (cur) |sub| : (cur = sub.next) {
            if (node.enqueueEventShared(sub.pid, from, shared)) owned.local_sent += 1;
        }
        for (owned.remote_nodes.items) |remote| {
            if (node.dist.sendEventDelivery(remote, name, from, shared.bytes)) {
                owned.remote_sent += 1;
                _ = node.metrics.remote_sent.fetchAdd(1, .monotonic);
            }
        }
        shared.release();
    }
};

// ---------------------------------------------------------------------------
// Introspection snapshot
// ---------------------------------------------------------------------------

pub const Info = struct {
    name: []const u8,
    owner: Pid,
    subscribers: u32,
    remote_nodes: []const u32,
    published: u64,
    local_sent: u64,
    remote_sent: u64,
};

pub const SubscribedInfo = struct {
    node: u32,
    name: []const u8,
    subscribers: u32,
};

pub const Snapshot = struct {
    owned: []Info,
    subscribed: []SubscribedInfo,
};

fn countSubs(list: *const SubList) u32 {
    var n: u32 = 0;
    var cur = list.head;
    while (cur) |sub| : (cur = sub.next) n += 1;
    return n;
}

fn lessInfo(_: void, a: Info, b: Info) bool {
    return std.mem.order(u8, a.name, b.name) == .lt;
}

/// Snapshot of events owned by `node` and remote events it subscribes to.
/// Must run on the scheduler thread; strings are copied into `alloc`.
pub fn snapshot(node: *Node, alloc: Allocator) !Snapshot {
    var out_owned: std.ArrayList(Info) = .empty;
    errdefer out_owned.deinit(alloc);
    var oit = node.events.owned.iterator();
    while (oit.next()) |e| {
        const owned = e.value_ptr.*;
        const remotes = try alloc.alloc(u32, owned.remote_nodes.items.len);
        @memcpy(remotes, owned.remote_nodes.items);
        try out_owned.append(alloc, .{
            .name = try alloc.dupe(u8, e.key_ptr.*),
            .owner = owned.owner,
            .subscribers = countSubs(&owned.subs),
            .remote_nodes = remotes,
            .published = owned.published,
            .local_sent = owned.local_sent,
            .remote_sent = owned.remote_sent,
        });
    }
    std.mem.sort(Info, out_owned.items, {}, lessInfo);

    var out_sub: std.ArrayList(SubscribedInfo) = .empty;
    errdefer out_sub.deinit(alloc);
    var sit = node.events.subscribed.iterator();
    while (sit.next()) |e| {
        const list = e.value_ptr.*;
        try out_sub.append(alloc, .{
            .node = e.key_ptr.node,
            .name = try alloc.dupe(u8, e.key_ptr.name),
            .subscribers = countSubs(list),
        });
    }
    return .{ .owned = try out_owned.toOwnedSlice(alloc), .subscribed = try out_sub.toOwnedSlice(alloc) };
}

/// Remote and local events that `pid` is subscribed to (names copied into
/// `alloc`). Must run on the scheduler thread.
pub fn processSubscriptions(node: *Node, pid: Pid, alloc: Allocator) ![][]const u8 {
    var out: std.ArrayList([]const u8) = .empty;
    errdefer out.deinit(alloc);
    var oit = node.events.owned.iterator();
    while (oit.next()) |e| {
        var cur = e.value_ptr.*.subs.head;
        while (cur) |sub| : (cur = sub.next) {
            if (sub.pid.eql(pid)) {
                try out.append(alloc, try alloc.dupe(u8, e.key_ptr.*));
                break;
            }
        }
    }
    var sit = node.events.subscribed.iterator();
    while (sit.next()) |e| {
        var cur = e.value_ptr.*.head;
        while (cur) |sub| : (cur = sub.next) {
            if (sub.pid.eql(pid)) {
                try out.append(alloc, try alloc.dupe(u8, e.key_ptr.name));
                break;
            }
        }
    }
    return out.toOwnedSlice(alloc);
}
// ---------------------------------------------------------------------------
// Public helpers
// ---------------------------------------------------------------------------

/// Register an event owned by the calling process (or the node when called
/// off a process fiber). Returns the owner token required by `sendEvent`.
pub fn registerEvent(node: *Node, name: []const u8) !Ref {
    return node.registerEvent(name);
}

pub fn unregisterEvent(node: *Node, name: []const u8) void {
    node.unregisterEvent(name);
}

/// Subscribe `pid` to `event`. Local events are registered in-process;
/// remote events send one `event_sub` frame per (event, consumer node).
pub fn monitorEvent(node: *Node, pid: Pid, event: Event) !void {
    return node.monitorEvent(pid, event);
}

pub fn demonitorEvent(node: *Node, pid: Pid, event: Event) void {
    node.demonitorEvent(pid, event);
}

/// Publish `value` to all subscribers of the event owned by `node`. The value
/// is encoded once as `EventEnvelope(@TypeOf(value))` and shared by all local
/// subscribers; remote consumer nodes get one frame each.
pub fn sendEvent(node: *Node, name: []const u8, token: Ref, value: anytype) !void {
    const envelope = types.EventEnvelope(@TypeOf(value)){
        .event = .{ .node = node.id, .name = name },
        .timestamp = eventTimestamp(node),
        .message = value,
    };
    const bytes = try edf.encode(node.alloc, envelope);
    errdefer node.alloc.free(bytes);
    try node.eventSendEncodedOwned(name, token, runtime.currentPid(node), bytes);
}

fn eventTimestamp(node: *Node) i64 {
    const ns = std.Io.Timestamp.now(node.io, .awake).nanoseconds;
    return @intCast(ns);
}
