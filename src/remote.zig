//! Scheduler-owned remote process relations. A terminal signal consumes its
//! relation before delivery, so a subsequent disconnect cannot deliver twice.
const std = @import("std");
const runtime = @import("runtime.zig");
const types = @import("types.zig");
const Node = runtime.Node;
const Pid = types.Pid;
const Ref = types.Ref;
const Reason = types.ExitReason;
const Proc = runtime.Proc;

pub const Signal = struct {
    kind: enum { monitor, demonitor, down, link, unlink, exit },
    from: Pid,
    to: Pid,
    ref: Ref,
    reason: Reason.Kind = .normal,
    message: []const u8 = "",
};

pub const SpawnMode = enum { plain, link, monitor };
pub const SpawnResult = struct { pid: Pid, ref: Ref };
pub const Operation = union(enum) {
    spawn: struct { name: []const u8, args: []const u8, mode: SpawnMode, owner: Pid },
    stop: struct { pid: Pid, brutal: bool },
};
pub const Result = struct {
    status: enum { ok, denied, missing, failed },
    pid: Pid = .{},
};
/// Called on the scheduler. Decode/copy arguments before returning; they are
/// borrowed from the request. The factory must return a newly spawned child.
pub const Factory = struct {
    name: []const u8,
    start: *const fn (*Node, []const u8) anyerror!Pid,
};
pub const Policy = struct {
    /// Explicit exception for isolated, trusted networks (e.g. loopback tests).
    allow_unencrypted_control: bool = false,
    factories: []const Factory = &.{},
    allow_spawn: ?*const fn (peer: []const u8, factory: []const u8) bool = null,
    allow_stop: ?*const fn (peer: []const u8, target: Pid, brutal: bool) bool = null,
};

fn send(n: *Node, sig: Signal) void {
    // Losing a relation frame would leave an orphaned watch. Tear down the
    // affected session instead; the disconnect path finishes all its watches.
    if (!n.dist.signal(sig)) n.dist.abortPeer(sig.to.node);
}

fn down(n: *Node, watcher: Pid, target: Pid, ref: Ref, reason: Reason) void {
    const owned = reason.dupe(n.alloc) catch Reason.crash("out_of_memory");
    _ = n.enqueueLocal(watcher, .{ .kind = .down, .from = target, .to = watcher, .ref = ref, .reason = owned });
}

fn remove(list: anytype, pid: Pid, ref: Ref) bool {
    for (list.items, 0..) |item, i| {
        if (item.ref == ref and item.pid.eql(pid)) {
            _ = list.swapRemove(i);
            return true;
        }
    }
    return false;
}

pub fn monitor(n: *Node, watcher: Pid, target: Pid, ref: Ref) void {
    const p = n.lookupProc(watcher) orelse return;
    if (target.id == 0) return down(n, watcher, target, ref, Reason.crash("noproc"));
    if (!n.dist.connected(target.node)) return down(n, watcher, target, ref, Reason.crash("noconnection"));
    p.monitored.append(n.alloc, .{ .pid = target, .ref = ref }) catch return down(n, watcher, target, ref, Reason.crash("out_of_memory"));
    send(n, .{ .kind = .monitor, .from = watcher, .to = target, .ref = ref });
}

pub fn cancel(n: *Node, watcher: Pid, m: runtime.Monitored) void {
    send(n, .{ .kind = .demonitor, .from = watcher, .to = m.pid, .ref = m.ref });
}

fn addLink(n: *Node, p: *Proc, other: Pid) !void {
    for (p.links.items) |item| if (item.eql(other)) return;
    try p.links.append(n.alloc, other);
}
fn dropLink(p: *Proc, other: Pid) bool {
    for (p.links.items, 0..) |item, i| {
        if (item.eql(other)) {
            _ = p.links.swapRemove(i);
            return true;
        }
    }
    return false;
}

pub fn link(n: *Node, local: Pid, other: Pid, enable: bool) void {
    const p = n.lookupProc(local) orelse return;
    if (enable) {
        if (other.id == 0) return n.exitSignal(other, local, Reason.crash("noproc"));
        if (!n.dist.connected(other.node)) return n.exitSignal(other, local, Reason.crash("noconnection"));
        for (p.links.items) |item| if (item.eql(other)) return;
        addLink(n, p, other) catch return n.exitSignal(other, local, Reason.crash("out_of_memory"));
    } else if (!dropLink(p, other)) return;
    send(n, .{ .kind = if (enable) .link else .unlink, .from = local, .to = other, .ref = 0 });
}

pub fn terminal(n: *Node, from: Pid, to: Pid, ref: Ref, reason: Reason) void {
    send(n, .{ .kind = if (ref == 0) .exit else .down, .from = from, .to = to, .ref = ref, .reason = reason.kind, .message = reason.msg });
}

pub fn receive(n: *Node, peer: u32, sig: Signal) void {
    if (sig.from.node != peer or sig.to.node != n.id or sig.from.id == 0 or sig.to.id == 0) return;
    const is_watch = sig.kind == .monitor or sig.kind == .demonitor or sig.kind == .down;
    if (is_watch != (sig.ref != 0)) return;
    const p = n.lookupProc(sig.to) orelse {
        if (sig.kind == .monitor or sig.kind == .link) terminal(n, sig.to, sig.from, sig.ref, Reason.crash("noproc"));
        return;
    };
    const reason = Reason{ .kind = sig.reason, .msg = sig.message };
    switch (sig.kind) {
        .monitor => {
            for (p.watchers.items) |w| if (w.ref == sig.ref and w.pid.eql(sig.from)) return;
            p.watchers.append(n.alloc, .{ .pid = sig.from, .ref = sig.ref }) catch n.dist.abortPeer(peer);
        },
        .demonitor => _ = remove(&p.watchers, sig.from, sig.ref),
        .down => if (remove(&p.monitored, sig.from, sig.ref)) down(n, sig.to, sig.from, sig.ref, reason),
        .link => addLink(n, p, sig.from) catch n.dist.abortPeer(peer),
        .unlink => _ = dropLink(p, sig.from),
        .exit => if (dropLink(p, sig.from)) n.exitSignal(sig.from, sig.to, reason),
    }
}

pub fn disconnected(n: *Node, id: u32) void {
    var it = n.procs.valueIterator();
    const reason = Reason.crash("noconnection");
    while (it.next()) |ptr| {
        const p = ptr.*;
        var i = p.watchers.items.len;
        while (i > 0) {
            i -= 1;
            if (p.watchers.items[i].pid.node == id) _ = p.watchers.swapRemove(i);
        }
        i = p.monitored.items.len;
        while (i > 0) {
            i -= 1;
            if (p.monitored.items[i].pid.node != id) continue;
            const m = p.monitored.swapRemove(i);
            down(n, p.pid, m.pid, m.ref, reason);
        }
        i = p.links.items.len;
        while (i > 0) {
            i -= 1;
            if (p.links.items[i].node != id) continue;
            n.exitSignal(p.links.swapRemove(i), p.pid, reason);
        }
    }
}

pub fn execute(n: *Node, peer: u32, name: []const u8, ref: Ref, op: Operation) Result {
    const policy = n.options.distribution.remote;
    const denied = Result{ .status = .denied };
    const failed = Result{ .status = .failed };
    if (n.options.distribution.tls == null and !policy.allow_unencrypted_control) return denied;
    switch (op) {
        .stop => |req| {
            const allowed = policy.allow_stop orelse return denied;
            if (req.pid.node != n.id or !allowed(name, req.pid, req.brutal)) return denied;
            if (!n.isAlive(req.pid)) return .{ .status = .missing };
            if (req.brutal) n.kill(req.pid) else n.stop(req.pid, .shutdown);
            return .{ .status = .ok, .pid = req.pid };
        },
        .spawn => |req| {
            const allowed = policy.allow_spawn orelse return denied;
            if (req.owner.node != peer or (req.mode != .plain and req.owner.id == 0) or !allowed(name, req.name)) return denied;
            for (policy.factories) |factory| {
                if (!std.mem.eql(u8, factory.name, req.name)) continue;
                const pid = factory.start(n, req.args) catch return failed;
                const p = n.lookupProc(pid) orelse return failed;
                // The scheduler cannot run the new child until this turn ends.
                switch (req.mode) {
                    .monitor => p.watchers.append(n.alloc, .{ .pid = req.owner, .ref = ref }) catch {
                        n.kill(pid);
                        return failed;
                    },
                    .link => addLink(n, p, req.owner) catch {
                        n.kill(pid);
                        return failed;
                    },
                    .plain => {},
                }
                return .{ .status = .ok, .pid = pid };
            }
            return denied;
        },
    }
}

pub const Attachment = struct { owner: Pid, mode: SpawnMode };

/// Install the local half before waking the caller or reading an EXIT/DOWN.
pub fn attach(n: *Node, a: Attachment, pid: Pid, ref: Ref) !void {
    if (a.mode == .plain) return;
    const p = n.lookupProc(a.owner) orelse return error.NoProcess;
    switch (a.mode) {
        .monitor => try p.monitored.append(n.alloc, .{ .pid = pid, .ref = ref }),
        .link => try addLink(n, p, pid),
        .plain => unreachable,
    }
}
