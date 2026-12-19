//! Node runtime: process table, name registry, links/monitors, call/reply,
//! EDF-serialized mailbox delivery.
const std = @import("std");
const types = @import("types.zig");
const edf = @import("edf.zig");
const log_mod = @import("log.zig");
const metrics_mod = @import("metrics.zig");
const dist_mod = @import("dist.zig");
const hotload_mod = @import("hotload.zig");

const Allocator = std.mem.Allocator;
pub const Pid = types.Pid;
pub const Ref = types.Ref;
pub const ExitReason = types.ExitReason;
pub const Envelope = types.Envelope;
pub const Payload = types.Payload;
pub const MsgKind = types.MsgKind;
pub const Atom = types.Atom;

// ---------------------------------------------------------------------------
// Process behaviour vtable
// ---------------------------------------------------------------------------

pub const Behavior = struct {
    ctx: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        init: *const fn (ctx: *anyopaque, p: *Proc) anyerror!void,
        handle: *const fn (ctx: *anyopaque, p: *Proc, env: *Envelope) anyerror!void,
        handle_exit: *const fn (ctx: *anyopaque, p: *Proc, from: Pid, reason: ExitReason) anyerror!void,
        terminate: *const fn (ctx: *anyopaque, p: *Proc, reason: ExitReason) void,
        destroy: ?*const fn (ctx: *anyopaque, alloc: Allocator) void = null,
    };
};

pub const Watcher = struct { pid: Pid, ref: Ref };
pub const Monitored = struct { pid: Pid, ref: Ref };

pub const State = enum { init, running, terminating, terminated };

pub const Proc = struct {
    node: *Node,
    io: std.Io,
    pid: Pid,
    name: ?[]const u8 = null,
    behavior: Behavior,
    state: State = .init,
    trap_exit: bool = false,
    alive: std.atomic.Value(bool) = .init(true),
    mu: std.Io.Mutex = .init,
    cond: std.Io.Condition = .init,
    queue: std.ArrayList(Envelope) = .empty,
    head: usize = 0,
    links: std.ArrayList(Pid) = .empty,
    watchers: std.ArrayList(Watcher) = .empty,
    monitored: std.ArrayList(Monitored) = .empty,
    exit_reason: ExitReason = .{},
    stop_requested: bool = false,
    stop_reason: ExitReason = .{},
    thread: ?std.Thread = null,
};

threadlocal var current_proc: ?*Proc = null;

pub fn currentProc() ?*Proc {
    return current_proc;
}

pub fn currentPid(node: *Node) Pid {
    if (current_proc) |p| {
        if (p.node == node) return p.pid;
    }
    return .{ .node = node.id, .id = 0 };
}

// ---------------------------------------------------------------------------
// Global node registry (Pid.node -> *Node)
// ---------------------------------------------------------------------------

var global_nodes: std.AutoHashMapUnmanaged(u32, *Node) = .empty;
var global_lock: std.atomic.Value(bool) = .init(false);

fn spinLock(m: *std.atomic.Value(bool)) void {
    while (m.cmpxchgWeak(false, true, .acquire, .monotonic) != null) {
        std.atomic.spinLoopHint();
    }
}
fn spinUnlock(m: *std.atomic.Value(bool)) void {
    m.store(false, .release);
}

pub fn lookupNode(id: u32) ?*Node {
    spinLock(&global_lock);
    defer spinUnlock(&global_lock);
    return global_nodes.get(id);
}

fn registerGlobal(node: *Node) void {
    spinLock(&global_lock);
    defer spinUnlock(&global_lock);
    global_nodes.put(std.heap.page_allocator, node.id, node) catch {};
}

fn unregisterGlobal(id: u32, node: *Node) void {
    spinLock(&global_lock);
    defer spinUnlock(&global_lock);
    if (global_nodes.get(id)) |n| {
        if (n == node) _ = global_nodes.remove(id);
    }
}

pub fn nodeId(name: []const u8) u32 {
    var id: u32 = @truncate(std.hash.Wyhash.hash(0, name));
    if (id == 0) id = 1;
    return id;
}

// ---------------------------------------------------------------------------
// Node
// ---------------------------------------------------------------------------

pub const NodeOptions = struct {
    cookie: []const u8 = "",
    log_level: log_mod.Level = .info,
    log_sink: log_mod.Sink = .stderr,
    listen: ?[]const u8 = null,
};

pub const SpawnOptions = struct {
    name: ?[]const u8 = null,
    trap_exit: bool = false,
};

pub const CallError = error{ NoProcess, Timeout, TargetDown };

pub const PendingCall = struct {
    target: Pid,
    mu: std.Io.Mutex = .init,
    cond: std.Io.Condition = .init,
    done: bool = false,
    result: Payload = .none,
    err: ?CallError = null,
};

pub const Node = struct {
    alloc: Allocator,
    io: std.Io,
    id: u32,
    name: []const u8,
    cookie: []const u8,

    mu: std.Io.Mutex = .init, // guards procs, names, links, watchers, monitored
    procs: std.AutoHashMapUnmanaged(u64, *Proc) = .empty,
    names: std.StringHashMapUnmanaged(u64) = .empty,
    all: std.ArrayList(*Proc) = .empty,

    next_pid: std.atomic.Value(u64) = .init(1),
    next_ref: std.atomic.Value(u64) = .init(1),

    pending_mu: std.Io.Mutex = .init,
    pending: std.AutoHashMapUnmanaged(Ref, *PendingCall) = .empty,

    log: log_mod.Logger,
    metrics: metrics_mod.Metrics,
    dist: dist_mod.Manager,
    modules: hotload_mod.Registry,
    shutting_down: std.atomic.Value(bool) = .init(false),

    pub fn init(alloc: Allocator, io: std.Io, name: []const u8, opts: NodeOptions) !*Node {
        const self = try alloc.create(Node);
        errdefer alloc.destroy(self);
        const name_copy = try alloc.dupe(u8, name);
        errdefer alloc.free(name_copy);
        const cookie_copy = try alloc.dupe(u8, opts.cookie);
        errdefer alloc.free(cookie_copy);
        self.* = .{
            .alloc = alloc,
            .io = io,
            .id = nodeId(name),
            .name = name_copy,
            .cookie = cookie_copy,
            .log = log_mod.Logger.init(alloc, io, opts.log_level, opts.log_sink),
            .metrics = metrics_mod.Metrics.init(alloc),
            .dist = undefined,
            .modules = hotload_mod.Registry.init(alloc, io),
        };
        self.dist.init(self, opts.listen) catch |err| {
            self.log.deinit();
            self.metrics.deinit();
            return err;
        };
        registerGlobal(self);
        return self;
    }

    pub fn deinit(self: *Node) void {
        self.shutting_down.store(true, .release);
        const procs_snapshot = self.alloc.dupe(*Proc, self.all.items) catch &[_]*Proc{};

        // Ask every live process to stop, then wait for threads to finish.
        for (procs_snapshot) |p| {
            if (p.alive.load(.acquire)) self.stop(p.pid, ExitReason.shutdown);
        }
        for (procs_snapshot) |p| {
            if (p.thread) |t| {
                t.join();
                p.thread = null;
            }
        }
        self.dist.deinit();

        for (procs_snapshot) |p| {
            for (p.queue.items) |*e| e.deinit(self.alloc);
            p.queue.deinit(self.alloc);
            p.links.deinit(self.alloc);
            p.watchers.deinit(self.alloc);
            p.monitored.deinit(self.alloc);
            if (p.name) |n| self.alloc.free(n);
            p.exit_reason.deinit(self.alloc);
            p.stop_reason.deinit(self.alloc);
            self.alloc.destroy(p);
        }
        self.alloc.free(procs_snapshot);
        self.modules.deinit();
        self.all.deinit(self.alloc);
        self.names.deinit(self.alloc);
        self.procs.deinit(self.alloc);
        self.pending.deinit(self.alloc);
        unregisterGlobal(self.id, self);
        self.log.deinit();
        self.metrics.deinit();
        self.alloc.free(self.name);
        self.alloc.free(self.cookie);
        self.alloc.destroy(self);
    }

    // ---- process lifecycle -------------------------------------------------

    pub fn spawn(self: *Node, behavior: Behavior, opts: SpawnOptions) !Pid {
        const p = try self.alloc.create(Proc);
        errdefer self.alloc.destroy(p);
        const id = self.next_pid.fetchAdd(1, .monotonic);
        const name_copy: ?[]const u8 = if (opts.name) |n| try self.alloc.dupe(u8, n) else null;
        errdefer if (name_copy) |n| self.alloc.free(n);
        p.* = .{
            .node = self,
            .io = self.io,
            .pid = .{ .node = self.id, .id = id },
            .name = name_copy,
            .behavior = behavior,
            .trap_exit = opts.trap_exit,
        };

        self.mu.lockUncancelable(self.io);
        if (p.name) |n| {
            if (self.names.contains(n)) {
                self.mu.unlock(self.io);
                return error.NameTaken;
            }
        }
        self.procs.put(self.alloc, id, p) catch |err| {
            self.mu.unlock(self.io);
            return err;
        };
        if (p.name) |n| {
            self.names.put(self.alloc, n, id) catch |err| {
                _ = self.procs.remove(id);
                self.mu.unlock(self.io);
                return err;
            };
        }
        self.all.append(self.alloc, p) catch |err| {
            if (p.name) |n| _ = self.names.remove(n);
            _ = self.procs.remove(id);
            self.mu.unlock(self.io);
            return err;
        };
        self.mu.unlock(self.io);

        p.thread = std.Thread.spawn(.{ .allocator = self.alloc, .stack_size = 1024 * 1024 }, procMain, .{p}) catch |err| {
            self.mu.lockUncancelable(self.io);
            if (p.name) |n| _ = self.names.remove(n);
            _ = self.procs.remove(id);
            self.mu.unlock(self.io);
            // p stays in `all` for deinit cleanup.
            p.alive.store(false, .release);
            return err;
        };
        _ = self.metrics.spawned.fetchAdd(1, .monotonic);
        self.log.debug("spawn {any} name={s}", .{ p.pid, p.name orelse "-" });
        return p.pid;
    }

    pub fn isAlive(self: *Node, pid: Pid) bool {
        if (pid.node != self.id) return false;
        self.mu.lockUncancelable(self.io);
        const p = self.procs.get(pid.id);
        self.mu.unlock(self.io);
        return p != null and p.?.alive.load(.acquire);
    }

    pub fn lookupProc(self: *Node, pid: Pid) ?*Proc {
        if (pid.node != self.id) return null;
        self.mu.lockUncancelable(self.io);
        defer self.mu.unlock(self.io);
        return self.procs.get(pid.id);
    }

    // ---- names -------------------------------------------------------------

    pub fn whereis(self: *Node, name: []const u8) ?Pid {
        self.mu.lockUncancelable(self.io);
        defer self.mu.unlock(self.io);
        if (self.names.get(name)) |id| return .{ .node = self.id, .id = id };
        return null;
    }

    pub fn registerName(self: *Node, pid: Pid, name: []const u8) !void {
        const p = self.lookupProc(pid) orelse return error.NoProcess;
        const copy = try self.alloc.dupe(u8, name);
        self.mu.lockUncancelable(self.io);
        defer self.mu.unlock(self.io);
        if (self.names.contains(name) or p.name != null) {
            self.alloc.free(copy);
            return error.NameTaken;
        }
        try self.names.put(self.alloc, copy, pid.id);
        p.name = copy;
    }

    pub fn unregisterName(self: *Node, name: []const u8) void {
        self.mu.lockUncancelable(self.io);
        defer self.mu.unlock(self.io);
        if (self.names.get(name)) |id| {
            if (self.procs.get(id)) |p| {
                if (p.name) |n| {
                    if (std.mem.eql(u8, n, name)) {
                        self.alloc.free(n);
                        p.name = null;
                    }
                }
            }
            _ = self.names.remove(name);
        }
    }

    // ---- message delivery --------------------------------------------------

    /// Deliver an envelope locally or via the distribution manager. Always
    /// consumes `env`. Returns false if the target could not be reached.
    pub fn enqueue(self: *Node, to: Pid, env: Envelope) bool {
        if (to.node != self.id) {
            const ok = self.dist.sendEnvelope(to, env);
            if (ok) _ = self.metrics.remote_sent.fetchAdd(1, .monotonic);
            return ok;
        }
        return self.enqueueLocal(to, env);
    }

    pub fn enqueueLocal(self: *Node, to: Pid, env: Envelope) bool {
        var e = env;
        self.mu.lockUncancelable(self.io);
        const p = self.procs.get(to.id);
        self.mu.unlock(self.io);
        if (p == null) {
            e.deinit(self.alloc);
            _ = self.metrics.drops.fetchAdd(1, .monotonic);
            return false;
        }
        const proc = p.?;
        proc.mu.lockUncancelable(self.io);
        if (!proc.alive.load(.acquire)) {
            proc.mu.unlock(self.io);
            e.deinit(self.alloc);
            _ = self.metrics.drops.fetchAdd(1, .monotonic);
            return false;
        }
        proc.queue.append(self.alloc, e) catch {
            proc.mu.unlock(self.io);
            e.deinit(self.alloc);
            _ = self.metrics.drops.fetchAdd(1, .monotonic);
            return false;
        };
        proc.cond.signal(self.io);
        proc.mu.unlock(self.io);
        _ = self.metrics.messages_sent.fetchAdd(1, .monotonic);
        return true;
    }

    /// Deliver an envelope arriving from a remote node.
    pub fn deliverIncoming(self: *Node, env: Envelope) void {
        var e = env;
        switch (e.kind) {
            .reply => {
                const err: ?CallError = if (e.err != 0) error.NoProcess else null;
                const payload = e.payload;
                e.payload = .none;
                const reply_ref = e.ref;
                e.deinit(self.alloc);
                self.deliverReply(reply_ref, payload, err);
            },
            else => {
                _ = self.enqueueLocal(e.to, e);
            },
        }
        _ = self.metrics.remote_received.fetchAdd(1, .monotonic);
    }

    // ---- calls and replies -------------------------------------------------

    pub fn newRef(self: *Node) Ref {
        return self.next_ref.fetchAdd(1, .monotonic);
    }

    pub const SendTarget = union(enum) {
        pid: Pid,
        name: struct { node: u32, name: []const u8 },
    };

    /// Send an EDF-encoded request and wait for the reply. The returned
    /// payload is owned by the caller.
    pub fn callPayload(self: *Node, caller: Pid, to: Pid, req_payload: Payload, timeout_ms: u32) CallError!Payload {
        return self.callPayloadTo(caller, .{ .pid = to }, req_payload, timeout_ms);
    }

    pub fn callPayloadTo(self: *Node, caller: Pid, target: SendTarget, req_payload: Payload, timeout_ms: u32) CallError!Payload {
        const ref = self.newRef();
        const pending_target: Pid = switch (target) {
            .pid => |p| p,
            .name => |n| .{ .node = n.node, .id = 0 },
        };
        var slot = PendingCall{ .target = pending_target };

        self.pending_mu.lockUncancelable(self.io);
        self.pending.put(self.alloc, ref, &slot) catch {
            self.pending_mu.unlock(self.io);
            var rp = req_payload;
            rp.deinit(self.alloc);
            return error.NoProcess;
        };
        self.pending_mu.unlock(self.io);
        _ = self.metrics.calls.fetchAdd(1, .monotonic);

        const sent = switch (target) {
            .pid => |to| self.enqueue(to, .{ .kind = .call, .from = caller, .to = to, .ref = ref, .payload = req_payload }),
            .name => |n| blk: {
                if (n.node == self.id) {
                    if (self.whereis(n.name)) |to| {
                        break :blk self.enqueue(to, .{ .kind = .call, .from = caller, .to = to, .ref = ref, .payload = req_payload });
                    }
                    var rp = req_payload;
                    rp.deinit(self.alloc);
                    break :blk false;
                }
                break :blk self.dist.sendNameEnvelope(n.node, n.name, .call, caller, ref, req_payload);
            },
        };
        if (!sent) {
            self.pending_mu.lockUncancelable(self.io);
            _ = self.pending.remove(ref);
            self.pending_mu.unlock(self.io);
            return error.NoProcess;
        }

        slot.mu.lockUncancelable(self.io);
        while (!slot.done) {
            if (timeout_ms == 0) {
                slot.cond.waitUncancelable(self.io, &slot.mu);
            } else {
                const dur: std.Io.Duration = .fromMilliseconds(@intCast(timeout_ms));
                slot.cond.waitTimeout(self.io, &slot.mu, .{ .duration = .{ .raw = dur, .clock = .awake } }) catch {
                    break;
                };
            }
        }
        slot.mu.unlock(self.io);

        // Deregister. After this returns no reply handler can touch `slot`.
        self.pending_mu.lockUncancelable(self.io);
        _ = self.pending.remove(ref);
        self.pending_mu.unlock(self.io);

        slot.mu.lockUncancelable(self.io);
        const done = slot.done;
        const err = slot.err;
        const result = slot.result;
        if (done) slot.result = .none;
        slot.mu.unlock(self.io);

        if (done) {
            if (err) |e| {
                var r = result;
                r.deinit(self.alloc);
                return e;
            }
            return result;
        }
        _ = self.metrics.call_timeouts.fetchAdd(1, .monotonic);
        return error.Timeout;
    }

    /// Complete a pending call (local or remote). Takes ownership of `payload`.
    pub fn deliverReply(self: *Node, ref: Ref, payload: Payload, err: ?CallError) void {
        var pl = payload;
        self.pending_mu.lockUncancelable(self.io);
        if (self.pending.get(ref)) |slot| {
            slot.mu.lockUncancelable(self.io);
            const accept = !slot.done;
            if (accept) {
                slot.result = pl;
                slot.err = err;
                slot.done = true;
            }
            slot.mu.unlock(self.io);
            if (accept) slot.cond.signal(self.io);
            self.pending_mu.unlock(self.io);
            if (accept) return;
            pl.deinit(self.alloc);
            return;
        }
        self.pending_mu.unlock(self.io);
        pl.deinit(self.alloc);
    }

    /// Encode `value` and reply to a caller's pending call.
    pub fn sendReply(self: *Node, to: Pid, ref: Ref, value: anytype) bool {
        const bytes = edf.encode(self.alloc, value) catch return false;
        return self.sendReplyBytes(to, ref, bytes);
    }

    /// Reply with already EDF-encoded bytes (takes ownership).
    pub fn sendReplyBytes(self: *Node, to: Pid, ref: Ref, bytes: []u8) bool {
        if (to.node == self.id) {
            self.deliverReply(ref, .{ .bytes = bytes }, null);
            return true;
        }
        return self.dist.sendReply(to, ref, bytes);
    }

    fn failPendingFor(self: *Node, pid: Pid) void {
        self.pending_mu.lockUncancelable(self.io);
        var it = self.pending.valueIterator();
        while (it.next()) |slotp| {
            const slot = slotp.*;
            if (!slot.target.eql(pid)) continue;
            slot.mu.lockUncancelable(self.io);
            const accept = !slot.done;
            if (accept) {
                slot.err = error.NoProcess;
                slot.done = true;
            }
            slot.mu.unlock(self.io);
            if (accept) slot.cond.signal(self.io);
        }
        self.pending_mu.unlock(self.io);
    }

    // ---- stop / exit signals ----------------------------------------------

    /// Request a graceful stop: the target process breaks out of its loop with
    /// `reason` and runs its terminate callback.
    pub fn stop(self: *Node, pid: Pid, reason: ExitReason) void {
        if (pid.node != self.id) {
            // Remote stop unsupported for now; drop reason.
            return;
        }
        const owned = reason.dupe(self.alloc) catch reason;
        if (!self.enqueue(pid, .{ .kind = .stop, .to = pid, .reason = owned })) {
            var r = owned;
            r.deinit(self.alloc);
        }
    }

    /// Make a process crash with the given reason (used by `gen_server:stop`
    /// with a non-normal reason).
    pub fn exitSignal(self: *Node, from: Pid, to: Pid, reason: ExitReason) void {
        if (to.node != self.id) return;
        self.mu.lockUncancelable(self.io);
        const p = self.procs.get(to.id);
        self.mu.unlock(self.io);
        if (p == null) return;
        if (p.?.trap_exit) {
            const owned = reason.dupe(self.alloc) catch reason;
            if (!self.enqueue(to, .{ .kind = .exit, .from = from, .to = to, .reason = owned })) {
                var r = owned;
                r.deinit(self.alloc);
            }
        } else if (reason.isAbnormal()) {
            self.stop(to, reason);
        }
    }

    // ---- links and monitors ------------------------------------------------

    pub fn link(self: *Node, a: Pid, b: Pid) void {
        if (a.eql(b)) return;
        self.mu.lockUncancelable(self.io);
        const pa = self.procs.get(a.id);
        const pb = self.procs.get(b.id);
        if (pa == null or pb == null or !pa.?.alive.load(.acquire) or !pb.?.alive.load(.acquire)) {
            self.mu.unlock(self.io);
            // Erlang: linking to a dead process sends a noproc exit signal.
            if (pa == null) {
                self.exitSignal(b, a, ExitReason.crash("noproc"));
            } else {
                self.exitSignal(a, b, ExitReason.crash("noproc"));
            }
            return;
        }
        if (!containsPid(pa.?.links.items, b)) pa.?.links.append(self.alloc, b) catch {};
        if (!containsPid(pb.?.links.items, a)) pb.?.links.append(self.alloc, a) catch {};
        self.mu.unlock(self.io);
    }

    pub fn unlink(self: *Node, a: Pid, b: Pid) void {
        self.mu.lockUncancelable(self.io);
        if (self.procs.get(a.id)) |pa| removePid(&pa.links, b);
        if (self.procs.get(b.id)) |pb| removePid(&pb.links, a);
        self.mu.unlock(self.io);
    }

    pub fn monitor(self: *Node, watcher: Pid, target: Pid) Ref {
        const ref = self.newRef();
        if (target.node != self.id) {
            // Remote monitors unsupported for now: report DOWN immediately.
            _ = self.enqueue(watcher, .{ .kind = .down, .from = target, .to = watcher, .ref = ref, .reason = ExitReason.crash("noproc") });
            return ref;
        }
        self.mu.lockUncancelable(self.io);
        const pt = self.procs.get(target.id);
        const pw = self.procs.get(watcher.id);
        if (pt != null and pw != null and pt.?.alive.load(.acquire)) {
            pt.?.watchers.append(self.alloc, .{ .pid = watcher, .ref = ref }) catch {};
            pw.?.monitored.append(self.alloc, .{ .pid = target, .ref = ref }) catch {};
            self.mu.unlock(self.io);
            return ref;
        }
        self.mu.unlock(self.io);
        _ = self.enqueue(watcher, .{ .kind = .down, .from = target, .to = watcher, .ref = ref, .reason = ExitReason.crash("noproc") });
        return ref;
    }

    pub fn demonitor(self: *Node, ref: Ref) void {
        self.mu.lockUncancelable(self.io);
        var it = self.procs.valueIterator();
        while (it.next()) |pp| {
            const p = pp.*;
            removeWatcherByRef(&p.watchers, ref);
            removeMonitoredByRef(&p.monitored, ref);
        }
        self.mu.unlock(self.io);
    }

    // ---- exit processing ---------------------------------------------------

    fn procExited(self: *Node, p: *Proc) void {
        _ = self.metrics.exited.fetchAdd(1, .monotonic);
        const reason = p.exit_reason;

        self.mu.lockUncancelable(self.io);
        if (p.name) |n| {
            if (self.names.get(n)) |id| {
                if (id == p.pid.id) _ = self.names.remove(n);
            }
        }
        _ = self.procs.remove(p.pid.id);

        const watchers = self.alloc.dupe(Watcher, p.watchers.items) catch &[_]Watcher{};
        defer self.alloc.free(watchers);
        const links = self.alloc.dupe(Pid, p.links.items) catch &[_]Pid{};
        defer self.alloc.free(links);

        // Remove p from other processes' watcher/monitored/link lists.
        for (p.monitored.items) |m| {
            if (self.procs.get(m.pid.id)) |other| removeWatcherByRef(&other.watchers, m.ref);
        }
        for (links) |l| {
            if (self.procs.get(l.id)) |other| removePid(&other.links, p.pid);
        }
        p.watchers.clearRetainingCapacity();
        p.monitored.clearRetainingCapacity();
        p.links.clearRetainingCapacity();
        self.mu.unlock(self.io);

        // DOWN notifications to monitors.
        for (watchers) |w| {
            if (w.pid.node != self.id) continue;
            const owned = reason.dupe(self.alloc) catch reason;
            if (!self.enqueue(w.pid, .{ .kind = .down, .from = p.pid, .to = w.pid, .ref = w.ref, .reason = owned })) {
                var r = owned;
                r.deinit(self.alloc);
            }
        }
        // Exit signals to linked processes.
        for (links) |l| self.exitSignal(p.pid, l, reason);
        // Fail pending calls targeting p.
        self.failPendingFor(p.pid);

        self.log.debug("exit {any} reason={s} name={s}", .{ p.pid, reason.kind.name(), p.name orelse "-" });
    }

    // ---- metrics helpers ---------------------------------------------------

    pub fn counter(self: *Node, name: []const u8) void {
        self.metrics.incr(name, 1);
    }

    pub fn snapshot(self: *const Node) metrics_mod.Snapshot {
        return self.metrics.snapshot();
    }
};

fn procMain(p: *Proc) void {
    current_proc = p;
    const node = p.node;
    const io = p.io;

    p.state = .running;
    var failed = false;
    p.behavior.vtable.init(p.behavior.ctx, p) catch |err| {
        p.exit_reason.deinit(node.alloc);
        p.exit_reason = reasonFromError(node.alloc, err);
        failed = true;
    };

    if (!failed) {
        loop: while (true) {
            var env: Envelope = undefined;
            p.mu.lockUncancelable(io);
            while (p.head >= p.queue.items.len) {
                p.cond.waitUncancelable(io, &p.mu);
            }
            env = p.queue.items[p.head];
            p.head += 1;
            if (p.head == p.queue.items.len) {
                p.queue.clearRetainingCapacity();
                p.head = 0;
            }
            p.mu.unlock(io);
            _ = node.metrics.messages_received.fetchAdd(1, .monotonic);
            defer env.deinit(node.alloc);

            switch (env.kind) {
                .exit => {
                    if (p.trap_exit) {
                        p.behavior.vtable.handle_exit(p.behavior.ctx, p, env.from, env.reason) catch |err| {
                            p.exit_reason.deinit(node.alloc);
                            p.exit_reason = reasonFromError(node.alloc, err);
                            break :loop;
                        };
                    } else if (env.reason.isAbnormal()) {
                        p.exit_reason.deinit(node.alloc);
                        p.exit_reason = env.reason;
                        env.reason = .{};
                        break :loop;
                    }
                },
                .stop => {
                    p.exit_reason.deinit(node.alloc);
                    p.exit_reason = env.reason;
                    env.reason = .{};
                    break :loop;
                },
                else => {
                    p.behavior.vtable.handle(p.behavior.ctx, p, &env) catch |err| {
                        p.exit_reason.deinit(node.alloc);
                        p.exit_reason = reasonFromError(node.alloc, err);
                        break :loop;
                    };
                },
            }
            if (p.stop_requested) {
                p.stop_requested = false;
                p.exit_reason.deinit(node.alloc);
                p.exit_reason = p.stop_reason;
                p.stop_reason = .{};
                break :loop;
            }
        }
    }

    p.state = .terminating;
    p.behavior.vtable.terminate(p.behavior.ctx, p, p.exit_reason);

    // Mark dead and drop anything still queued.
    p.mu.lockUncancelable(io);
    p.alive.store(false, .release);
    for (p.queue.items[p.head..]) |*e| e.deinit(node.alloc);
    p.queue.clearRetainingCapacity();
    p.head = 0;
    p.mu.unlock(io);

    node.procExited(p);
    if (p.behavior.vtable.destroy) |d| d(p.behavior.ctx, node.alloc);
    p.exit_reason.deinit(node.alloc);
    p.stop_reason.deinit(node.alloc);
    p.state = .terminated;
    current_proc = null;
}

pub fn reasonFromError(alloc: Allocator, err: anyerror) ExitReason {
    const msg = alloc.dupe(u8, @errorName(err)) catch return .{ .kind = .crash };
    return .{ .kind = .crash, .msg = msg, .owned = true };
}

fn containsPid(list: []const Pid, pid: Pid) bool {
    for (list) |x| {
        if (x.eql(pid)) return true;
    }
    return false;
}

fn removePid(list: *std.ArrayList(Pid), pid: Pid) void {
    var i: usize = 0;
    while (i < list.items.len) {
        if (list.items[i].eql(pid)) {
            _ = list.orderedRemove(i);
        } else i += 1;
    }
}

fn removeWatcherByRef(list: *std.ArrayList(Watcher), ref: Ref) void {
    var i: usize = 0;
    while (i < list.items.len) {
        if (list.items[i].ref == ref) {
            _ = list.orderedRemove(i);
        } else i += 1;
    }
}

fn removeMonitoredByRef(list: *std.ArrayList(Monitored), ref: Ref) void {
    var i: usize = 0;
    while (i < list.items.len) {
        if (list.items[i].ref == ref) {
            _ = list.orderedRemove(i);
        } else i += 1;
    }
}

// ---------------------------------------------------------------------------
// Free functions for EDF-serialized messaging
// ---------------------------------------------------------------------------

/// Decode an envelope payload into T using `alloc`.
pub fn decodePayload(comptime T: type, alloc: Allocator, payload: *const Payload) !T {
    switch (payload.*) {
        .none => {
            if (T == void) return {};
            return error.InvalidPayload;
        },
        .bytes => |bytes| return edf.decode(T, alloc, bytes),
    }
}

fn sendKind(to: Pid, kind: MsgKind, value: anytype) bool {
    const node = lookupNode(to.node) orelse return false;
    const bytes = edf.encode(node.alloc, value) catch return false;
    const me = currentPid(node);
    return node.enqueue(to, .{ .kind = kind, .from = me, .to = to, .payload = .{ .bytes = bytes } });
}

/// Asynchronous `send`: delivered to handle_info.
pub fn send(to: Pid, value: anytype) bool {
    return sendKind(to, .send, value);
}

/// Asynchronous `cast`: delivered to handle_cast.
pub fn cast(to: Pid, value: anytype) bool {
    return sendKind(to, .cast, value);
}

/// Synchronous `call`: send a request and wait for the reply, decoded into
/// ReplyT allocated with `alloc`.
pub fn call(to: Pid, req: anytype, comptime ReplyT: type, timeout_ms: u32, alloc: Allocator) !ReplyT {
    const node = lookupNode(to.node) orelse return error.NoProcess;
    const bytes = try edf.encode(node.alloc, req);
    var reply_payload = try node.callPayload(currentPid(node), to, .{ .bytes = bytes }, timeout_ms);
    defer reply_payload.deinit(node.alloc);
    switch (reply_payload) {
        .none => return error.NoProcess,
        .bytes => |b| return try edf.decode(ReplyT, alloc, b),
    }
}

/// Reply to the call carried by `env`.
pub fn reply(env: *const Envelope, value: anytype) bool {
    const node: *Node = if (current_proc) |p| p.node else (lookupNode(env.from.node) orelse return false);
    return node.sendReply(env.from, env.ref, value);
}

/// send/cast to a registered name on another node through `node`'s dist manager.
pub fn sendByName(node: *Node, remote_node: u32, name: []const u8, kind: MsgKind, value: anytype) bool {
    const bytes = edf.encode(node.alloc, value) catch return false;
    return node.dist.sendNameEnvelope(remote_node, name, kind, currentPid(node), 0, .{ .bytes = bytes });
}

/// Synchronous call to a registered name on another node.
pub fn callByName(node: *Node, remote_node: u32, name: []const u8, req: anytype, comptime ReplyT: type, timeout_ms: u32, alloc: Allocator) !ReplyT {
    const bytes = try edf.encode(node.alloc, req);
    var reply_payload = try node.callPayloadTo(currentPid(node), .{ .name = .{ .node = remote_node, .name = name } }, .{ .bytes = bytes }, timeout_ms);
    defer reply_payload.deinit(node.alloc);
    switch (reply_payload) {
        .none => return error.NoProcess,
        .bytes => |b| return try edf.decode(ReplyT, alloc, b),
    }
}

