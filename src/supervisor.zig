//! OTP supervisor for Zig: one_for_one / one_for_all / rest_for_one /
//! simple_one_for_one with restart intensity, dynamic child specs,
//! auto_shutdown and synchronous enforced child shutdown.
const std = @import("std");
const types = @import("types.zig");
const edf = @import("edf.zig");
const runtime = @import("runtime.zig");
const gen_server = @import("gen_server.zig");
const sys = @import("sys.zig");
const Allocator = std.mem.Allocator;

pub const Pid = types.Pid;
pub const Ref = types.Ref;
pub const ExitReason = types.ExitReason;
const Node = runtime.Node;
const Proc = runtime.Proc;

pub const Strategy = enum {
    one_for_one,
    one_for_all,
    rest_for_one,
    simple_one_for_one,
};

pub const RestartType = enum {
    permanent,
    transient,
    temporary,

    pub fn shouldRestart(self: RestartType, reason: ExitReason) bool {
        return switch (self) {
            .permanent => true,
            .transient => reason.isAbnormal(),
            .temporary => false,
        };
    }
};

pub const ChildKind = enum { worker, supervisor };

/// When the supervisor should shut down after significant children terminate.
pub const AutoShutdown = enum {
    never,
    any_significant,
    all_significant,

    pub fn name(self: AutoShutdown) []const u8 {
        return @tagName(self);
    }
};

/// Declarative description of one supervised child.
pub const ChildSpec = struct {
    id: []const u8,
    restart: RestartType = .permanent,
    shutdown_ms: u64 = 5000,
    kind: ChildKind = .worker,
    /// Marks the child as significant for `Spec.auto_shutdown`.
    significant: bool = false,
    start_fn: *const fn (node: *Node, args: ?*const anyopaque) anyerror!Pid,
    args: ?*const anyopaque = null,

    /// Child backed by a `gen_server.Server(Impl)`. Pass a pointer to the
    /// `Impl.Args` value (it must outlive the child slot), or `null` when the
    /// server has no `Args` declaration.
    pub fn worker(comptime Impl: type, args_ptr: anytype) ChildSpec {
        const Args = if (@hasDecl(Impl, "Args")) Impl.Args else void;
        const Srv = gen_server.Server(Impl);
        if (Args == void) {
            const T = struct {
                fn start(node: *Node, _: ?*const anyopaque) anyerror!Pid {
                    return Srv.start(node, {}, .{});
                }
            };
            return .{ .id = shortName(Impl), .start_fn = T.start, .kind = .worker };
        }
        const T = struct {
            fn start(node: *Node, raw: ?*const anyopaque) anyerror!Pid {
                const a: *const Args = @ptrCast(@alignCast(raw.?));
                return Srv.start(node, a.*, .{});
            }
        };
        return .{ .id = shortName(Impl), .start_fn = T.start, .args = @ptrCast(args_ptr), .kind = .worker };
    }

    /// Child that is itself a supervisor described by `spec_ptr` (kept alive
    /// by the caller).
    pub fn supervisor(spec_ptr: *const Spec) ChildSpec {
        const T = struct {
            fn start(node: *Node, raw: ?*const anyopaque) anyerror!Pid {
                const s: *const Spec = @ptrCast(@alignCast(raw.?));
                return Sup.start(node, s.*, .{});
            }
        };
        return .{ .id = "supervisor", .start_fn = T.start, .args = @ptrCast(spec_ptr), .kind = .supervisor };
    }
};

fn shortName(comptime T: type) []const u8 {
    const full = @typeName(T);
    if (std.mem.lastIndexOfScalar(u8, full, '.')) |i| return full[i + 1 ..];
    return full;
}

pub const Spec = struct {
    strategy: Strategy = .one_for_one,
    max_restarts: u32 = 5,
    max_seconds: u64 = 5,
    auto_shutdown: AutoShutdown = .never,
    children: []const ChildSpec = &.{},
};

pub const Request = union(enum) {
    which_children,
    count_children,
    /// Start a child from the simple_one_for_one template.
    start_child,
    terminate_child: struct { pid: Pid },
    /// Start a dynamic child whose spec was handed off through the token table.
    start_dynamic: struct { token: u64 },
    terminate_child_by_id: struct { id: []const u8 },
    restart_child: struct { id: []const u8 },
    delete_child: struct { id: []const u8 },
};

pub const ChildInfo = struct {
    id: []const u8,
    pid: ?Pid,
    restart: RestartType,
    active: bool,
    significant: bool = false,
    dynamic: bool = false,
    shutdown_ms: u64 = 5000,
};

pub const CountInfo = struct {
    specs: u32,
    active: u32,
    supervisors: u32,
    workers: u32,
};

pub const ChildSnapshot = struct {
    id: []const u8,
    kind: []const u8,
    restart: []const u8,
    shutdown_ms: u64,
    significant: bool,
    dynamic: bool,
    paused: bool,
    pid: Pid,
};

pub const StateSnapshot = struct {
    strategy: []const u8,
    max_restarts: u32,
    max_seconds: u64,
    auto_shutdown: []const u8,
    children: []const ChildSnapshot,
};

pub const Reply = union(enum) {
    children: []ChildInfo,
    count: CountInfo,
    started: Pid,
    ok,
    error_name: []const u8,
};

const Slot = struct {
    spec: ChildSpec,
    pid: ?Pid = null,
    mon_ref: Ref = 0,
    /// Spec is enabled and should be restarted when its child exits.
    active: bool = true,
    /// Slot was started through `startDynamicChild`; `spec.id` is owned.
    dynamic: bool = false,
    /// Slot is intentionally stopped/inactive and waits for restart/delete.
    paused: bool = false,
};

// ---------------------------------------------------------------------------
// Dynamic spec handoff table
//
// ChildSpec holds function pointers and raw args pointers that cannot cross
// EDF. `startDynamicChild` registers the spec under a token, sends only the
// token to the supervisor, and the supervisor takes ownership of the entry.
// ---------------------------------------------------------------------------

const HandoffEntry = struct {
    spec: ChildSpec,
};

var handoff_lock: std.atomic.Value(bool) = .init(false);
var handoff_map: std.AutoHashMapUnmanaged(u64, HandoffEntry) = .empty;
var handoff_next_token: u64 = 1;

fn spinLock(lock: *std.atomic.Value(bool)) void {
    while (lock.cmpxchgWeak(false, true, .acquire, .monotonic) != null) std.atomic.spinLoopHint();
}

fn spinUnlock(lock: *std.atomic.Value(bool)) void {
    lock.store(false, .release);
}

fn registerHandoff(alloc: Allocator, spec: ChildSpec) !u64 {
    const id_copy = try alloc.dupe(u8, spec.id);
    errdefer alloc.free(id_copy);
    var copy = spec;
    copy.id = id_copy;
    spinLock(&handoff_lock);
    defer spinUnlock(&handoff_lock);
    const token = handoff_next_token;
    handoff_next_token += 1;
    handoff_map.put(std.heap.page_allocator, token, .{ .spec = copy }) catch return error.OutOfMemory;
    return token;
}

fn takeHandoff(token: u64) ?ChildSpec {
    spinLock(&handoff_lock);
    defer spinUnlock(&handoff_lock);
    const kv = handoff_map.fetchRemove(token) orelse return null;
    return kv.value.spec;
}

fn discardHandoff(token: u64, alloc: Allocator) void {
    spinLock(&handoff_lock);
    const kv = handoff_map.fetchRemove(token);
    spinUnlock(&handoff_lock);
    if (kv) |entry| alloc.free(entry.value.spec.id);
}

pub const Sup = struct {
    node: *Node,
    alloc: Allocator,
    spec: Spec,
    pid: Pid = Pid.zero,
    slots: std.ArrayList(Slot) = .empty,
    restarts: std.ArrayList(i64) = .empty,
    stopping: bool = false,

    const vtable = runtime.Behavior.VTable{
        .init = initFn,
        .handle = handleFn,
        .handle_exit = handleExitFn,
        .terminate = terminateFn,
        .destroy = destroyFn,
        .handle_system = handleSystemFn,
    };

    /// Start a supervisor process.
    pub fn start(node: *Node, spec: Spec, opts: runtime.SpawnOptions) !Pid {
        if (spec.strategy == .simple_one_for_one and spec.children.len != 1) return error.InvalidSpec;
        const self = try node.alloc.create(Sup);
        self.* = .{ .node = node, .alloc = node.alloc, .spec = spec };
        const b = runtime.Behavior{ .ctx = @ptrCast(self), .vtable = &vtable, .name = "supervisor", .kind = .supervisor };
        return node.spawn(b, opts) catch |err| {
            node.alloc.destroy(self);
            return err;
        };
    }

    fn nowMs(self: *Sup) i64 {
        const ts = std.Io.Timestamp.now(self.node.io, .awake);
        return @intCast(@divTrunc(ts.nanoseconds, 1_000_000));
    }

    fn noteRestart(self: *Sup) bool {
        const now = self.nowMs();
        const window_ms: i64 = @intCast(self.spec.max_seconds * 1000);
        var i: usize = 0;
        while (i < self.restarts.items.len) {
            if (now - self.restarts.items[i] > window_ms) {
                _ = self.restarts.orderedRemove(i);
            } else i += 1;
        }
        self.restarts.append(self.alloc, now) catch return false;
        return self.restarts.items.len <= self.spec.max_restarts;
    }

    fn findSlotById(self: *Sup, id: []const u8) ?usize {
        for (self.slots.items, 0..) |slot, i| {
            if (std.mem.eql(u8, slot.spec.id, id)) return i;
        }
        return null;
    }

    fn shouldTriggerAutoShutdown(self: *Sup, live_significant: usize) bool {
        return switch (self.spec.auto_shutdown) {
            .never => false,
            .any_significant => true,
            .all_significant => live_significant == 0,
        };
    }

    fn liveSignificantExcluding(self: *Sup, skip_idx: ?usize) usize {
        var count: usize = 0;
        for (self.slots.items, 0..) |slot, i| {
            if (skip_idx) |skip| {
                if (i == skip) continue;
            }
            if (slot.spec.significant and slot.pid != null) count += 1;
        }
        return count;
    }

    fn shouldAutoShutdownAfterTermination(self: *Sup, significant: bool) bool {
        if (!significant or self.spec.auto_shutdown == .never) return false;
        const live = self.liveSignificantExcluding(null);
        return self.shouldTriggerAutoShutdown(live);
    }

    /// Stop a running slot: request shutdown, wait up to `shutdown_ms`, then
    /// brutal kill and wait for the child to be gone. Clears `pid`/`mon_ref`.
    fn enforceStop(self: *Sup, idx: usize) void {
        const slot = &self.slots.items[idx];
        const cp = slot.pid orelse return;
        if (slot.mon_ref != 0) self.node.demonitor(slot.mon_ref);
        slot.mon_ref = 0;
        slot.pid = null;
        const ms = slot.spec.shutdown_ms;
        if (ms == 0) {
            self.node.kill(cp);
            _ = runtime.waitDead(self.node, cp, 1000);
            return;
        }
        self.node.stop(cp, ExitReason.shutdown);
        if (!runtime.waitDead(self.node, cp, ms)) {
            if (self.node.isAlive(cp)) self.node.kill(cp);
            _ = runtime.waitDead(self.node, cp, 1000);
        }
    }

    fn stopSlot(self: *Sup, idx: usize) void {
        self.enforceStop(idx);
    }

    fn terminateAll(self: *Sup) void {
        var j = self.slots.items.len;
        while (j > 0) {
            j -= 1;
            self.stopSlot(j);
        }
    }

    fn startSlot(self: *Sup, idx: usize) !void {
        const slot = &self.slots.items[idx];
        const cpid = try slot.spec.start_fn(self.node, slot.spec.args);
        const mref = self.node.monitor(self.pid, cpid);
        slot.pid = cpid;
        slot.mon_ref = mref;
        slot.active = true;
        slot.paused = false;
    }

    fn shutdownSelf(self: *Sup, p: *Proc) void {
        self.stopping = true;
        self.terminateAll();
        p.stop_reason.deinit(self.alloc);
        p.stop_reason = ExitReason.shutdown;
        p.stop_requested = true;
    }

    fn escalate(self: *Sup, p: *Proc, msg: []const u8) void {
        self.stopping = true;
        self.terminateAll();
        p.stop_reason.deinit(self.alloc);
        p.stop_reason = .{ .kind = .shutdown_reason, .msg = self.alloc.dupe(u8, msg) catch "", .owned = true };
        p.stop_requested = true;
    }

    fn handleFailure(self: *Sup, p: *Proc, idx: usize, reason: ExitReason) void {
        if (idx >= self.slots.items.len) return;
        const slot = &self.slots.items[idx];
        const need_restart = slot.active and !slot.paused and slot.spec.restart.shouldRestart(reason);
        if (!need_restart) {
            const significant = slot.spec.significant;
            const live_significant = self.liveSignificantExcluding(idx);
            if (self.spec.strategy == .simple_one_for_one) {
                _ = self.slots.orderedRemove(idx);
            } else {
                slot.active = false;
                slot.paused = true;
            }
            if (significant and self.shouldTriggerAutoShutdown(live_significant)) {
                self.shutdownSelf(p);
            }
            return;
        }
        if (!self.noteRestart()) {
            self.node.log.scoped("supervisor", .err, &.{.{ .key = "reason", .value = "restart_intensity" }}, "restart limit reached for {any}", .{p.pid});
            self.escalate(p, "reached_max_restart_intensity");
            return;
        }
        _ = self.node.metrics.restarts.fetchAdd(1, .monotonic);
        switch (self.spec.strategy) {
            .one_for_one, .simple_one_for_one => {
                self.startSlot(idx) catch {
                    const synthetic = ExitReason{ .kind = .crash };
                    self.handleFailure(p, idx, synthetic);
                };
            },
            .one_for_all => {
                var j = self.slots.items.len;
                while (j > 0) {
                    j -= 1;
                    if (j == idx) continue;
                    self.stopSlot(j);
                }
                for (0..self.slots.items.len) |k| {
                    if (self.slots.items[k].active and !self.slots.items[k].paused and self.slots.items[k].pid == null) {
                        self.startSlot(k) catch {
                            const synthetic = ExitReason{ .kind = .crash };
                            self.handleFailure(p, k, synthetic);
                            return;
                        };
                    }
                }
            },
            .rest_for_one => {
                var j = self.slots.items.len;
                while (j > idx + 1) {
                    j -= 1;
                    self.stopSlot(j);
                }
                self.startSlot(idx) catch {
                    const synthetic = ExitReason{ .kind = .crash };
                    self.handleFailure(p, idx, synthetic);
                    return;
                };
                for (idx + 1..self.slots.items.len) |k| {
                    if (self.slots.items[k].active and !self.slots.items[k].paused and self.slots.items[k].pid == null) {
                        self.startSlot(k) catch {
                            const synthetic = ExitReason{ .kind = .crash };
                            self.handleFailure(p, k, synthetic);
                            return;
                        };
                    }
                }
            },
        }
    }

    fn onDown(self: *Sup, p: *Proc, from: Pid, ref: Ref, reason: ExitReason) void {
        if (self.stopping) return;
        var idx: ?usize = null;
        for (self.slots.items, 0..) |slot, i| {
            if (slot.pid) |sp| {
                if (sp.eql(from) and slot.mon_ref == ref) {
                    idx = i;
                    break;
                }
            }
        }
        const i = idx orelse return;
        if (reason.isAbnormal()) self.node.log.scoped("supervisor", .err, &.{.{ .key = "reason", .value = reason.kind.name() }}, "child {any} exited under {any}", .{ from, p.pid });
        self.slots.items[i].pid = null;
        self.slots.items[i].mon_ref = 0;
        self.handleFailure(p, i, reason);
    }

    fn replyError(self: *Sup, p: *Proc, env: *types.Envelope, name: []const u8) void {
        _ = self;
        _ = p.node.sendReply(env.from, env.ref, Reply{ .error_name = name });
    }

    fn onCall(self: *Sup, p: *Proc, env: *types.Envelope) void {
        var arena_state = std.heap.ArenaAllocator.init(self.alloc);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        const req = runtime.decodePayload(Request, arena, &env.payload) catch return;
        switch (req) {
            .which_children => {
                var list: std.ArrayList(ChildInfo) = .empty;
                for (self.slots.items) |slot| {
                    list.append(arena, .{
                        .id = slot.spec.id,
                        .pid = slot.pid,
                        .restart = slot.spec.restart,
                        .active = slot.active,
                        .significant = slot.spec.significant,
                        .dynamic = slot.dynamic,
                        .shutdown_ms = slot.spec.shutdown_ms,
                    }) catch return;
                }
                const slice = list.toOwnedSlice(arena) catch return;
                _ = p.node.sendReply(env.from, env.ref, Reply{ .children = slice });
            },
            .count_children => {
                var active: u32 = 0;
                var sups: u32 = 0;
                var workers: u32 = 0;
                for (self.slots.items) |slot| {
                    if (slot.pid != null) active += 1;
                    switch (slot.spec.kind) {
                        .supervisor => sups += 1,
                        .worker => workers += 1,
                    }
                }
                _ = p.node.sendReply(env.from, env.ref, Reply{ .count = .{
                    .specs = @intCast(self.slots.items.len),
                    .active = active,
                    .supervisors = sups,
                    .workers = workers,
                } });
            },
            .start_child => {
                if (self.spec.strategy != .simple_one_for_one) {
                    self.replyError(p, env, "not_simple_one_for_one");
                    return;
                }
                const tpl = self.spec.children[0];
                const cpid = tpl.start_fn(self.node, tpl.args) catch |err| {
                    self.replyError(p, env, @errorName(err));
                    return;
                };
                const mref = self.node.monitor(self.pid, cpid);
                self.slots.append(self.alloc, .{
                    .spec = tpl,
                    .pid = cpid,
                    .mon_ref = mref,
                    .active = true,
                    .dynamic = false,
                    .paused = false,
                }) catch {
                    self.node.demonitor(mref);
                    self.node.kill(cpid);
                    _ = runtime.waitDead(self.node, cpid, 1000);
                    self.replyError(p, env, "OutOfMemory");
                    return;
                };
                _ = p.node.sendReply(env.from, env.ref, Reply{ .started = cpid });
            },
            .start_dynamic => |sd| {
                if (self.spec.strategy == .simple_one_for_one) {
                    self.replyError(p, env, "not_supported");
                    return;
                }
                const spec = takeHandoff(sd.token) orelse {
                    self.replyError(p, env, "not_found");
                    return;
                };
                var spec_owned = spec;
                var keep_id = false;
                defer if (!keep_id) self.alloc.free(spec_owned.id);
                if (self.findSlotById(spec_owned.id) != null) {
                    self.replyError(p, env, "already_present");
                    return;
                }
                const cpid = spec_owned.start_fn(self.node, spec_owned.args) catch |err| {
                    const name = if (err == error.OutOfMemory) "OutOfMemory" else @errorName(err);
                    self.replyError(p, env, name);
                    return;
                };
                const mref = self.node.monitor(self.pid, cpid);
                self.slots.append(self.alloc, .{
                    .spec = spec_owned,
                    .pid = cpid,
                    .mon_ref = mref,
                    .active = true,
                    .dynamic = true,
                    .paused = false,
                }) catch {
                    self.node.demonitor(mref);
                    self.node.kill(cpid);
                    _ = runtime.waitDead(self.node, cpid, 1000);
                    self.replyError(p, env, "OutOfMemory");
                    return;
                };
                keep_id = true;
                _ = p.node.sendReply(env.from, env.ref, Reply{ .started = cpid });
            },
            .terminate_child => |tc| {
                var found_idx: ?usize = null;
                for (self.slots.items, 0..) |slot, i| {
                    if (slot.pid) |sp| {
                        if (sp.eql(tc.pid)) {
                            found_idx = i;
                            break;
                        }
                    }
                }
                const idx = found_idx orelse {
                    self.replyError(p, env, "not_found");
                    return;
                };
                const was_sofo = self.spec.strategy == .simple_one_for_one;
                const significant = self.slots.items[idx].spec.significant;
                self.slots.items[idx].active = false;
                self.slots.items[idx].paused = true;
                self.stopSlot(idx);
                if (was_sofo) {
                    const removed = self.slots.orderedRemove(idx);
                    if (removed.dynamic) self.alloc.free(removed.spec.id);
                }
                _ = p.node.sendReply(env.from, env.ref, Reply{ .ok = {} });
                if (!self.stopping and self.shouldAutoShutdownAfterTermination(significant)) {
                    self.shutdownSelf(p);
                }
            },
            .terminate_child_by_id => |tc| {
                if (self.spec.strategy == .simple_one_for_one) {
                    self.replyError(p, env, "not_supported");
                    return;
                }
                const idx = self.findSlotById(tc.id) orelse {
                    self.replyError(p, env, "not_found");
                    return;
                };
                if (self.slots.items[idx].pid == null) {
                    self.replyError(p, env, "not_found");
                    return;
                }
                const significant = self.slots.items[idx].spec.significant;
                self.slots.items[idx].active = false;
                self.slots.items[idx].paused = true;
                self.stopSlot(idx);
                _ = p.node.sendReply(env.from, env.ref, Reply{ .ok = {} });
                if (!self.stopping and self.shouldAutoShutdownAfterTermination(significant)) {
                    self.shutdownSelf(p);
                }
            },
            .restart_child => |rc| {
                if (self.spec.strategy == .simple_one_for_one) {
                    self.replyError(p, env, "not_supported");
                    return;
                }
                const idx = self.findSlotById(rc.id) orelse {
                    self.replyError(p, env, "not_found");
                    return;
                };
                const slot = &self.slots.items[idx];
                if (slot.pid != null or (slot.active and !slot.paused)) {
                    self.replyError(p, env, "running");
                    return;
                }
                self.startSlot(idx) catch |err| {
                    const name = if (err == error.OutOfMemory) "OutOfMemory" else @errorName(err);
                    self.replyError(p, env, name);
                    return;
                };
                _ = p.node.sendReply(env.from, env.ref, Reply{ .started = self.slots.items[idx].pid.? });
            },
            .delete_child => |dc| {
                if (self.spec.strategy == .simple_one_for_one) {
                    self.replyError(p, env, "not_supported");
                    return;
                }
                const idx = self.findSlotById(dc.id) orelse {
                    self.replyError(p, env, "not_found");
                    return;
                };
                const slot = self.slots.items[idx];
                if (slot.pid != null or slot.active) {
                    self.replyError(p, env, "running");
                    return;
                }
                const removed = self.slots.orderedRemove(idx);
                if (removed.dynamic) self.alloc.free(removed.spec.id);
                _ = p.node.sendReply(env.from, env.ref, Reply{ .ok = {} });
            },
        }
    }

    // ---- runtime.Behavior vtable ------------------------------------------

    fn initFn(ctx: *anyopaque, p: *Proc) anyerror!void {
        const self: *Sup = @ptrCast(@alignCast(ctx));
        self.pid = p.pid;
        if (self.spec.strategy == .simple_one_for_one) return;
        try self.slots.ensureTotalCapacity(self.alloc, self.spec.children.len);
        for (self.spec.children) |cs| {
            const cpid = cs.start_fn(self.node, cs.args) catch |err| {
                self.terminateAll();
                return err;
            };
            const mref = self.node.monitor(p.pid, cpid);
            self.slots.appendAssumeCapacity(.{
                .spec = cs,
                .pid = cpid,
                .mon_ref = mref,
                .active = true,
                .dynamic = false,
                .paused = false,
            });
        }
    }

    fn sysGetStateFn(ctx: *anyopaque, alloc: Allocator) anyerror![]u8 {
        const self: *Sup = @ptrCast(@alignCast(ctx));
        var children: std.ArrayList(ChildSnapshot) = .empty;
        for (self.slots.items) |slot| {
            try children.append(alloc, .{
                .id = slot.spec.id,
                .kind = @tagName(slot.spec.kind),
                .restart = @tagName(slot.spec.restart),
                .shutdown_ms = slot.spec.shutdown_ms,
                .significant = slot.spec.significant,
                .dynamic = slot.dynamic,
                .paused = slot.paused,
                .pid = slot.pid orelse Pid.zero,
            });
        }
        const snap = StateSnapshot{
            .strategy = @tagName(self.spec.strategy),
            .max_restarts = self.spec.max_restarts,
            .max_seconds = self.spec.max_seconds,
            .auto_shutdown = self.spec.auto_shutdown.name(),
            .children = children.items,
        };
        return edf.encode(alloc, snap);
    }

    fn sysStateNameFn(_: *anyopaque) []const u8 {
        return "supervisor";
    }

    fn handleSystemFn(ctx: *anyopaque, p: *Proc, env: *types.Envelope) anyerror!void {
        sys.dispatch(.{
            .ctx = ctx,
            .get_state = sysGetStateFn,
            .state_name = sysStateNameFn,
        }, p, env);
    }

    fn handleFn(ctx: *anyopaque, p: *Proc, env: *types.Envelope) anyerror!void {
        const self: *Sup = @ptrCast(@alignCast(ctx));
        switch (env.kind) {
            .down => self.onDown(p, env.from, env.ref, env.reason),
            .call => self.onCall(p, env),
            else => {},
        }
    }

    fn handleExitFn(ctx: *anyopaque, p: *Proc, from: Pid, reason: ExitReason) anyerror!void {
        _ = ctx;
        _ = p;
        _ = from;
        _ = reason;
    }

    fn terminateFn(ctx: *anyopaque, p: *Proc, reason: ExitReason) void {
        _ = p;
        _ = reason;
        const self: *Sup = @ptrCast(@alignCast(ctx));
        self.stopping = true;
        self.terminateAll();
    }

    fn destroyFn(ctx: *anyopaque, alloc: Allocator) void {
        const self: *Sup = @ptrCast(@alignCast(ctx));
        for (self.slots.items) |slot| {
            if (slot.dynamic) alloc.free(slot.spec.id);
        }
        self.slots.deinit(alloc);
        self.restarts.deinit(alloc);
        alloc.destroy(self);
    }
};

// ---------------------------------------------------------------------------
// Introspection helpers used by inspect/observer (scheduler-owned reads)
// ---------------------------------------------------------------------------

pub const ChildMeta = struct {
    id: []const u8,
    significant: bool,
    dynamic: bool,
    paused: bool,
    shutdown_ms: u64,
};

fn supFromBehavior(b: runtime.Behavior) ?*Sup {
    if (b.kind != .supervisor or !std.mem.eql(u8, b.name, "supervisor")) return null;
    return @ptrCast(@alignCast(b.ctx));
}

/// Scheduler-only lookup. Template children share an ID, so a PID change
/// cannot be correlated with a unique replacement in that strategy.
pub fn childById(b: runtime.Behavior, id: []const u8) !?Pid {
    const sup = supFromBehavior(b) orelse return error.NotSupervisor;
    if (sup.spec.strategy == .simple_one_for_one) return error.AmbiguousChild;
    var found: ?Pid = null;
    var matches: usize = 0;
    for (sup.slots.items) |slot| {
        if (!std.mem.eql(u8, slot.spec.id, id)) continue;
        matches += 1;
        if (matches > 1) return error.AmbiguousChild;
        found = slot.pid;
    }
    return found;
}

/// Metadata for a live child `child` of the supervisor behavior `b`.
pub fn childMeta(b: runtime.Behavior, child: Pid) ?ChildMeta {
    const sup = supFromBehavior(b) orelse return null;
    for (sup.slots.items) |slot| {
        if (slot.pid) |sp| {
            if (sp.eql(child)) return .{
                .id = slot.spec.id,
                .significant = slot.spec.significant,
                .dynamic = slot.dynamic,
                .paused = slot.paused,
                .shutdown_ms = slot.spec.shutdown_ms,
            };
        }
    }
    return null;
}

/// `auto_shutdown` mode name for a supervisor behavior, or null otherwise.
pub fn autoShutdownName(b: runtime.Behavior) ?[]const u8 {
    const sup = supFromBehavior(b) orelse return null;
    return sup.spec.auto_shutdown.name();
}

// ---------------------------------------------------------------------------
// Public supervisor API
// ---------------------------------------------------------------------------

fn mapError(name: []const u8) anyerror {
    if (std.mem.eql(u8, name, "already_present")) return error.AlreadyPresent;
    if (std.mem.eql(u8, name, "not_found")) return error.NotFound;
    if (std.mem.eql(u8, name, "running")) return error.Running;
    if (std.mem.eql(u8, name, "not_supported")) return error.NotSupported;
    if (std.mem.eql(u8, name, "OutOfMemory")) return error.OutOfMemory;
    return error.StartChildFailed;
}

pub fn whichChildren(sup: Pid, alloc: Allocator, timeout_ms: u32) ![]ChildInfo {
    const req: Request = .which_children;
    const reply = try runtime.call(sup, req, Reply, timeout_ms, alloc);
    switch (reply) {
        .children => |list| return list,
        else => {
            edf.deinit(Reply, alloc, reply);
            return error.BadReply;
        },
    }
}

pub fn countChildren(sup: Pid, timeout_ms: u32) !CountInfo {
    var arena_state = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena_state.deinit();
    const req: Request = .count_children;
    const reply = try runtime.call(sup, req, Reply, timeout_ms, arena_state.allocator());
    switch (reply) {
        .count => |c| return c,
        else => return error.BadReply,
    }
}

/// Start a dynamic child from a simple_one_for_one template.
pub fn startChild(node: *Node, sup: Pid, timeout_ms: u32) !Pid {
    _ = node;
    var arena_state = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena_state.deinit();
    const req: Request = .start_child;
    const reply = try runtime.call(sup, req, Reply, timeout_ms, arena_state.allocator());
    switch (reply) {
        .started => |pid| return pid,
        .error_name => |name| return mapError(name),
        else => return error.BadReply,
    }
}

/// Start a dynamic child with a full child spec. Supported under
/// `one_for_one`, `one_for_all` and `rest_for_one`; `spec.args` must remain
/// valid until the child slot is deleted or the supervisor stops.
pub fn startDynamicChild(node: *Node, sup: Pid, spec: ChildSpec, timeout_ms: u32) !Pid {
    if (sup.node != node.id) return error.NotSupported;
    const token = try registerHandoff(node.alloc, spec);
    errdefer discardHandoff(token, node.alloc);
    var arena_state = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena_state.deinit();
    const req: Request = .{ .start_dynamic = .{ .token = token } };
    const reply = try runtime.call(sup, req, Reply, timeout_ms, arena_state.allocator());
    switch (reply) {
        .started => |pid| return pid,
        .error_name => |name| return mapError(name),
        else => return error.BadReply,
    }
}

/// Stop and remove a simple_one_for_one dynamic child by pid, or stop a
/// static/dynamic child by pid. The child is dead before this returns.
pub fn terminateChild(sup: Pid, child: Pid, timeout_ms: u32) !void {
    var arena_state = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena_state.deinit();
    const reply = try runtime.call(sup, Request{ .terminate_child = .{ .pid = child } }, Reply, timeout_ms, arena_state.allocator());
    switch (reply) {
        .ok => return,
        .error_name => |name| return mapError(name),
        else => return error.BadReply,
    }
}

/// Stop a child by id, keeping its slot paused for `restartChild`/`deleteChild`.
/// The child is dead before this returns.
pub fn terminateChildById(node: *Node, sup: Pid, id: []const u8, timeout_ms: u32) !void {
    _ = node;
    var arena_state = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena_state.deinit();
    const reply = try runtime.call(sup, Request{ .terminate_child_by_id = .{ .id = id } }, Reply, timeout_ms, arena_state.allocator());
    switch (reply) {
        .ok => return,
        .error_name => |name| return mapError(name),
        else => return error.BadReply,
    }
}

/// Start a paused/undefined child from its existing spec.
pub fn restartChild(node: *Node, sup: Pid, id: []const u8, timeout_ms: u32) !Pid {
    _ = node;
    var arena_state = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena_state.deinit();
    const reply = try runtime.call(sup, Request{ .restart_child = .{ .id = id } }, Reply, timeout_ms, arena_state.allocator());
    switch (reply) {
        .started => |pid| return pid,
        .error_name => |name| return mapError(name),
        else => return error.BadReply,
    }
}

/// Delete an inactive (non-running) child slot, static or dynamic.
pub fn deleteChild(node: *Node, sup: Pid, id: []const u8, timeout_ms: u32) !void {
    _ = node;
    var arena_state = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena_state.deinit();
    const reply = try runtime.call(sup, Request{ .delete_child = .{ .id = id } }, Reply, timeout_ms, arena_state.allocator());
    switch (reply) {
        .ok => return,
        .error_name => |name| return mapError(name),
        else => return error.BadReply,
    }
}
