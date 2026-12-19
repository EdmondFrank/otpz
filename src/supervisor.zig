//! OTP supervisor for Zig: one_for_one / one_for_all / rest_for_one /
//! simple_one_for_one with restart intensity and child introspection.
const std = @import("std");
const types = @import("types.zig");
const edf = @import("edf.zig");
const runtime = @import("runtime.zig");
const gen_server = @import("gen_server.zig");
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

/// Declarative description of one supervised child.
pub const ChildSpec = struct {
    id: []const u8,
    restart: RestartType = .permanent,
    shutdown_ms: u64 = 5000,
    kind: ChildKind = .worker,
    start_fn: *const fn (node: *Node, args: ?*const anyopaque) anyerror!Pid,
    args: ?*const anyopaque = null,

    /// Child backed by a `gen_server.Server(Impl)`. Pass a pointer to the
    /// `Impl.Args` value (it must outlive the supervisor), or `null` when the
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
    children: []const ChildSpec = &.{},
};

pub const Request = union(enum) {
    which_children,
    count_children,
    start_child,
    terminate_child: struct { pid: Pid },
};

pub const ChildInfo = struct {
    id: []const u8,
    pid: ?Pid,
    restart: RestartType,
    active: bool,
};

pub const CountInfo = struct {
    specs: u32,
    active: u32,
    supervisors: u32,
    workers: u32,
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
    active: bool = true,
};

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
    };

    /// Start a supervisor process.
    pub fn start(node: *Node, spec: Spec, opts: runtime.SpawnOptions) !Pid {
        if (spec.strategy == .simple_one_for_one and spec.children.len != 1) return error.InvalidSpec;
        const self = try node.alloc.create(Sup);
        self.* = .{ .node = node, .alloc = node.alloc, .spec = spec };
        const b = runtime.Behavior{ .ctx = @ptrCast(self), .vtable = &vtable };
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

    fn waitDead(self: *Sup, pid: Pid, timeout_ms: u64) void {
        var waited: u64 = 0;
        while (self.node.isAlive(pid) and waited < timeout_ms) : (waited += 1) {
            std.Io.sleep(self.node.io, .fromMilliseconds(1), .awake) catch {};
        }
        if (self.node.isAlive(pid)) {
            self.node.stop(pid, ExitReason.killed);
            waited = 0;
            while (self.node.isAlive(pid) and waited < 200) : (waited += 1) {
                std.Io.sleep(self.node.io, .fromMilliseconds(1), .awake) catch {};
            }
        }
    }

    fn stopSlot(self: *Sup, idx: usize) void {
        const slot = &self.slots.items[idx];
        if (slot.pid) |cp| {
            if (slot.mon_ref != 0) self.node.demonitor(slot.mon_ref);
            slot.mon_ref = 0;
            slot.pid = null;
            self.node.stop(cp, ExitReason.shutdown);
            self.waitDead(cp, slot.spec.shutdown_ms);
        }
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
    }

    fn escalate(self: *Sup, p: *Proc, msg: []const u8) void {
        self.stopping = true;
        self.terminateAll();
        p.stop_reason.deinit(self.alloc);
        p.stop_reason = .{ .kind = .shutdown_reason, .msg = self.alloc.dupe(u8, msg) catch "", .owned = true };
        p.stop_requested = true;
    }

    fn handleFailure(self: *Sup, p: *Proc, idx: usize, from: Pid, reason: ExitReason) void {
        const spec = self.slots.items[idx].spec;
        const need = spec.restart.shouldRestart(reason) and self.slots.items[idx].active;
        if (!need) {
            if (self.spec.strategy == .simple_one_for_one) {
                _ = self.slots.orderedRemove(idx);
            }
            return;
        }
        if (!self.noteRestart()) {
            self.escalate(p, "reached_max_restart_intensity");
            return;
        }
        _ = self.node.metrics.restarts.fetchAdd(1, .monotonic);
        switch (self.spec.strategy) {
            .one_for_one, .simple_one_for_one => {
                self.startSlot(idx) catch {
                    const synthetic = ExitReason{ .kind = .crash };
                    self.handleFailure(p, idx, from, synthetic);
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
                    if (self.slots.items[k].active and self.slots.items[k].pid == null) {
                        self.startSlot(k) catch {
                            const synthetic = ExitReason{ .kind = .crash };
                            self.handleFailure(p, k, from, synthetic);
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
                    self.handleFailure(p, idx, from, synthetic);
                    return;
                };
                for (idx + 1..self.slots.items.len) |k| {
                    if (self.slots.items[k].active and self.slots.items[k].pid == null) {
                        self.startSlot(k) catch {
                            const synthetic = ExitReason{ .kind = .crash };
                            self.handleFailure(p, k, from, synthetic);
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
        self.slots.items[i].pid = null;
        self.slots.items[i].mon_ref = 0;
        self.handleFailure(p, i, from, reason);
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
                    _ = p.node.sendReply(env.from, env.ref, Reply{ .error_name = "not_simple_one_for_one" });
                    return;
                }
                const tpl = self.spec.children[0];
                const cpid = tpl.start_fn(self.node, tpl.args) catch |err| {
                    _ = p.node.sendReply(env.from, env.ref, Reply{ .error_name = @errorName(err) });
                    return;
                };
                const mref = self.node.monitor(self.pid, cpid);
                self.slots.append(self.alloc, .{ .spec = tpl, .pid = cpid, .mon_ref = mref, .active = true }) catch {
                    _ = p.node.sendReply(env.from, env.ref, Reply{ .error_name = "OutOfMemory" });
                    return;
                };
                _ = p.node.sendReply(env.from, env.ref, Reply{ .started = cpid });
            },
            .terminate_child => |tc| {
                var found = false;
                for (self.slots.items, 0..) |*slot, i| {
                    if (slot.pid) |sp| {
                        if (sp.eql(tc.pid)) {
                            found = true;
                            const was_dynamic = self.spec.strategy == .simple_one_for_one;
                            if (slot.mon_ref != 0) self.node.demonitor(slot.mon_ref);
                            slot.mon_ref = 0;
                            slot.pid = null;
                            slot.active = false;
                            self.node.stop(sp, ExitReason.shutdown);
                            if (was_dynamic) {
                                _ = self.slots.orderedRemove(i);
                            }
                            break;
                        }
                    }
                }
                if (found) {
                    _ = p.node.sendReply(env.from, env.ref, Reply{ .ok = {} });
                } else {
                    _ = p.node.sendReply(env.from, env.ref, Reply{ .error_name = "not_found" });
                }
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
            self.slots.appendAssumeCapacity(.{ .spec = cs, .pid = cpid, .mon_ref = mref, .active = true });
        }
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
        self.slots.deinit(alloc);
        self.restarts.deinit(alloc);
        alloc.destroy(self);
    }
};

// ---------------------------------------------------------------------------
// Public supervisor API
// ---------------------------------------------------------------------------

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
        .error_name => |name| {
            if (std.mem.eql(u8, name, "OutOfMemory")) return error.OutOfMemory;
            return error.StartChildFailed;
        },
        else => return error.BadReply,
    }
}

pub fn terminateChild(sup: Pid, child: Pid, timeout_ms: u32) !void {
    var arena_state = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena_state.deinit();
    const reply = try runtime.call(sup, Request{ .terminate_child = .{ .pid = child } }, Reply, timeout_ms, arena_state.allocator());
    switch (reply) {
        .ok => return,
        else => return error.NotFound,
    }
}
