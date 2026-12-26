//! OTP application controller: load/start/stop applications, dependency
//! ordering, lifecycle phases/hooks, included applications, layered
//! application environment and start types.
const std = @import("std");
const types = @import("types.zig");
const edf = @import("edf.zig");
const runtime = @import("runtime.zig");
const supervisor = @import("supervisor.zig");
const sys = @import("sys.zig");
const Allocator = std.mem.Allocator;

const Node = runtime.Node;
const Pid = types.Pid;
const Proc = runtime.Proc;
const Ref = types.Ref;
const ExitReason = types.ExitReason;

pub const StartType = enum { permanent, transient, temporary };
pub const AppState = enum { loaded, starting, running, stopping };
pub const EnvSource = enum { config, runtime };

pub const EnvEntry = struct { key: []const u8, value: []const u8 };
pub const ConfigEntry = struct { app: []const u8, key: []const u8, value: []const u8 };

/// One start phase. `run` is a per-phase callback; when null, `Hooks.start_phase`
/// handles the phase. A phase with neither is a no-op bookmark.
pub const Phase = struct {
    name: []const u8,
    args: ?*const anyopaque = null,
    run: ?*const fn (node: *Node, app: *const App, args: ?*const anyopaque) anyerror!void = null,
};

/// Result of a custom application start hook. `top` is monitored by the
/// application controller and stopped on application stop.
pub const StartResult = struct {
    top: Pid,
    state: ?*anyopaque = null,
};

/// Optional lifecycle callbacks. All fields are optional; the default start
/// uses `supervisor.Sup.start(node, app.spec, .{})`.
pub const Hooks = struct {
    ctx: ?*anyopaque = null,
    start: ?*const fn (node: *Node, app: *const App, ctx: ?*anyopaque) anyerror!StartResult = null,
    prep_stop: ?*const fn (node: *Node, app: *const App, state: ?*anyopaque, ctx: ?*anyopaque) anyerror!void = null,
    stop: ?*const fn (node: *Node, app: *const App, state: ?*anyopaque, ctx: ?*anyopaque) anyerror!void = null,
    start_phase: ?*const fn (node: *Node, app: *const App, state: ?*anyopaque, phase: *const Phase, args: ?*const anyopaque, ctx: ?*anyopaque) anyerror!void = null,
};

/// Declarative application definition. `spec` is the top-level supervisor
/// started when the application starts (unless a custom `Hooks.start` is set).
/// `included` names applications started/stopped by the controller as a unit
/// with this application (sibling top supervisors rather than children in the
/// parent supervision tree).
pub const App = struct {
    name: []const u8,
    description: []const u8 = "",
    version: []const u8 = "0.1.0",
    start_type: StartType = .temporary,
    deps: []const []const u8 = &.{},
    included: []const []const u8 = &.{},
    env: []const EnvEntry = &.{},
    phases: []const Phase = &.{},
    hooks: Hooks = .{},
    spec: supervisor.Spec = .{},
};

pub const AppInfo = struct {
    name: []const u8,
    description: []const u8,
    version: []const u8,
    state: AppState,
    start_type: StartType,
    top: ?Pid,
    phases_completed: u32 = 0,
    phases_total: u32 = 0,
    included: []const []const u8 = &.{},
    included_by: ?[]const u8 = null,
    effective_env: []const EnvEntry = &.{},
};

pub const AppSnapshot = struct {
    name: []const u8,
    description: []const u8,
    version: []const u8,
    state: []const u8,
    start_type: []const u8,
    top: Pid,
    phases_completed: u32,
    phases_total: u32,
    included: []const []const u8,
    included_by: []const u8,
};

pub const StateSnapshot = struct {
    apps: []const AppSnapshot,
};

pub const Request = union(enum) {
    which_applications,
};

pub const Reply = union(enum) {
    apps: []AppInfo,
    ok,
    error_name: []const u8,
};

const AppEnv = struct {
    config: std.StringHashMapUnmanaged([]const u8) = .empty,
    runtime: std.StringHashMapUnmanaged([]const u8) = .empty,
};

const Record = struct {
    def: App,
    state: AppState = .loaded,
    top: ?Pid = null,
    mon_ref: Ref = 0,
    state_ptr: ?*anyopaque = null,
    phases_completed: u32 = 0,
    /// Name of the running application that includes this one, if any.
    included_by: ?[]const u8 = null,
    start_seq: u64 = 0,
};

const STOP_TIMEOUT_MS: u32 = 3000;

pub const Controller = struct {
    node: *Node,
    alloc: Allocator,
    pid: Pid = Pid.zero,
    mu: std.Io.Mutex = .init,
    records: std.ArrayList(Record) = .empty,
    env: std.StringHashMapUnmanaged([]const u8) = .empty,
    app_env: std.StringHashMapUnmanaged(AppEnv) = .empty,
    next_start_seq: u64 = 1,

    const vtable = runtime.Behavior.VTable{
        .init = initFn,
        .handle = handleFn,
        .handle_exit = handleExitFn,
        .terminate = terminateFn,
        .destroy = destroyFn,
        .handle_system = handleSystemFn,
    };

    fn findRecord(self: *Controller, name: []const u8) ?*Record {
        for (self.records.items) |*r| {
            if (std.mem.eql(u8, r.def.name, name)) return r;
        }
        return null;
    }

    fn initFn(ctx: *anyopaque, p: *Proc) anyerror!void {
        const self: *Controller = @ptrCast(@alignCast(ctx));
        self.pid = p.pid;
    }

    fn sysGetStateFn(ctx: *anyopaque, alloc: Allocator) anyerror![]u8 {
        const self: *Controller = @ptrCast(@alignCast(ctx));
        var apps: std.ArrayList(AppSnapshot) = .empty;
        self.mu.lockUncancelable(self.node.io);
        defer self.mu.unlock(self.node.io);
        for (self.records.items) |*r| {
            try apps.append(alloc, .{
                .name = r.def.name,
                .description = r.def.description,
                .version = r.def.version,
                .state = @tagName(r.state),
                .start_type = @tagName(r.def.start_type),
                .top = r.top orelse Pid.zero,
                .phases_completed = r.phases_completed,
                .phases_total = @intCast(r.def.phases.len),
                .included = r.def.included,
                .included_by = r.included_by orelse "",
            });
        }
        const snap = StateSnapshot{ .apps = apps.items };
        return edf.encode(alloc, snap);
    }

    fn sysStateNameFn(_: *anyopaque) []const u8 {
        return "application";
    }

    fn handleSystemFn(ctx: *anyopaque, p: *Proc, env: *types.Envelope) anyerror!void {
        sys.dispatch(.{
            .ctx = ctx,
            .get_state = sysGetStateFn,
            .state_name = sysStateNameFn,
        }, p, env);
    }

    fn handleFn(ctx: *anyopaque, p: *Proc, env: *types.Envelope) anyerror!void {
        const self: *Controller = @ptrCast(@alignCast(ctx));
        switch (env.kind) {
            .call => self.onCall(p, env),
            .down => self.onDown(env.from, env.ref, env.reason),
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
        const self: *Controller = @ptrCast(@alignCast(ctx));
        const StopSnap = struct {
            def: App,
            state_ptr: ?*anyopaque,
            top: ?Pid,
            seq: u64,
        };
        var list: std.ArrayList(StopSnap) = .empty;
        defer list.deinit(self.alloc);
        self.mu.lockUncancelable(self.node.io);
        for (self.records.items) |*r| {
            if (r.state == .running or r.state == .starting) {
                list.append(self.alloc, .{
                    .def = r.def,
                    .state_ptr = r.state_ptr,
                    .top = r.top,
                    .seq = r.start_seq,
                }) catch {};
            }
        }
        self.mu.unlock(self.node.io);
        const Less = struct {
            fn lt(_: void, a: StopSnap, b: StopSnap) bool {
                return a.seq > b.seq;
            }
        };
        // Stable block sort reserves hundreds of full App snapshots on the
        // controller fiber stack. Start sequence numbers are unique.
        std.mem.sortUnstable(StopSnap, list.items, {}, Less.lt);
        for (list.items) |*s| {
            const hooks = s.def.hooks;
            if (hooks.prep_stop) |h| {
                h(self.node, &s.def, s.state_ptr, hooks.ctx) catch |err| logHookErr(self.node, s.def.name, "prep_stop", err);
            }
            if (s.top) |top| {
                if (self.node.isAlive(top)) self.node.stop(top, ExitReason.shutdown);
            }
            if (hooks.stop) |h| {
                h(self.node, &s.def, s.state_ptr, hooks.ctx) catch |err| logHookErr(self.node, s.def.name, "stop", err);
            }
        }
        self.mu.lockUncancelable(self.node.io);
        for (self.records.items) |*r| {
            r.top = null;
            r.mon_ref = 0;
            r.state = .loaded;
            r.state_ptr = null;
            r.phases_completed = 0;
        }
        self.mu.unlock(self.node.io);
    }

    fn destroyFn(ctx: *anyopaque, alloc: Allocator) void {
        const self: *Controller = @ptrCast(@alignCast(ctx));
        self.unregisterGlobal();
        for (self.records.items) |*r| {
            if (r.included_by) |s| alloc.free(s);
            r.included_by = null;
        }
        self.records.deinit(alloc);
        freeMap(alloc, &self.env);
        var it = self.app_env.iterator();
        while (it.next()) |e| {
            alloc.free(e.key_ptr.*);
            freeMap(alloc, &e.value_ptr.*.config);
            freeMap(alloc, &e.value_ptr.*.runtime);
        }
        self.app_env.deinit(alloc);
        alloc.destroy(self);
    }

    fn unregisterGlobal(self: *Controller) void {
        ctrlSpinLock();
        defer ctrlSpinUnlock();
        if (controllers.get(self.node.id)) |c| {
            if (c == self) _ = controllers.remove(self.node.id);
        }
    }

    /// Merge defaults + config + runtime for `app_name` into a fresh owned list
    /// using `alloc`.
    fn effectiveEnvLocked(self: *Controller, rec: ?*const Record, app_name: []const u8, alloc: Allocator) ![]EnvEntry {
        var list: std.ArrayList(EnvEntry) = .empty;
        if (rec) |r| {
            for (r.def.env) |e| {
                const k = try alloc.dupe(u8, e.key);
                errdefer alloc.free(k);
                const v = try alloc.dupe(u8, e.value);
                try list.append(alloc, .{ .key = k, .value = v });
            }
        }
        if (self.app_env.getPtr(app_name)) |layer| {
            try mergeLayer(&list, alloc, &layer.config);
            try mergeLayer(&list, alloc, &layer.runtime);
        }
        return list.toOwnedSlice(alloc);
    }

    fn onCall(self: *Controller, p: *Proc, env: *types.Envelope) void {
        var arena_state = std.heap.ArenaAllocator.init(self.alloc);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        const req = runtime.decodePayload(Request, arena, &env.payload) catch return;
        switch (req) {
            .which_applications => {
                self.mu.lockUncancelable(self.node.io);
                var list: std.ArrayList(AppInfo) = .empty;
                for (self.records.items) |*r| {
                    const included = arena.alloc([]const u8, r.def.included.len) catch break;
                    for (r.def.included, 0..) |inc, i| included[i] = inc;
                    const eff = self.effectiveEnvLocked(r, r.def.name, arena) catch break;
                    list.append(arena, .{
                        .name = r.def.name,
                        .description = r.def.description,
                        .version = r.def.version,
                        .state = r.state,
                        .start_type = r.def.start_type,
                        .top = r.top,
                        .phases_completed = r.phases_completed,
                        .phases_total = @intCast(r.def.phases.len),
                        .included = included,
                        .included_by = r.included_by,
                        .effective_env = eff,
                    }) catch break;
                }
                self.mu.unlock(self.node.io);
                const slice = list.toOwnedSlice(arena) catch return;
                _ = p.node.sendReply(env.from, env.ref, Reply{ .apps = slice });
            },
        }
    }

    fn onDown(self: *Controller, from: Pid, ref: Ref, reason: ExitReason) void {
        _ = ref;
        var notify_shutdown = false;
        var crashed: ?[]const u8 = null;
        self.mu.lockUncancelable(self.node.io);
        for (self.records.items) |*r| {
            if (r.top) |top| {
                if (top.eql(from)) {
                    r.top = null;
                    r.mon_ref = 0;
                    if (r.state == .stopping) {
                        // A synchronous stop orchestrator owns finalization.
                    } else if (self.node.shutting_down.load(.acquire)) {
                        // Node shutdown: keep the record runnable so the
                        // controller terminate hook can run prep_stop/stop in
                        // reverse start order.
                    } else {
                        if (reason.isAbnormal()) crashed = r.def.name;
                        r.state = .loaded;
                        r.state_ptr = null;
                        r.phases_completed = 0;
                        if (r.included_by) |s| {
                            self.alloc.free(s);
                            r.included_by = null;
                        }
                        switch (r.def.start_type) {
                            .permanent => notify_shutdown = true,
                            .transient => if (reason.isAbnormal()) {
                                notify_shutdown = true;
                            },
                            .temporary => {},
                        }
                    }
                    break;
                }
            }
        }
        self.mu.unlock(self.node.io);

        if (crashed) |name| self.node.log.scoped("application", .err, &.{ .{ .key = "application", .value = name }, .{ .key = "reason", .value = reason.kind.name() } }, "top supervisor {any} exited", .{from});
        if (notify_shutdown) {
            self.node.log.warn("application terminated abnormally; requesting node shutdown", .{});
            self.node.shutting_down.store(true, .release);
        }
    }
};

// ---------------------------------------------------------------------------
// Global controller registry (one controller per node id)
// ---------------------------------------------------------------------------

var controllers: std.AutoHashMapUnmanaged(u32, *Controller) = .empty;
var ctrl_lock: std.atomic.Value(bool) = .init(false);

fn ctrlSpinLock() void {
    while (ctrl_lock.cmpxchgWeak(false, true, .acquire, .monotonic) != null) {
        std.atomic.spinLoopHint();
    }
}
fn ctrlSpinUnlock() void {
    ctrl_lock.store(false, .release);
}

const CTRL_NAME = "$otp_controller";

fn getOrCreateController(node: *Node) !*Controller {
    ctrlSpinLock();
    if (controllers.get(node.id)) |c| {
        ctrlSpinUnlock();
        return c;
    }
    ctrlSpinUnlock();

    const ctrl = try node.alloc.create(Controller);
    errdefer node.alloc.destroy(ctrl);
    ctrl.* = .{ .node = node, .alloc = node.alloc };
    const b = runtime.Behavior{ .ctx = @ptrCast(ctrl), .vtable = &Controller.vtable, .name = "application_controller", .kind = .application };
    const pid = node.spawn(b, .{ .name = CTRL_NAME }) catch |err| {
        node.alloc.destroy(ctrl);
        return err;
    };
    ctrl.pid = pid;
    ctrlSpinLock();
    controllers.put(std.heap.page_allocator, node.id, ctrl) catch {};
    ctrlSpinUnlock();
    return ctrl;
}

fn lookupController(node: *Node) ?*Controller {
    ctrlSpinLock();
    defer ctrlSpinUnlock();
    return controllers.get(node.id);
}

// ---------------------------------------------------------------------------
// Small helpers
// ---------------------------------------------------------------------------

fn logHookErr(node: *Node, app_name: []const u8, hook_name: []const u8, err: anyerror) void {
    node.log.err("application {s} {s} hook failed: {s}", .{ app_name, hook_name, @errorName(err) });
}

fn freeMap(alloc: Allocator, map: *std.StringHashMapUnmanaged([]const u8)) void {
    var it = map.iterator();
    while (it.next()) |e| {
        alloc.free(e.key_ptr.*);
        alloc.free(e.value_ptr.*);
    }
    map.deinit(alloc);
}

fn putMapEntry(alloc: Allocator, map: *std.StringHashMapUnmanaged([]const u8), key: []const u8, value: []const u8) !void {
    if (map.getPtr(key)) |vp| {
        const v = try alloc.dupe(u8, value);
        alloc.free(vp.*);
        vp.* = v;
        return;
    }
    const k = try alloc.dupe(u8, key);
    errdefer alloc.free(k);
    const v = try alloc.dupe(u8, value);
    errdefer alloc.free(v);
    try map.put(alloc, k, v);
}

fn getOrCreateLayerLocked(ctrl: *Controller, app: []const u8) !*AppEnv {
    if (ctrl.app_env.getPtr(app)) |p| return p;
    const app_copy = try ctrl.alloc.dupe(u8, app);
    errdefer ctrl.alloc.free(app_copy);
    try ctrl.app_env.put(ctrl.alloc, app_copy, .{});
    return ctrl.app_env.getPtr(app_copy).?;
}

fn mergeLayer(list: *std.ArrayList(EnvEntry), alloc: Allocator, map: *const std.StringHashMapUnmanaged([]const u8)) !void {
    var it = map.iterator();
    while (it.next()) |e| {
        try setListEntry(list, alloc, e.key_ptr.*, e.value_ptr.*);
    }
}

fn setListEntry(list: *std.ArrayList(EnvEntry), alloc: Allocator, key: []const u8, value: []const u8) !void {
    for (list.items) |*entry| {
        if (std.mem.eql(u8, entry.key, key)) {
            const v = try alloc.dupe(u8, value);
            alloc.free(entry.value);
            entry.value = v;
            return;
        }
    }
    const k = try alloc.dupe(u8, key);
    errdefer alloc.free(k);
    const v = try alloc.dupe(u8, value);
    errdefer alloc.free(v);
    try list.append(alloc, .{ .key = k, .value = v });
}

// ---------------------------------------------------------------------------
// Graph validation & ordering
// ---------------------------------------------------------------------------

const Graph = struct {
    defs: std.StringHashMapUnmanaged(App) = .empty,
    colors: std.StringHashMapUnmanaged(u8) = .empty,
    alloc: Allocator,

    fn init(alloc: Allocator) Graph {
        return .{ .alloc = alloc };
    }

    fn deinit(self: *Graph) void {
        self.defs.deinit(self.alloc);
        self.colors.deinit(self.alloc);
    }

    fn addDef(self: *Graph, app: App) !void {
        try self.defs.put(self.alloc, app.name, app);
    }

    fn dfs(self: *Graph, name: []const u8) anyerror!void {
        const c = self.colors.get(name) orelse 0;
        if (c == 1) return error.CircularDependency;
        if (c == 2) return;
        const app = self.defs.get(name) orelse return;
        try self.colors.put(self.alloc, name, 1);
        for (app.deps) |d| try self.dfs(d);
        for (app.included) |inc| try self.dfs(inc);
        try self.colors.put(self.alloc, name, 2);
    }
};

fn validateGraph(node: *Node, ctrl: *Controller, supplied: []const App) !void {
    var g = Graph.init(node.alloc);
    defer g.deinit();
    ctrl.mu.lockUncancelable(node.io);
    for (ctrl.records.items) |r| {
        g.addDef(r.def) catch {};
    }
    ctrl.mu.unlock(node.io);
    for (supplied) |a| try g.addDef(a);
    for (supplied) |a| try g.dfs(a.name);
}

const OrderBuilder = struct {
    alloc: Allocator,
    prereq: std.StringHashMapUnmanaged(std.ArrayList([]const u8)) = .empty,
    states: std.StringHashMapUnmanaged(u8) = .empty,
    order: std.ArrayList([]const u8) = .empty,

    fn deinit(self: *OrderBuilder) void {
        var it = self.prereq.iterator();
        while (it.next()) |e| e.value_ptr.*.deinit(self.alloc);
        self.prereq.deinit(self.alloc);
        self.states.deinit(self.alloc);
        self.order.deinit(self.alloc);
    }

    fn addEdge(self: *OrderBuilder, from: []const u8, to: []const u8) !void {
        const gop = try self.prereq.getOrPut(self.alloc, to);
        if (!gop.found_existing) gop.value_ptr.* = .empty;
        try gop.value_ptr.*.append(self.alloc, from);
    }

    fn visit(self: *OrderBuilder, name: []const u8) anyerror!void {
        const c = self.states.get(name) orelse 0;
        if (c == 1) return error.CircularDependency;
        if (c == 2) return;
        try self.states.put(self.alloc, name, 1);
        if (self.prereq.get(name)) |list| {
            for (list.items) |p| try self.visit(p);
        }
        try self.states.put(self.alloc, name, 2);
        try self.order.append(self.alloc, name);
    }
};

fn buildOrder(alloc: Allocator, apps: []const App, supplied: *const std.StringHashMapUnmanaged(usize)) !std.ArrayList([]const u8) {
    var b = OrderBuilder{ .alloc = alloc };
    defer b.deinit();
    for (apps) |a| {
        for (a.deps) |d| {
            if (supplied.contains(d)) try b.addEdge(d, a.name);
        }
        for (a.included) |inc| {
            if (supplied.contains(inc)) try b.addEdge(inc, a.name);
        }
        // Preserve declaration order among a parent's included applications.
        var i: usize = 1;
        while (i < a.included.len) : (i += 1) {
            const prev = a.included[i - 1];
            const cur = a.included[i];
            if (supplied.contains(prev) and supplied.contains(cur)) try b.addEdge(prev, cur);
        }
    }
    for (apps) |a| try b.visit(a.name);
    const result = b.order;
    b.order = .empty;
    return result;
}
/// Return caller-owned indices in startup order for a closed release graph.
/// Unlike ensureAllStarted, do not silently ignore external prerequisites.
pub fn releaseOrder(alloc: Allocator, apps: []const App) ![]usize {
    var supplied: std.StringHashMapUnmanaged(usize) = .empty;
    defer supplied.deinit(alloc);
    for (apps, 0..) |app, i| {
        if (app.name.len == 0) return error.InvalidName;
        const slot = try supplied.getOrPut(alloc, app.name);
        if (slot.found_existing) return error.DuplicateApplication;
        slot.value_ptr.* = i;
    }
    const included = try alloc.alloc(bool, apps.len);
    defer alloc.free(included);
    @memset(included, false);
    for (apps) |app| {
        for (app.deps) |dep| if (!supplied.contains(dep)) return error.MissingDependency;
        for (app.included) |inc| {
            const idx = supplied.get(inc) orelse return error.MissingDependency;
            if (included[idx]) return error.AlreadyIncluded;
            included[idx] = true;
        }
    }
    var names = try buildOrder(alloc, apps, &supplied);
    defer names.deinit(alloc);
    const indices = try alloc.alloc(usize, names.items.len);
    for (names.items, indices) |name, *idx| idx.* = supplied.get(name).?;
    return indices;
}

// ---------------------------------------------------------------------------
// Public application API
// ---------------------------------------------------------------------------

fn putEnvLocked(ctrl: *Controller, key: []const u8, value: []const u8) !void {
    try putMapEntry(ctrl.alloc, &ctrl.env, key, value);
}

/// Stop a top process, waiting up to `timeout_ms`, then brutally killing it.
fn stopTopSync(node: *Node, top: Pid, timeout_ms: u32) void {
    if (!node.isAlive(top)) return;
    node.stop(top, ExitReason.shutdown);
    var to = timeout_ms;
    if (to == 0) to = 1000;
    if (!runtime.waitDead(node, top, to)) {
        if (node.isAlive(top)) node.kill(top);
        _ = runtime.waitDead(node, top, 1000);
    }
}

fn stopInternal(node: *Node, ctrl: *Controller, name: []const u8, timeout_ms: u32, from_parent: bool) !void {
    const io = node.io;
    var def: App = undefined;
    var top: ?Pid = null;
    var mref: Ref = 0;
    var state_ptr: ?*anyopaque = null;

    ctrl.mu.lockUncancelable(io);
    const rec = ctrl.findRecord(name) orelse {
        ctrl.mu.unlock(io);
        return error.NotFound;
    };
    if (!from_parent) {
        if (rec.included_by) |owner| {
            if (ctrl.findRecord(owner)) |pr| {
                if (pr.state == .running or pr.state == .starting or pr.state == .stopping) {
                    ctrl.mu.unlock(io);
                    return error.IncludedApplication;
                }
            }
        }
    }
    if (rec.state == .loaded) {
        ctrl.mu.unlock(io);
        return error.NotRunning;
    }
    if (rec.state == .stopping) {
        ctrl.mu.unlock(io);
        return error.AppStopping;
    }
    rec.state = .stopping;
    def = rec.def;
    top = rec.top;
    mref = rec.mon_ref;
    state_ptr = rec.state_ptr;
    rec.top = null;
    rec.mon_ref = 0;
    ctrl.mu.unlock(io);

    if (mref != 0) node.demonitor(mref);

    const hooks = def.hooks;
    if (hooks.prep_stop) |h| {
        h(node, &def, state_ptr, hooks.ctx) catch |err| logHookErr(node, def.name, "prep_stop", err);
    }
    if (top) |t| stopTopSync(node, t, timeout_ms);
    if (hooks.stop) |h| {
        h(node, &def, state_ptr, hooks.ctx) catch |err| logHookErr(node, def.name, "stop", err);
    }

    var i = def.included.len;
    while (i > 0) {
        i -= 1;
        _ = stopInternal(node, ctrl, def.included[i], timeout_ms, true) catch {};
    }

    ctrl.mu.lockUncancelable(io);
    if (ctrl.findRecord(name)) |r| {
        r.state = .loaded;
        r.top = null;
        r.mon_ref = 0;
        r.state_ptr = null;
        r.phases_completed = 0;
        if (r.included_by) |s| {
            ctrl.alloc.free(s);
            r.included_by = null;
        }
    }
    ctrl.mu.unlock(io);
    node.log.info("application {s} stopped", .{name});
}

fn stopStartedIncluded(node: *Node, ctrl: *Controller, names: []const []const u8) void {
    var i = names.len;
    while (i > 0) {
        i -= 1;
        _ = stopInternal(node, ctrl, names[i], STOP_TIMEOUT_MS, true) catch {};
    }
}

/// Roll back a start attempt after the top process was created (phase or
/// included-ownership failure): run the stop sequence and return to `.loaded`.
fn rollbackFull(
    node: *Node,
    ctrl: *Controller,
    app: App,
    top: ?Pid,
    state_ptr: ?*anyopaque,
    mref: Ref,
    started_included: []const []const u8,
) void {
    const io = node.io;
    ctrl.mu.lockUncancelable(io);
    if (ctrl.findRecord(app.name)) |r| {
        r.state = .stopping;
        r.top = null;
        r.mon_ref = 0;
    }
    ctrl.mu.unlock(io);

    if (mref != 0) node.demonitor(mref);
    const hooks = app.hooks;
    if (hooks.prep_stop) |h| {
        h(node, &app, state_ptr, hooks.ctx) catch |err| logHookErr(node, app.name, "prep_stop", err);
    }
    if (top) |t| stopTopSync(node, t, STOP_TIMEOUT_MS);
    if (hooks.stop) |h| {
        h(node, &app, state_ptr, hooks.ctx) catch |err| logHookErr(node, app.name, "stop", err);
    }
    stopStartedIncluded(node, ctrl, started_included);

    for (app.included) |inc| {
        ctrl.mu.lockUncancelable(io);
        if (ctrl.findRecord(inc)) |ir| {
            if (ir.included_by) |owner| {
                if (std.mem.eql(u8, owner, app.name)) {
                    ctrl.alloc.free(owner);
                    ir.included_by = null;
                }
            }
        }
        ctrl.mu.unlock(io);
    }

    ctrl.mu.lockUncancelable(io);
    if (ctrl.findRecord(app.name)) |r| {
        r.state = .loaded;
        r.top = null;
        r.mon_ref = 0;
        r.state_ptr = null;
        r.phases_completed = 0;
    }
    ctrl.mu.unlock(io);
}

fn startSingle(node: *Node, ctrl: *Controller, app: App) !void {
    const io = node.io;

    try validateGraph(node, ctrl, &.{app});

    ctrl.mu.lockUncancelable(io);
    for (app.deps) |dep| {
        const ok = if (ctrl.findRecord(dep)) |r| r.state == .running else false;
        if (!ok) {
            ctrl.mu.unlock(io);
            return error.DependencyNotRunning;
        }
    }
    if (ctrl.findRecord(app.name)) |r| {
        if (r.state == .running) {
            ctrl.mu.unlock(io);
            return;
        }
        if (r.state == .stopping or r.state == .starting) {
            ctrl.mu.unlock(io);
            return error.AppStopping;
        }
    }
    ctrl.mu.unlock(io);

    // Start included applications first (declaration order), using known
    // loaded definitions when they were not already started.
    var started_included: std.ArrayList([]const u8) = .empty;
    defer started_included.deinit(node.alloc);
    for (app.included) |inc| {
        ctrl.mu.lockUncancelable(io);
        var inc_state: ?AppState = null;
        var inc_def: ?App = null;
        if (ctrl.findRecord(inc)) |r| {
            inc_state = r.state;
            inc_def = r.def;
        }
        ctrl.mu.unlock(io);
        if (inc_state) |s| {
            if (s == .running) continue;
            if (s == .starting or s == .stopping) {
                stopStartedIncluded(node, ctrl, started_included.items);
                return error.AppStopping;
            }
            startSingle(node, ctrl, inc_def.?) catch |err| {
                stopStartedIncluded(node, ctrl, started_included.items);
                return err;
            };
            started_included.append(node.alloc, inc) catch |err| {
                stopStartedIncluded(node, ctrl, started_included.items);
                return err;
            };
        } else {
            stopStartedIncluded(node, ctrl, started_included.items);
            return error.DependencyNotRunning;
        }
    }

    // Transition the record to `.starting`.
    ctrl.mu.lockUncancelable(io);
    var rec: ?*Record = ctrl.findRecord(app.name);
    if (rec == null) {
        ctrl.records.append(node.alloc, .{ .def = app }) catch |err| {
            ctrl.mu.unlock(io);
            stopStartedIncluded(node, ctrl, started_included.items);
            return err;
        };
        rec = ctrl.findRecord(app.name);
    }
    const r = rec.?;
    r.def = app;
    r.state = .starting;
    r.top = null;
    r.mon_ref = 0;
    r.state_ptr = null;
    r.phases_completed = 0;
    r.start_seq = ctrl.next_start_seq;
    ctrl.next_start_seq += 1;
    ctrl.mu.unlock(io);

    // Start the top process (custom hook or default supervisor).
    var app_state: ?*anyopaque = null;
    const top: Pid = blk: {
        if (app.hooks.start) |h| {
            const res = h(node, &app, app.hooks.ctx) catch |err| {
                node.log.err("application {s} start hook failed: {s}", .{ app.name, @errorName(err) });
                ctrl.mu.lockUncancelable(io);
                if (ctrl.findRecord(app.name)) |rr| rr.state = .loaded;
                ctrl.mu.unlock(io);
                stopStartedIncluded(node, ctrl, started_included.items);
                return err;
            };
            if (res.top.id == 0) {
                ctrl.mu.lockUncancelable(io);
                if (ctrl.findRecord(app.name)) |rr| rr.state = .loaded;
                ctrl.mu.unlock(io);
                stopStartedIncluded(node, ctrl, started_included.items);
                return error.InvalidStartResult;
            }
            app_state = res.state;
            break :blk res.top;
        }
        const t = supervisor.Sup.start(node, app.spec, .{}) catch |err| {
            node.log.err("application {s} failed to start: {s}", .{ app.name, @errorName(err) });
            ctrl.mu.lockUncancelable(io);
            if (ctrl.findRecord(app.name)) |rr| rr.state = .loaded;
            ctrl.mu.unlock(io);
            stopStartedIncluded(node, ctrl, started_included.items);
            return err;
        };
        break :blk t;
    };

    const mref = node.monitor(ctrl.pid, top);
    ctrl.mu.lockUncancelable(io);
    if (ctrl.findRecord(app.name)) |rr| {
        rr.top = top;
        rr.mon_ref = mref;
        rr.state_ptr = app_state;
    }
    ctrl.mu.unlock(io);

    // Run start phases in order.
    var phase_i: usize = 0;
    while (phase_i < app.phases.len) : (phase_i += 1) {
        const phase = &app.phases[phase_i];
        var phase_err: ?anyerror = null;
        if (phase.run) |run| {
            run(node, &app, phase.args) catch |err| {
                phase_err = err;
            };
        } else if (app.hooks.start_phase) |h| {
            h(node, &app, app_state, phase, phase.args, app.hooks.ctx) catch |err| {
                phase_err = err;
            };
        }
        if (phase_err) |err| {
            node.log.err("application {s} phase {s} failed: {s}", .{ app.name, phase.name, @errorName(err) });
            rollbackFull(node, ctrl, app, top, app_state, mref, started_included.items);
            return err;
        }
        ctrl.mu.lockUncancelable(io);
        if (ctrl.findRecord(app.name)) |rr| rr.phases_completed = @intCast(phase_i + 1);
        ctrl.mu.unlock(io);
    }

    // Mark included app ownership and transition to `.running`.
    ctrl.mu.lockUncancelable(io);
    var ownership_err: ?anyerror = null;
    for (app.included) |inc| {
        if (ctrl.findRecord(inc)) |ir| {
            if (ir.included_by) |owner| {
                if (!std.mem.eql(u8, owner, app.name)) {
                    ownership_err = error.AlreadyIncluded;
                    break;
                }
            } else {
                ir.included_by = ctrl.alloc.dupe(u8, app.name) catch |err| {
                    ownership_err = err;
                    break;
                };
            }
        } else {
            ownership_err = error.DependencyNotRunning;
            break;
        }
    }
    if (ownership_err) |err| {
        ctrl.mu.unlock(io);
        rollbackFull(node, ctrl, app, top, app_state, mref, started_included.items);
        return err;
    }
    if (ctrl.findRecord(app.name)) |rr| {
        rr.state = .running;
        rr.top = top;
        rr.mon_ref = mref;
        rr.state_ptr = app_state;
        rr.phases_completed = @intCast(app.phases.len);
    }
    for (app.env) |e| putEnvLocked(ctrl, e.key, e.value) catch {};
    ctrl.mu.unlock(io);
    node.log.info("application {s} started (top {f})", .{ app.name, top });
}

/// Start `apps` in dependency order (dependencies, then included applications
/// in declaration order, then parents). Applications already running are left
/// untouched; on failure applications started by this call are rolled back.
pub fn ensureAllStarted(node: *Node, apps: []const App) !void {
    const ctrl = try getOrCreateController(node);
    if (apps.len == 0) return;

    try validateGraph(node, ctrl, apps);

    var supplied: std.StringHashMapUnmanaged(usize) = .empty;
    defer supplied.deinit(node.alloc);
    for (apps, 0..) |a, i| {
        if (!supplied.contains(a.name)) try supplied.put(node.alloc, a.name, i);
    }

    var order = try buildOrder(node.alloc, apps, &supplied);
    defer order.deinit(node.alloc);

    var started: std.ArrayList([]const u8) = .empty;
    defer started.deinit(node.alloc);

    for (order.items) |name| {
        const idx = supplied.get(name) orelse continue;
        const app = apps[idx];
        ctrl.mu.lockUncancelable(node.io);
        const cur: ?AppState = if (ctrl.findRecord(name)) |r| r.state else null;
        ctrl.mu.unlock(node.io);
        if (cur) |s| {
            if (s == .running) continue;
            if (s == .starting or s == .stopping) return error.AppStopping;
        }
        startSingle(node, ctrl, app) catch |err| {
            var i = started.items.len;
            while (i > 0) {
                i -= 1;
                _ = stopInternal(node, ctrl, started.items[i], STOP_TIMEOUT_MS, true) catch {};
            }
            return err;
        };
        started.append(node.alloc, app.name) catch |err| {
            var i = started.items.len;
            while (i > 0) {
                i -= 1;
                _ = stopInternal(node, ctrl, started.items[i], STOP_TIMEOUT_MS, true) catch {};
            }
            return err;
        };
    }
}

/// Start a single application (its dependencies must already be running;
/// included applications are started from known loaded definitions or must
/// already be running).
pub fn start(node: *Node, app: App) !void {
    const ctrl = try getOrCreateController(node);
    try startSingle(node, ctrl, app);
}

/// Stop a running application and wait until its top supervisor and included
/// applications are gone. Directly stopping an included application while its
/// parent runs returns `error.IncludedApplication`.
pub fn stop(node: *Node, name: []const u8, timeout_ms: u32) !void {
    const ctrl = lookupController(node) orelse return error.NotRunning;
    return stopInternal(node, ctrl, name, timeout_ms, false);
}

pub fn isRunning(node: *Node, name: []const u8) bool {
    const ctrl = lookupController(node) orelse return false;
    ctrl.mu.lockUncancelable(node.io);
    defer ctrl.mu.unlock(node.io);
    if (ctrl.findRecord(name)) |r| return r.state == .running;
    return false;
}

pub fn info(node: *Node, name: []const u8) ?AppInfo {
    const ctrl = lookupController(node) orelse return null;
    ctrl.mu.lockUncancelable(node.io);
    defer ctrl.mu.unlock(node.io);
    if (ctrl.findRecord(name)) |r| {
        return .{
            .name = r.def.name,
            .description = r.def.description,
            .version = r.def.version,
            .state = r.state,
            .start_type = r.def.start_type,
            .top = r.top,
            .phases_completed = r.phases_completed,
            .phases_total = @intCast(r.def.phases.len),
            .included = r.def.included,
            .included_by = r.included_by,
            .effective_env = &.{},
        };
    }
    return null;
}

pub fn whichApplications(node: *Node, alloc: Allocator) ![]AppInfo {
    const ctrl = lookupController(node) orelse return try alloc.alloc(AppInfo, 0);
    const req: Request = .which_applications;
    const reply = try runtime.call(ctrl.pid, req, Reply, 5000, alloc);
    switch (reply) {
        .apps => |list| return list,
        else => {
            edf.deinit(Reply, alloc, reply);
            return error.BadReply;
        },
    }
}

pub fn putEnv(node: *Node, key: []const u8, value: []const u8) !void {
    const ctrl = try getOrCreateController(node);
    ctrl.mu.lockUncancelable(node.io);
    defer ctrl.mu.unlock(node.io);
    try putEnvLocked(ctrl, key, value);
}

pub fn getEnv(node: *Node, key: []const u8, alloc: Allocator) ?[]u8 {
    const ctrl = lookupController(node) orelse return null;
    ctrl.mu.lockUncancelable(node.io);
    defer ctrl.mu.unlock(node.io);
    if (ctrl.env.get(key)) |v| return alloc.dupe(u8, v) catch null;
    return null;
}

/// Set an application-scoped environment value at the `.config` or `.runtime`
/// layer. Precedence is `runtime > config > App.env defaults`.
pub fn setAppEnv(node: *Node, app: []const u8, key: []const u8, value: []const u8, source: EnvSource) !void {
    const ctrl = try getOrCreateController(node);
    ctrl.mu.lockUncancelable(node.io);
    defer ctrl.mu.unlock(node.io);
    const layer = try getOrCreateLayerLocked(ctrl, app);
    switch (source) {
        .config => try putMapEntry(ctrl.alloc, &layer.config, key, value),
        .runtime => try putMapEntry(ctrl.alloc, &layer.runtime, key, value),
    }
}

/// Resolve an application-scoped environment value with layered precedence:
/// runtime override > node config > `App.env` defaults.
pub fn getAppEnv(node: *Node, app: []const u8, key: []const u8, alloc: Allocator) ?[]u8 {
    const ctrl = lookupController(node) orelse return null;
    ctrl.mu.lockUncancelable(node.io);
    defer ctrl.mu.unlock(node.io);
    if (ctrl.app_env.getPtr(app)) |layer| {
        if (layer.runtime.get(key)) |v| return alloc.dupe(u8, v) catch null;
        if (layer.config.get(key)) |v| return alloc.dupe(u8, v) catch null;
    }
    if (ctrl.findRecord(app)) |r| {
        for (r.def.env) |e| {
            if (std.mem.eql(u8, e.key, key)) return alloc.dupe(u8, e.value) catch null;
        }
    }
    return null;
}

/// Load application config entries into the `.config` layer for each app.
pub fn loadConfig(node: *Node, entries: []const ConfigEntry) !void {
    const ctrl = try getOrCreateController(node);
    ctrl.mu.lockUncancelable(node.io);
    defer ctrl.mu.unlock(node.io);
    for (entries) |e| {
        const layer = try getOrCreateLayerLocked(ctrl, e.app);
        try putMapEntry(ctrl.alloc, &layer.config, e.key, e.value);
    }
}

// ---------------------------------------------------------------------------
// Introspection
// ---------------------------------------------------------------------------

pub const Snapshot = struct {
    name: []const u8,
    description: []const u8,
    version: []const u8,
    state: AppState,
    start_type: StartType,
    top: ?Pid,
    deps: []const []const u8,
    env: []const EnvEntry,
    effective_env: []const EnvEntry,
    included: []const []const u8,
    included_by: ?[]const u8,
    phases_completed: u32,
    phases_total: u32,
    members: u32,
};

/// Copy all known application records into `alloc`. Thread-safe: reads under
/// the controller lock only.
pub fn snapshot(node: *Node, alloc: Allocator) ![]Snapshot {
    const ctrl = lookupController(node) orelse return try alloc.alloc(Snapshot, 0);
    ctrl.mu.lockUncancelable(node.io);
    defer ctrl.mu.unlock(node.io);
    var out: std.ArrayList(Snapshot) = .empty;
    errdefer out.deinit(alloc);
    for (@as([]const Record, ctrl.records.items)) |*r| {
        const deps = try alloc.alloc([]const u8, r.def.deps.len);
        for (r.def.deps, 0..) |d, i| deps[i] = try alloc.dupe(u8, d);
        const default_env = try alloc.alloc(EnvEntry, r.def.env.len);
        for (r.def.env, 0..) |e, i| default_env[i] = .{
            .key = try alloc.dupe(u8, e.key),
            .value = try alloc.dupe(u8, e.value),
        };
        const included = try alloc.alloc([]const u8, r.def.included.len);
        for (r.def.included, 0..) |inc, i| included[i] = try alloc.dupe(u8, inc);
        const effective_env = try ctrl.effectiveEnvLocked(r, r.def.name, alloc);
        const included_by: ?[]const u8 = if (r.included_by) |s| try alloc.dupe(u8, s) else null;
        try out.append(alloc, .{
            .name = try alloc.dupe(u8, r.def.name),
            .description = try alloc.dupe(u8, r.def.description),
            .version = try alloc.dupe(u8, r.def.version),
            .state = r.state,
            .start_type = r.def.start_type,
            .top = r.top,
            .deps = deps,
            .env = default_env,
            .effective_env = effective_env,
            .included = included,
            .included_by = included_by,
            .phases_completed = r.phases_completed,
            .phases_total = @intCast(r.def.phases.len),
            .members = @intCast(r.def.spec.children.len),
        });
    }
    return out.toOwnedSlice(alloc);
}
