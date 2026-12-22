//! OTP application controller: load/start/stop applications, dependency
//! ordering, lifecycle state, application environment and start types.
const std = @import("std");
const types = @import("types.zig");
const edf = @import("edf.zig");
const runtime = @import("runtime.zig");
const supervisor = @import("supervisor.zig");
const Allocator = std.mem.Allocator;

const Node = runtime.Node;
const Pid = types.Pid;
const Proc = runtime.Proc;
const Ref = types.Ref;

pub const StartType = enum { permanent, transient, temporary };
pub const AppState = enum { loaded, running, stopping };

pub const EnvEntry = struct { key: []const u8, value: []const u8 };

/// Declarative application definition. `spec` is the top-level supervisor
/// started when the application starts.
pub const App = struct {
    name: []const u8,
    description: []const u8 = "",
    version: []const u8 = "0.1.0",
    start_type: StartType = .temporary,
    deps: []const []const u8 = &.{},
    env: []const EnvEntry = &.{},
    spec: supervisor.Spec = .{},
};

pub const AppInfo = struct {
    name: []const u8,
    description: []const u8,
    version: []const u8,
    state: AppState,
    start_type: StartType,
    top: ?Pid,
};

pub const Request = union(enum) {
    which_applications,
    stop: struct { name: []const u8, force: bool = false },
};

pub const Reply = union(enum) {
    apps: []AppInfo,
    ok,
    error_name: []const u8,
};

const Record = struct {
    def: App,
    state: AppState = .loaded,
    top: ?Pid = null,
    mon_ref: Ref = 0,
    // pending synchronous stop request awaiting top supervisor DOWN
    pending_stop: bool = false,
    stop_from: Pid = Pid.zero,
    stop_ref: Ref = 0,
};

pub const Controller = struct {
    node: *Node,
    alloc: Allocator,
    pid: Pid = Pid.zero,
    mu: std.Io.Mutex = .init,
    records: std.ArrayList(Record) = .empty,
    env: std.StringHashMapUnmanaged([]const u8) = .empty,

    const vtable = runtime.Behavior.VTable{
        .init = initFn,
        .handle = handleFn,
        .handle_exit = handleExitFn,
        .terminate = terminateFn,
        .destroy = destroyFn,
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

    fn handleFn(ctx: *anyopaque, p: *Proc, env: *types.Envelope) anyerror!void {
        const self: *Controller = @ptrCast(@alignCast(ctx));
        switch (env.kind) {
            .call => self.onCall(p, env),
            .down => self.onDown(env.from, env.ref, env.reason),
            else => {},
        }
    }

    fn handleExitFn(ctx: *anyopaque, p: *Proc, from: Pid, reason: types.ExitReason) anyerror!void {
        _ = ctx;
        _ = p;
        _ = from;
        _ = reason;
    }

    fn terminateFn(ctx: *anyopaque, p: *Proc, reason: types.ExitReason) void {
        _ = p;
        _ = reason;
        const self: *Controller = @ptrCast(@alignCast(ctx));
        // Stop every running application's top supervisor.
        self.mu.lockUncancelable(self.node.io);
        defer self.mu.unlock(self.node.io);
        for (self.records.items) |*r| {
            if (r.top) |top| {
                self.node.stop(top, types.ExitReason.shutdown);
                r.top = null;
                r.state = .loaded;
            }
        }
    }

    fn destroyFn(ctx: *anyopaque, alloc: Allocator) void {
        const self: *Controller = @ptrCast(@alignCast(ctx));
        self.unregisterGlobal();
        self.records.deinit(alloc);
        var it = self.env.iterator();
        while (it.next()) |e| {
            alloc.free(e.key_ptr.*);
            alloc.free(e.value_ptr.*);
        }
        self.env.deinit(alloc);
        alloc.destroy(self);
    }

    fn unregisterGlobal(self: *Controller) void {
        ctrlSpinLock();
        defer ctrlSpinUnlock();
        if (controllers.get(self.node.id)) |c| {
            if (c == self) _ = controllers.remove(self.node.id);
        }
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
                for (self.records.items) |r| {
                    list.append(arena, .{
                        .name = r.def.name,
                        .description = r.def.description,
                        .version = r.def.version,
                        .state = r.state,
                        .start_type = r.def.start_type,
                        .top = r.top,
                    }) catch break;
                }
                self.mu.unlock(self.node.io);
                const slice = list.toOwnedSlice(arena) catch return;
                _ = p.node.sendReply(env.from, env.ref, Reply{ .apps = slice });
            },
            .stop => |s| {
                self.mu.lockUncancelable(self.node.io);
                const rec = self.findRecord(s.name);
                if (rec == null) {
                    self.mu.unlock(self.node.io);
                    _ = p.node.sendReply(env.from, env.ref, Reply{ .error_name = "not_found" });
                    return;
                }
                if (rec.?.state != .running or rec.?.top == null) {
                    self.mu.unlock(self.node.io);
                    _ = p.node.sendReply(env.from, env.ref, Reply{ .error_name = "not_running" });
                    return;
                }
                rec.?.state = .stopping;
                rec.?.pending_stop = true;
                rec.?.stop_from = env.from;
                rec.?.stop_ref = env.ref;
                const top = rec.?.top.?;
                self.mu.unlock(self.node.io);
                self.node.stop(top, types.ExitReason.shutdown);
            },
        }
    }

    fn onDown(self: *Controller, from: Pid, ref: Ref, reason: types.ExitReason) void {
        _ = ref;
        var reply_to: ?Pid = null;
        var reply_ref: Ref = 0;
        var notify_shutdown = false;
        self.mu.lockUncancelable(self.node.io);
        for (self.records.items) |*r| {
            if (r.top) |top| {
                if (top.eql(from)) {
                    r.top = null;
                    r.mon_ref = 0;
                    const was_stopping = r.state == .stopping;
                    r.state = .loaded;
                    if (was_stopping and r.pending_stop) {
                        reply_to = r.stop_from;
                        reply_ref = r.stop_ref;
                        r.pending_stop = false;
                    } else if (!was_stopping) {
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

        if (reply_to) |to| _ = self.node.sendReply(to, reply_ref, Reply{ .ok = {} });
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
// Public application API
// ---------------------------------------------------------------------------

fn putEnvLocked(ctrl: *Controller, key: []const u8, value: []const u8) !void {
    const gop = try ctrl.env.getOrPut(ctrl.alloc, key);
    if (gop.found_existing) {
        const new_val = try ctrl.alloc.dupe(u8, value);
        ctrl.alloc.free(gop.value_ptr.*);
        gop.value_ptr.* = new_val;
    } else {
        const k = try ctrl.alloc.dupe(u8, key);
        errdefer ctrl.alloc.free(k);
        const v = try ctrl.alloc.dupe(u8, value);
        gop.key_ptr.* = k;
        gop.value_ptr.* = v;
    }
}

fn startApp(node: *Node, ctrl: *Controller, app: App) !void {
    const io = node.io;
    ctrl.mu.lockUncancelable(io);
    if (ctrl.findRecord(app.name)) |rec| {
        if (rec.state == .running) {
            ctrl.mu.unlock(io);
            return;
        }
        if (rec.state == .stopping) {
            ctrl.mu.unlock(io);
            return error.AppStopping;
        }
        // Loaded -> restart with the new definition.
        rec.def = app;
    } else {
        ctrl.records.append(node.alloc, .{ .def = app }) catch |err| {
            ctrl.mu.unlock(io);
            return err;
        };
    }
    ctrl.mu.unlock(io);

    // Dependencies must be running.
    for (app.deps) |dep| {
        ctrl.mu.lockUncancelable(io);
        const ok = if (ctrl.findRecord(dep)) |r| r.state == .running else false;
        ctrl.mu.unlock(io);
        if (!ok) return error.DependencyNotRunning;
    }

    const top = supervisor.Sup.start(node, app.spec, .{}) catch |err| {
        node.log.err("application {s} failed to start: {s}", .{ app.name, @errorName(err) });
        return err;
    };
    const mref = node.monitor(ctrl.pid, top);

    ctrl.mu.lockUncancelable(io);
    if (ctrl.findRecord(app.name)) |rec| {
        rec.top = top;
        rec.mon_ref = mref;
        rec.state = .running;
    }
    for (app.env) |e| putEnvLocked(ctrl, e.key, e.value) catch {};
    ctrl.mu.unlock(io);
    node.log.info("application {s} started (top {f})", .{ app.name, top });
}

/// Start `apps` in order, honouring `deps` between them. Applications already
/// running are left untouched.
pub fn ensureAllStarted(node: *Node, apps: []const App) !void {
    const ctrl = try getOrCreateController(node);
    for (apps) |app| try startApp(node, ctrl, app);
}

/// Start a single application (its dependencies must already be running).
pub fn start(node: *Node, app: App) !void {
    try ensureAllStarted(node, &.{app});
}

/// Stop a running application and wait until its top supervisor is gone.
pub fn stop(node: *Node, name: []const u8, timeout_ms: u32) !void {
    const ctrl = lookupController(node) orelse return error.NotRunning;
    const req: Request = .{ .stop = .{ .name = name } };
    const reply = runtime.call(ctrl.pid, req, Reply, timeout_ms, node.alloc) catch |err| return err;
    defer edf.deinit(Reply, node.alloc, reply);
    switch (reply) {
        .ok => return,
        else => return error.SizeMismatchInline,
    }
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
    for (ctrl.records.items) |r| {
        const deps = try alloc.alloc([]const u8, r.def.deps.len);
        for (r.def.deps, 0..) |d, i| deps[i] = try alloc.dupe(u8, d);
        const env = try alloc.alloc(EnvEntry, r.def.env.len);
        for (r.def.env, 0..) |e, i| env[i] = .{
            .key = try alloc.dupe(u8, e.key),
            .value = try alloc.dupe(u8, e.value),
        };
        try out.append(alloc, .{
            .name = try alloc.dupe(u8, r.def.name),
            .description = try alloc.dupe(u8, r.def.description),
            .version = try alloc.dupe(u8, r.def.version),
            .state = r.state,
            .start_type = r.def.start_type,
            .top = r.top,
            .deps = deps,
            .env = env,
            .members = @intCast(r.def.spec.children.len),
        });
    }
    return out.toOwnedSlice(alloc);
}
