//! Hot code loading: Erlang-style two-version module registry.
//!
//! A module version is a `ModuleVTable` of function pointers operating on
//! EDF-encoded state bytes, so new code can be loaded while old-version
//! processes keep running. `upgrade` sends a system message to every process
//! on older versions; each migrates its state through the new version's
//! `code_change` (or `Impl.migrate`) and adopts the new vtable. `purge` drops
//! old versions that no process uses.
const std = @import("std");
const types = @import("types.zig");
const edf = @import("edf.zig");
const runtime = @import("runtime.zig");
const gen_server = @import("gen_server.zig");
const Allocator = std.mem.Allocator;

const Node = runtime.Node;
const Pid = types.Pid;
const Ref = types.Ref;
const ExitReason = types.ExitReason;
const Proc = runtime.Proc;

pub const Ctx = struct {
    node: *Node,
    pid: Pid,

    pub fn alloc(self: *Ctx) Allocator {
        return self.node.alloc;
    }
    pub fn send(self: *Ctx, to: Pid, msg: anytype) bool {
        _ = self;
        return runtime.send(to, msg);
    }
    pub fn cast(self: *Ctx, to: Pid, msg: anytype) bool {
        _ = self;
        return runtime.cast(to, msg);
    }
    pub fn call(self: *Ctx, to: Pid, req: anytype, comptime R: type, timeout_ms: u32) !R {
        return runtime.call(to, req, R, timeout_ms, self.node.alloc);
    }
    pub fn whereis(self: *Ctx, target_name: []const u8) ?Pid {
        return self.node.whereis(target_name);
    }
    pub fn replyTo(self: *Ctx, to: Pid, ref: Ref, value: anytype) bool {
        return self.node.sendReply(to, ref, value);
    }
};

pub const ModuleVTable = struct {
    init: *const fn (ctx: *Ctx, old_state: ?[]const u8, args: []const u8) anyerror![]u8,
    call: *const fn (ctx: *Ctx, state: *[]u8, req: []const u8, from: Pid, ref: Ref, reply_out: *?[]u8, stop_out: *?ExitReason) anyerror!void,
    cast: *const fn (ctx: *Ctx, state: *[]u8, msg: []const u8, from: Pid, stop_out: *?ExitReason) anyerror!void,
    info: *const fn (ctx: *Ctx, state: *[]u8, msg: []const u8, from: Pid, stop_out: *?ExitReason) anyerror!void,
    code_change: ?*const fn (alloc: Allocator, old_vsn: u64, old_state: []const u8) anyerror![]u8 = null,
    terminate: ?*const fn (ctx: *Ctx, state: []const u8, reason: ExitReason) void = null,
};

/// A trusted host adapter resolves an allowlisted module identity. Each
/// successful acquisition transfers one independent lease, even on a cache hit.
pub const Loader = struct {
    context: *anyopaque,
    acquire: *const fn (*anyopaque, []const u8, u64) anyerror!LoadedModule,
};

/// The host keeps the vtable and its code alive until release. The release
/// trampoline itself must live in the host, not the image being unloaded.
pub const LoadedModule = struct {
    name: []const u8,
    vsn: u64,
    vt: *const ModuleVTable,
    handle: *anyopaque,
    release: *const fn (*anyopaque) void,
};

const Lease = struct {
    handle: *anyopaque,
    release: *const fn (*anyopaque) void,
};

pub const Version = struct {
    vsn: u64,
    vt: *const ModuleVTable,
    pids: std.ArrayList(Pid) = .empty,
    starting: usize = 0,
    lease: ?Lease = null,

    fn deinit(self: *Version, alloc: Allocator) void {
        self.pids.deinit(alloc);
        if (self.lease) |lease| lease.release(lease.handle);
    }

    fn remove(self: *Version, pid: Pid) void {
        for (self.pids.items, 0..) |id, i| {
            if (id.eql(pid)) {
                _ = self.pids.swapRemove(i);
                return;
            }
        }
        unreachable;
    }
};

const Upgrade = struct {
    ref: Ref,
    started: std.Io.Timestamp,
    limit_ns: i96,
    migrated: usize = 0,
    failure: ?anyerror = null,

    fn expired(self: Upgrade, io: std.Io) bool {
        return self.started.durationTo(std.Io.Timestamp.now(io, .awake)).nanoseconds >= self.limit_ns;
    }
};

pub const Entry = struct {
    name: []const u8,
    versions: std.ArrayList(Version) = .empty,
    active: ?Upgrade = null,

    fn version(self: *Entry, vsn: u64) *Version {
        for (self.versions.items) |*v| if (v.vsn == vsn) return v;
        unreachable;
    }
};

pub const Registry = struct {
    alloc: Allocator,
    io: std.Io,
    mu: std.Io.Mutex = .init,
    entries: std.ArrayList(Entry) = .empty,

    pub fn init(alloc: Allocator, io: std.Io) Registry {
        return .{ .alloc = alloc, .io = io };
    }

    pub fn deinit(self: *Registry) void {
        for (self.entries.items) |*e| {
            for (e.versions.items) |*v| v.deinit(self.alloc);
            e.versions.deinit(self.alloc);
            self.alloc.free(e.name);
        }
        self.entries.deinit(self.alloc);
    }

    fn find(self: *Registry, name: []const u8) ?*Entry {
        for (self.entries.items) |*e| {
            if (std.mem.eql(u8, e.name, name)) return e;
        }
        return null;
    }

    pub fn load(self: *Registry, name: []const u8, vsn: u64, vt: *const ModuleVTable) !void {
        _ = try self.install(name, vsn, vt, null);
    }

    /// Acquire outside the mutex. A concurrent installation may win; in that
    /// case return the spare lease after install has released the mutex.
    pub fn loadWith(self: *Registry, name: []const u8, vsn: u64, loader: Loader) !void {
        if (runtime.inScheduler()) return error.WouldBlock;
        if (name.len == 0) return error.InvalidName;
        if (vsn == 0) return error.InvalidVersion;
        const loaded = try loader.acquire(loader.context, name, vsn);
        var adopted = false;
        defer if (!adopted) loaded.release(loaded.handle);
        if (loaded.vsn != vsn or !std.mem.eql(u8, loaded.name, name)) return error.ModuleMismatch;
        adopted = try self.install(name, vsn, loaded.vt, .{ .handle = loaded.handle, .release = loaded.release });
    }

    fn install(self: *Registry, name: []const u8, vsn: u64, vt: *const ModuleVTable, lease: ?Lease) !bool {
        self.mu.lockUncancelable(self.io);
        defer self.mu.unlock(self.io);
        if (name.len == 0) return error.InvalidName;
        if (vsn == 0) return error.InvalidVersion;
        if (self.find(name)) |e| {
            const versions = e.versions.items;
            const current = versions[versions.len - 1];
            if (current.vsn == vsn and current.vt == vt and (current.lease == null) == (lease == null)) return false;
            for (versions) |v| if (v.vsn == vsn) return error.VersionConflict;
            if (versions.len == 2) return error.PurgeRequired;
            try e.versions.append(self.alloc, .{ .vsn = vsn, .vt = vt, .lease = lease });
            return true;
        }
        var entry = Entry{ .name = try self.alloc.dupe(u8, name) };
        errdefer self.alloc.free(entry.name);
        errdefer entry.versions.deinit(self.alloc);
        try entry.versions.append(self.alloc, .{ .vsn = vsn, .vt = vt, .lease = lease });
        try self.entries.append(self.alloc, entry);
        return true;
    }
};

const HotProc = struct {
    node: *Node,
    alloc: Allocator,
    pid: Pid = Pid.zero,
    module_name: []const u8,
    vsn: u64,
    vt: *const ModuleVTable,
    state: []u8 = &.{},
    start_args: []u8 = &.{},

    const vtable = runtime.Behavior.VTable{
        .init = initFn,
        .handle = handleFn,
        .handle_exit = handleExitFn,
        .terminate = terminateFn,
        .destroy = destroyFn,
    };

    fn ctxOf(self: *HotProc) Ctx {
        return .{ .node = self.node, .pid = self.pid };
    }

    fn initFn(ptr: *anyopaque, p: *Proc) anyerror!void {
        const self: *HotProc = @ptrCast(@alignCast(ptr));
        self.pid = p.pid;
        var ctx = self.ctxOf();
        const args = self.start_args;
        self.start_args = &.{};
        defer self.alloc.free(args);
        self.state = try self.vt.init(&ctx, null, args);
    }

    fn handleExitFn(ptr: *anyopaque, p: *Proc, from: Pid, reason: ExitReason) anyerror!void {
        _ = ptr;
        _ = p;
        _ = from;
        _ = reason;
    }

    fn terminateFn(ptr: *anyopaque, p: *Proc, reason: ExitReason) void {
        _ = p;
        const self: *HotProc = @ptrCast(@alignCast(ptr));
        if (self.vt.terminate) |t| {
            var ctx = self.ctxOf();
            t(&ctx, self.state, reason);
        }
    }

    fn destroyFn(ptr: *anyopaque, alloc: Allocator) void {
        const self: *HotProc = @ptrCast(@alignCast(ptr));
        const reg = &self.node.modules;
        reg.mu.lockUncancelable(self.node.io);
        reg.find(self.module_name).?.version(self.vsn).remove(self.pid);
        reg.mu.unlock(self.node.io);
        if (self.state.len > 0) alloc.free(self.state);
        if (self.start_args.len > 0) alloc.free(self.start_args);
        alloc.destroy(self);
    }

    fn codeChange(self: *HotProc, ref: Ref) void {
        const reg = &self.node.modules;
        reg.mu.lockUncancelable(reg.io);
        const entry = reg.find(self.module_name).?;
        // A timed-out request must not apply to a later generation.
        if (entry.active == null or entry.active.?.ref != ref or entry.versions.items[0].vsn != self.vsn) {
            reg.mu.unlock(reg.io);
            return;
        }
        if (entry.active.?.expired(reg.io)) {
            entry.active.?.failure = error.Timeout;
            reg.mu.unlock(reg.io);
            return;
        }
        const vt = entry.versions.items[1].vt;
        reg.mu.unlock(reg.io);

        const result = if (vt.code_change) |cc|
            cc(self.alloc, self.vsn, self.state)
        else
            self.alloc.dupe(u8, self.state);

        reg.mu.lockUncancelable(reg.io);
        defer reg.mu.unlock(reg.io);
        const e = reg.find(self.module_name).?;
        const state = result catch |err| {
            if (e.active != null and e.active.?.ref == ref) e.active.?.failure = err;
            return;
        };
        if (e.active == null or e.active.?.ref != ref) {
            self.alloc.free(state);
            return;
        }
        if (e.active.?.expired(reg.io)) {
            self.alloc.free(state);
            e.active.?.failure = error.Timeout;
            return;
        }
        const current = &e.versions.items[1];
        current.pids.ensureUnusedCapacity(reg.alloc, current.starting + 1) catch |err| {
            self.alloc.free(state);
            e.active.?.failure = err;
            return;
        };
        current.pids.appendAssumeCapacity(self.pid);
        e.versions.items[0].remove(self.pid);
        self.alloc.free(self.state);
        self.state = state;
        self.vsn = current.vsn;
        self.vt = vt;
        e.active.?.migrated += 1;
    }

    fn handleFn(ptr: *anyopaque, p: *Proc, env: *types.Envelope) anyerror!void {
        const self: *HotProc = @ptrCast(@alignCast(ptr));
        self.pid = p.pid;
        var ctx = self.ctxOf();
        const payload_bytes: []const u8 = switch (env.payload) {
            .none => "",
            .bytes => |b| b,
        };
        switch (env.kind) {
            .call => {
                var reply_out: ?[]u8 = null;
                var stop_out: ?ExitReason = null;
                try self.vt.call(&ctx, &self.state, payload_bytes, env.from, env.ref, &reply_out, &stop_out);
                if (reply_out) |rb| {
                    if (!p.node.sendReplyBytes(env.from, env.ref, rb)) self.alloc.free(rb);
                }
                if (stop_out) |sr| self.applyStop(p, sr);
            },
            .cast => {
                var stop_out: ?ExitReason = null;
                try self.vt.cast(&ctx, &self.state, payload_bytes, env.from, &stop_out);
                if (stop_out) |sr| self.applyStop(p, sr);
            },
            .send => {
                var stop_out: ?ExitReason = null;
                try self.vt.info(&ctx, &self.state, payload_bytes, env.from, &stop_out);
                if (stop_out) |sr| self.applyStop(p, sr);
            },
            .system => self.codeChange(env.ref),
            else => {},
        }
    }

    fn applyStop(self: *HotProc, p: *Proc, reason: ExitReason) void {
        p.stop_reason.deinit(self.alloc);
        p.stop_reason = reason.dupe(self.alloc) catch reason;
        p.stop_requested = true;
    }
};

/// Register a new module version (becomes the current version).
pub fn load(node: *Node, name: []const u8, vsn: u64, vt: *const ModuleVTable) !void {
    return node.modules.load(name, vsn, vt);
}

/// Install a host-provided module locally. Never accepts a path from the wire.
pub fn loadWith(node: *Node, name: []const u8, vsn: u64, loader: Loader) !void {
    if (node.shutting_down.load(.acquire)) return error.ShuttingDown;
    return node.modules.loadWith(name, vsn, loader);
}

/// Spawn a process running the current version of module `name`.
pub fn start(node: *Node, name: []const u8, args: anytype, opts: runtime.SpawnOptions) !Pid {
    const args_bytes = try edf.encode(node.alloc, args);
    errdefer node.alloc.free(args_bytes);
    const reg = &node.modules;
    reg.mu.lockUncancelable(node.io);
    const entry = reg.find(name) orelse {
        reg.mu.unlock(reg.io);
        return error.ModuleNotLoaded;
    };
    const cur = &entry.versions.items[entry.versions.items.len - 1];
    cur.pids.ensureUnusedCapacity(reg.alloc, cur.starting + 1) catch |err| {
        reg.mu.unlock(reg.io);
        return err;
    };
    cur.starting += 1;
    const module_name = entry.name;
    const vsn = cur.vsn;
    const vt = cur.vt;
    reg.mu.unlock(reg.io);
    errdefer {
        reg.mu.lockUncancelable(reg.io);
        reg.find(module_name).?.version(vsn).starting -= 1;
        reg.mu.unlock(reg.io);
    }
    const self = try node.alloc.create(HotProc);
    errdefer node.alloc.destroy(self);
    self.* = .{ .node = node, .alloc = node.alloc, .module_name = module_name, .vsn = vsn, .vt = vt, .start_args = args_bytes };
    // Publish the PID before the fiber can initialize or exit.
    const Spawn = struct {
        proc: *HotProc,
        options: runtime.SpawnOptions,
        result: anyerror!Pid = undefined,
        fn run(n: *Node, raw: *anyopaque) void {
            const req: *@This() = @ptrCast(@alignCast(raw));
            const proc = req.proc;
            req.result = n.spawn(.{ .ctx = proc, .vtable = &HotProc.vtable, .name = proc.module_name, .kind = .actor }, req.options);
            const pid = req.result catch return;
            proc.pid = pid;
            const registry = &n.modules;
            registry.mu.lockUncancelable(registry.io);
            defer registry.mu.unlock(registry.io);
            const v = registry.find(proc.module_name).?.version(proc.vsn);
            v.starting -= 1;
            v.pids.appendAssumeCapacity(pid);
        }
    };
    var req = Spawn{ .proc = self, .options = opts };
    node.runOnScheduler(Spawn.run, &req);
    return req.result;
}

pub fn call(node: *Node, to: Pid, req: anytype, comptime ReplyT: type, timeout_ms: u32, alloc: Allocator) !ReplyT {
    _ = node;
    return runtime.call(to, req, ReplyT, timeout_ms, alloc);
}

pub fn cast(node: *Node, to: Pid, msg: anytype) bool {
    _ = node;
    return runtime.cast(to, msg);
}

pub fn send(node: *Node, to: Pid, msg: anytype) bool {
    _ = node;
    return runtime.send(to, msg);
}

/// Per-actor migration, not a transaction across actors. Retry after failure
/// to migrate remaining old actors. Never block a scheduler waiting on itself.
pub fn upgrade(node: *Node, name: []const u8) !usize {
    return upgradeTimeout(node, name, 2000);
}

pub fn upgradeTimeout(node: *Node, name: []const u8, timeout_ms: u32) !usize {
    if (runtime.inScheduler()) return error.WouldBlock;
    const reg = &node.modules;
    const request = Upgrade{ .ref = node.newRef(), .started = std.Io.Timestamp.now(node.io, .awake), .limit_ns = @as(i96, timeout_ms) * std.time.ns_per_ms };
    const targets = blk: {
        reg.mu.lockUncancelable(reg.io);
        defer reg.mu.unlock(reg.io);
        const e = reg.find(name) orelse return error.ModuleNotLoaded;
        if (e.versions.items.len == 1) return 0;
        const old = e.versions.items[0];
        if (e.active != null or old.starting != 0) return error.ModuleBusy;
        if (old.pids.items.len == 0) return 0;
        const ids = try reg.alloc.dupe(Pid, old.pids.items);
        e.active = request;
        break :blk ids;
    };
    defer reg.alloc.free(targets);
    defer {
        reg.mu.lockUncancelable(reg.io);
        reg.find(name).?.active = null;
        reg.mu.unlock(reg.io);
    }
    for (targets) |pid| {
        if (request.expired(node.io)) return error.Timeout;
        if (!node.enqueue(pid, .{ .kind = .system, .to = pid, .from = Pid.zero, .ref = request.ref })) return error.DeliveryFailed;
    }
    while (true) {
        {
            reg.mu.lockUncancelable(reg.io);
            defer reg.mu.unlock(reg.io);
            const e = reg.find(name).?;
            const progress = e.active.?;
            if (progress.failure) |err| return err;
            if (progress.migrated == targets.len) return targets.len;
            if (e.versions.items[0].pids.items.len + progress.migrated < targets.len) return error.ProcessExited;
        }
        if (request.expired(node.io)) return error.Timeout;
        std.Io.sleep(node.io, .fromMilliseconds(1), .awake) catch {};
    }
}

/// Only retire an unreferenced old version. Never kill an actor or drop current.
pub fn softPurge(node: *Node, name: []const u8) !bool {
    const reg = &node.modules;
    reg.mu.lockUncancelable(reg.io);
    var retired = blk: {
        defer reg.mu.unlock(reg.io);
        const e = reg.find(name) orelse return error.ModuleNotLoaded;
        if (e.versions.items.len == 1) return false;
        const old = e.versions.items[0];
        if (e.active != null or old.starting != 0 or old.pids.items.len != 0) return error.ModuleBusy;
        if (old.lease != null and runtime.inScheduler()) return error.WouldBlock;
        break :blk e.versions.orderedRemove(0);
    };
    retired.deinit(reg.alloc);
    return true;
}

pub fn purge(node: *Node, name: []const u8) usize {
    return @intFromBool(softPurge(node, name) catch false);
}

pub const ModuleInfo = struct {
    name: []const u8,
    current_vsn: u64,
    old_vsn: u64,
    procs: u32,
    old_procs: u32 = 0,
    old_starting: usize = 0,
    upgrading: bool = false,
};

pub fn whichModules(node: *Node, alloc: Allocator) ![]ModuleInfo {
    const reg = &node.modules;
    reg.mu.lockUncancelable(node.io);
    defer reg.mu.unlock(node.io);
    var out: std.ArrayList(ModuleInfo) = .empty;
    errdefer {
        for (out.items) |m| alloc.free(m.name);
        out.deinit(alloc);
    }
    try out.ensureTotalCapacity(alloc, reg.entries.items.len);
    for (reg.entries.items) |e| {
        const cur = e.versions.items[e.versions.items.len - 1];
        const old = if (e.versions.items.len == 2) e.versions.items[0] else null;
        const old_count = if (old) |v| v.pids.items.len else 0;
        out.appendAssumeCapacity(.{
            .name = try alloc.dupe(u8, e.name),
            .current_vsn = cur.vsn,
            .old_vsn = if (old) |v| v.vsn else 0,
            .old_procs = @intCast(old_count),
            .old_starting = if (old) |v| v.starting else 0,
            .procs = @intCast(cur.pids.items.len + old_count),
            .upgrading = e.active != null,
        });
    }
    return out.toOwnedSlice(alloc);
}

/// Generate a typed module implementation over `ModuleVTable`.
///
/// `Impl` declares State/Args/Request/Msg/Reply and callbacks:
///   init(alloc, args) !State
///   handle_call(state: *State, ctx: *hotload.Ctx, req: Request) !gen_server.CallAction(Reply)
///   handle_cast(state: *State, ctx: *hotload.Ctx, msg: Msg) !gen_server.CastAction
///   handle_info(state: *State, ctx: *hotload.Ctx, from: Pid, msg: Msg) !gen_server.CastAction
///   migrate(alloc, old_vsn, old_state) !State   (optional, for code_change)
///   terminate(state: *State, reason: ExitReason) (optional)
pub fn module(comptime Impl: type) type {
    return struct {
        const State = Impl.State;
        pub const name: []const u8 = if (@hasDecl(Impl, "name")) Impl.name else @typeName(Impl);
        const Request = if (@hasDecl(Impl, "Request")) Impl.Request else void;
        const Msg = if (@hasDecl(Impl, "Msg")) Impl.Msg else void;
        const Reply = if (@hasDecl(Impl, "Reply")) Impl.Reply else void;
        const Args = if (@hasDecl(Impl, "Args")) Impl.Args else void;

        pub const vtable: ModuleVTable = .{
            .init = initThunk,
            .call = callThunk,
            .cast = castThunk,
            .info = infoThunk,
            .code_change = codeChangeThunk,
            .terminate = terminateThunk,
        };

        fn decodeInto(comptime T: type, arena: Allocator, bytes: []const u8) !T {
            if (T == void) return {};
            return edf.decode(T, arena, bytes);
        }

        fn initThunk(ctx: *Ctx, old_state: ?[]const u8, args_bytes: []const u8) anyerror![]u8 {
            _ = old_state;
            var arena_state = std.heap.ArenaAllocator.init(ctx.alloc());
            defer arena_state.deinit();
            const args = try decodeInto(Args, arena_state.allocator(), args_bytes);
            const state = try Impl.init(ctx.alloc(), args);
            return edf.encode(ctx.alloc(), state);
        }

        fn callThunk(ctx: *Ctx, state_bytes: *[]u8, req_bytes: []const u8, from: Pid, ref: Ref, reply_out: *?[]u8, stop_out: *?ExitReason) anyerror!void {
            _ = from;
            _ = ref;
            var arena_state = std.heap.ArenaAllocator.init(ctx.alloc());
            defer arena_state.deinit();
            const arena = arena_state.allocator();
            var state = try edf.decode(State, arena, state_bytes.*);
            const req = try decodeInto(Request, arena, req_bytes);
            const action = try Impl.handle_call(&state, ctx, req);
            switch (action) {
                .reply => |r| reply_out.* = try edf.encode(ctx.alloc(), r),
                .noreply => {},
                .stop => |s| {
                    if (s.reply) |r| reply_out.* = try edf.encode(ctx.alloc(), r);
                    stop_out.* = s.reason;
                },
                .reply_timeout => |s| reply_out.* = try edf.encode(ctx.alloc(), s.reply),
                .noreply_timeout => {},
                .reply_continue => |r| reply_out.* = try edf.encode(ctx.alloc(), r),
                .continue_ => {},
            }
            const new_bytes = try edf.encode(ctx.alloc(), state);
            ctx.alloc().free(state_bytes.*);
            state_bytes.* = new_bytes;
        }

        fn castThunk(ctx: *Ctx, state_bytes: *[]u8, msg_bytes: []const u8, from: Pid, stop_out: *?ExitReason) anyerror!void {
            _ = from;
            if (!@hasDecl(Impl, "handle_cast") and !@hasDecl(Impl, "handle_info")) return;
            var arena_state = std.heap.ArenaAllocator.init(ctx.alloc());
            defer arena_state.deinit();
            const arena = arena_state.allocator();
            var state = try edf.decode(State, arena, state_bytes.*);
            const msg = try decodeInto(Msg, arena, msg_bytes);
            const action = if (@hasDecl(Impl, "handle_cast"))
                try Impl.handle_cast(&state, ctx, msg)
            else
                try Impl.handle_info(&state, ctx, Pid.zero, msg);
            switch (action) {
                .ok => {},
                .stop => |r| stop_out.* = r,
                .timeout => {},
                .continue_ => {},
            }
            const new_bytes = try edf.encode(ctx.alloc(), state);
            ctx.alloc().free(state_bytes.*);
            state_bytes.* = new_bytes;
        }

        fn infoThunk(ctx: *Ctx, state_bytes: *[]u8, msg_bytes: []const u8, from: Pid, stop_out: *?ExitReason) anyerror!void {
            if (!@hasDecl(Impl, "handle_info")) {
                return castThunk(ctx, state_bytes, msg_bytes, from, stop_out);
            }
            var arena_state = std.heap.ArenaAllocator.init(ctx.alloc());
            defer arena_state.deinit();
            const arena = arena_state.allocator();
            var state = try edf.decode(State, arena, state_bytes.*);
            const msg = try decodeInto(Msg, arena, msg_bytes);
            const action = try Impl.handle_info(&state, ctx, from, msg);
            switch (action) {
                .ok => {},
                .stop => |r| stop_out.* = r,
                .timeout => {},
                .continue_ => {},
            }
            const new_bytes = try edf.encode(ctx.alloc(), state);
            ctx.alloc().free(state_bytes.*);
            state_bytes.* = new_bytes;
        }

        fn codeChangeThunk(alloc: Allocator, old_vsn: u64, old_state: []const u8) anyerror![]u8 {
            var arena_state = std.heap.ArenaAllocator.init(alloc);
            defer arena_state.deinit();
            const st = if (@hasDecl(Impl, "migrate"))
                try Impl.migrate(arena_state.allocator(), old_vsn, old_state)
            else
                try edf.decode(State, arena_state.allocator(), old_state);
            return edf.encode(alloc, st);
        }

        fn terminateThunk(ctx: *Ctx, state_bytes: []const u8, reason: ExitReason) void {
            if (!@hasDecl(Impl, "terminate")) return;
            var arena_state = std.heap.ArenaAllocator.init(ctx.alloc());
            defer arena_state.deinit();
            var st = edf.decode(State, arena_state.allocator(), state_bytes) catch return;
            Impl.terminate(&st, reason);
        }
    };
}

pub const max_change_targets = 256;
pub const ChangeGroup = struct {
    ids: []const Pid,
    change: runtime.Migration,
};

const ChangeTarget = struct {
    id: Pid,
    change: runtime.Migration,
    proc: *runtime.Proc = undefined,
    suspended: bool = false,
    prepared: ?runtime.Prepared = null,
};
const ChangeBatch = struct {
    targets: []ChangeTarget,
    result: anyerror!void = {},

    fn run(node: *Node, raw: *anyopaque) void {
        const batch: *ChangeBatch = @ptrCast(@alignCast(raw));
        batch.result = batch.apply(node);
    }
    fn apply(batch: *ChangeBatch, node: *Node) !void {
        if (node.shutting_down.load(.acquire)) return error.ShuttingDown;
        for (batch.targets, 0..) |*target, i| {
            const proc = node.lookupProc(target.id) orelse return error.NoProcess;
            for (batch.targets[0..i]) |*other| if (other.proc == proc) return error.DuplicateTarget;
            if (proc.behavior.vtable.prepare_change == null) return error.Unsupported;
            if (proc.behavior_version != target.change.from) return error.VersionMismatch;
            // A yielded callback may still hold pointers into live state.
            if (proc.state != .waiting_mailbox) return error.ProcessBusy;
            target.proc = proc;
            target.suspended = proc.suspended;
        }
        for (batch.targets) |target| target.proc.suspended = true;
        defer for (batch.targets) |target| {
            target.proc.suspended = target.suspended;
        };
        errdefer {
            var i = batch.targets.len;
            while (i > 0) {
                i -= 1;
                if (batch.targets[i].prepared) |candidate| candidate.finish(candidate.data, false);
            }
        }
        for (batch.targets) |*target| {
            const b = target.proc.behavior;
            target.prepared = try b.vtable.prepare_change.?(b.ctx, target.change);
        }
        for (batch.targets) |target| {
            const candidate = target.prepared.?;
            candidate.finish(candidate.data, true);
            target.proc.behavior_version = target.change.to;
        }
    }
};

/// Migrate typed behaviour state in one scheduler turn. This does not swap
/// native code or change the independently versioned EDF module registry.
/// Call from outside the scheduler. Hooks must not yield or mutate old state.
pub fn changeCode(node: *Node, ids: []const Pid, change: runtime.Migration) !void {
    return changeGroups(node, &.{.{ .ids = ids, .change = change }});
}

/// Validate every group before preparing any candidate. All targets share a
/// single commit boundary, even when groups use different version pairs.
pub fn changeGroups(node: *Node, groups: []const ChangeGroup) !void {
    if (runtime.inScheduler()) return error.WouldBlock;
    if (node.shutting_down.load(.acquire)) return error.ShuttingDown;
    var count: usize = 0;
    for (groups) |group| {
        if (group.ids.len == 0 or group.ids.len > max_change_targets - count) return error.InvalidBatch;
        const change = group.change;
        if (change.from == 0 or change.to == 0 or change.from == change.to) return error.InvalidVersion;
        count += group.ids.len;
    }
    if (count == 0) return error.InvalidBatch;
    const targets = try node.alloc.alloc(ChangeTarget, count);
    defer node.alloc.free(targets);
    var i: usize = 0;
    for (groups) |group| {
        for (group.ids) |id| {
            targets[i] = .{ .id = id, .change = group.change };
            i += 1;
        }
    }
    var batch = ChangeBatch{ .targets = targets };
    node.runOnScheduler(ChangeBatch.run, &batch);
    return batch.result;
}
