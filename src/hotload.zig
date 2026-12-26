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

pub const Version = struct {
    vsn: u64,
    vt: *const ModuleVTable,
    pids: std.ArrayList(Pid) = .empty,
};

pub const Entry = struct {
    name: []const u8,
    versions: std.ArrayList(Version) = .empty,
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
            for (e.versions.items) |*v| v.pids.deinit(self.alloc);
            e.versions.deinit(self.alloc);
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
        self.mu.lockUncancelable(self.io);
        defer self.mu.unlock(self.io);
        if (self.find(name)) |e| {
            if (e.versions.items.len > 0) {
                const last = &e.versions.items[e.versions.items.len - 1];
                if (last.vsn == vsn) {
                    last.vt = vt;
                    return;
                }
            }
            try e.versions.append(self.alloc, .{ .vsn = vsn, .vt = vt });
        } else {
            var entry = Entry{ .name = name };
            errdefer entry.versions.deinit(self.alloc);
            try entry.versions.append(self.alloc, .{ .vsn = vsn, .vt = vt });
            try self.entries.append(self.alloc, entry);
        }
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
        if (reg.find(self.module_name)) |e| {
            for (e.versions.items) |*v| {
                var i: usize = 0;
                while (i < v.pids.items.len) {
                    if (v.pids.items[i].eql(self.pid)) {
                        _ = v.pids.orderedRemove(i);
                    } else i += 1;
                }
            }
        }
        reg.mu.unlock(self.node.io);
        if (self.state.len > 0) alloc.free(self.state);
        if (self.start_args.len > 0) alloc.free(self.start_args);
        alloc.destroy(self);
    }

    fn codeChange(self: *HotProc, ctx: *Ctx) anyerror!void {
        const reg = &self.node.modules;
        reg.mu.lockUncancelable(self.node.io);
        const e = reg.find(self.module_name);
        if (e == null or e.?.versions.items.len == 0) {
            reg.mu.unlock(self.node.io);
            return;
        }
        const cur = &e.?.versions.items[e.?.versions.items.len - 1];
        const new_vsn = cur.vsn;
        const new_vt = cur.vt;
        reg.mu.unlock(self.node.io);
        if (new_vsn == self.vsn) return;

        const new_state = if (new_vt.code_change) |cc|
            try cc(self.alloc, self.vsn, self.state)
        else blk: {
            const copy = try self.alloc.dupe(u8, self.state);
            break :blk copy;
        };
        self.alloc.free(self.state);
        self.state = new_state;
        const old_vsn = self.vsn;
        self.vsn = new_vsn;
        self.vt = new_vt;
        _ = ctx;

        reg.mu.lockUncancelable(self.node.io);
        if (reg.find(self.module_name)) |e2| {
            for (e2.versions.items) |*v| {
                if (v.vsn == old_vsn) {
                    var i: usize = 0;
                    while (i < v.pids.items.len) {
                        if (v.pids.items[i].eql(self.pid)) {
                            _ = v.pids.orderedRemove(i);
                        } else i += 1;
                    }
                }
                if (v.vsn == new_vsn) {
                    var present = false;
                    for (v.pids.items) |pid| {
                        if (pid.eql(self.pid)) present = true;
                    }
                    if (!present) v.pids.append(reg.alloc, self.pid) catch {};
                }
            }
        }
        reg.mu.unlock(self.node.io);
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
            .system => try self.codeChange(&ctx),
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

/// Spawn a process running the current version of module `name`.
pub fn start(node: *Node, name: []const u8, args: anytype, opts: runtime.SpawnOptions) !Pid {
    const args_bytes = try edf.encode(node.alloc, args);
    errdefer node.alloc.free(args_bytes);
    const reg = &node.modules;
    reg.mu.lockUncancelable(node.io);
    const e = reg.find(name);
    if (e == null or e.?.versions.items.len == 0) {
        reg.mu.unlock(node.io);
        return error.ModuleNotLoaded;
    }
    const cur = e.?.versions.items[e.?.versions.items.len - 1];
    const vsn = cur.vsn;
    const vt = cur.vt;
    reg.mu.unlock(node.io);

    const self = try node.alloc.create(HotProc);
    self.* = .{
        .node = node,
        .alloc = node.alloc,
        .module_name = name,
        .vsn = vsn,
        .vt = vt,
        .start_args = args_bytes,
    };
    const b = runtime.Behavior{ .ctx = @ptrCast(self), .vtable = &HotProc.vtable, .name = name, .kind = .actor };
    const pid = node.spawn(b, opts) catch |err| {
        node.alloc.free(args_bytes);
        node.alloc.destroy(self);
        return err;
    };
    self.pid = pid;
    reg.mu.lockUncancelable(node.io);
    if (reg.find(name)) |e2| {
        if (e2.versions.items.len > 0) {
            e2.versions.items[e2.versions.items.len - 1].pids.append(node.alloc, pid) catch {};
        }
    }
    reg.mu.unlock(node.io);
    return pid;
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

/// Upgrade every process running an older version of `name` to the current
/// version. Blocks until they have all processed the code change (or 2s).
pub fn upgrade(node: *Node, name: []const u8) !usize {
    const reg = &node.modules;
    var targets: std.ArrayList(Pid) = .empty;
    defer targets.deinit(node.alloc);
    reg.mu.lockUncancelable(node.io);
    const e = reg.find(name) orelse {
        reg.mu.unlock(node.io);
        return error.ModuleNotLoaded;
    };
    if (e.versions.items.len < 2) {
        reg.mu.unlock(node.io);
        return 0;
    }
    const cur_idx = e.versions.items.len - 1;
    for (e.versions.items[0..cur_idx]) |v| {
        for (v.pids.items) |pid| targets.append(node.alloc, pid) catch {};
    }
    reg.mu.unlock(node.io);

    const count = targets.items.len;
    for (targets.items) |pid| {
        _ = node.enqueue(pid, .{ .kind = .system, .to = pid, .from = Pid.zero });
    }
    var waited: usize = 0;
    while (waited < 2000) : (waited += 1) {
        reg.mu.lockUncancelable(node.io);
        var pending: usize = 0;
        if (reg.find(name)) |e2| {
            const ci = e2.versions.items.len - 1;
            if (e2.versions.items.len > 1) {
                for (e2.versions.items[0..ci]) |v| pending += v.pids.items.len;
            }
        }
        reg.mu.unlock(node.io);
        if (pending == 0) break;
        std.Io.sleep(node.io, .fromMilliseconds(1), .awake) catch {};
    }
    return count;
}

/// Remove old versions of `name` that no process is running.
pub fn purge(node: *Node, name: []const u8) usize {
    const reg = &node.modules;
    reg.mu.lockUncancelable(node.io);
    defer reg.mu.unlock(node.io);
    const e = reg.find(name) orelse return 0;
    if (e.versions.items.len <= 1) return 0;
    var removed: usize = 0;
    var i: usize = 0;
    while (i + 1 < e.versions.items.len) {
        if (e.versions.items[i].pids.items.len == 0) {
            var v = e.versions.orderedRemove(i);
            v.pids.deinit(reg.alloc);
            removed += 1;
        } else i += 1;
    }
    return removed;
}

pub const ModuleInfo = struct {
    name: []const u8,
    current_vsn: u64,
    old_vsn: u64,
    procs: u32,
};

pub fn whichModules(node: *Node, alloc: Allocator) ![]ModuleInfo {
    const reg = &node.modules;
    reg.mu.lockUncancelable(node.io);
    defer reg.mu.unlock(node.io);
    var out: std.ArrayList(ModuleInfo) = .empty;
    errdefer out.deinit(alloc);
    for (reg.entries.items) |e| {
        if (e.versions.items.len == 0) continue;
        const cur = e.versions.items[e.versions.items.len - 1];
        const old_vsn: u64 = if (e.versions.items.len >= 2) e.versions.items[e.versions.items.len - 2].vsn else 0;
        var procs: u32 = 0;
        for (e.versions.items) |v| procs += @intCast(v.pids.items.len);
        try out.append(alloc, .{ .name = try alloc.dupe(u8, e.name), .current_vsn = cur.vsn, .old_vsn = old_vsn, .procs = procs });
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
            if (@hasDecl(Impl, "migrate")) {
                const st = try Impl.migrate(alloc, old_vsn, old_state);
                return edf.encode(alloc, st);
            }
            var arena_state = std.heap.ArenaAllocator.init(alloc);
            defer arena_state.deinit();
            const st = try edf.decode(State, arena_state.allocator(), old_state);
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
const ChangeTarget = struct { proc: *runtime.Proc, suspended: bool, prepared: ?runtime.Prepared = null };
const ChangeBatch = struct {
    ids: []const Pid,
    targets: []ChangeTarget,
    change: runtime.Migration,
    result: anyerror!void = {},

    fn run(node: *Node, raw: *anyopaque) void {
        const batch: *ChangeBatch = @ptrCast(@alignCast(raw));
        batch.result = batch.apply(node);
    }
    fn apply(batch: *ChangeBatch, node: *Node) !void {
        if (node.shutting_down.load(.acquire)) return error.ShuttingDown;
        for (batch.ids, batch.targets, 0..) |id, *target, i| {
            const proc = node.lookupProc(id) orelse return error.NoProcess;
            for (batch.targets[0..i]) |other| if (other.proc == proc) return error.DuplicateTarget;
            if (proc.behavior.vtable.prepare_change == null) return error.Unsupported;
            if (proc.behavior_version != batch.change.from) return error.VersionMismatch;
            // A yielded callback may still hold pointers into live state.
            if (proc.state != .waiting_mailbox) return error.ProcessBusy;
            target.* = .{ .proc = proc, .suspended = proc.suspended };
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
            target.prepared = try b.vtable.prepare_change.?(b.ctx, batch.change);
        }
        for (batch.targets) |target| {
            const candidate = target.prepared.?;
            candidate.finish(candidate.data, true);
            target.proc.behavior_version = batch.change.to;
        }
    }
};

/// Migrate typed behaviour state in one scheduler turn. This does not swap
/// native code or change the independently versioned EDF module registry.
/// Call from outside the scheduler. Hooks must not yield or mutate old state.
pub fn changeCode(node: *Node, ids: []const Pid, change: runtime.Migration) !void {
    if (runtime.inScheduler()) return error.WouldBlock;
    if (node.shutting_down.load(.acquire)) return error.ShuttingDown;
    if (ids.len == 0 or ids.len > max_change_targets) return error.InvalidBatch;
    if (change.from == 0 or change.to == 0 or change.from == change.to) return error.InvalidVersion;
    const targets = try node.alloc.alloc(ChangeTarget, ids.len);
    defer node.alloc.free(targets);
    var batch = ChangeBatch{ .ids = ids, .targets = targets, .change = change };
    node.runOnScheduler(ChangeBatch.run, &batch);
    return batch.result;
}
