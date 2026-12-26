//! OTP `gen_server` behaviour for Zig, built on the runtime's process vtable.
//!
//! A server is described by a type `Impl` holding declarations:
//!
//!     const Counter = struct {
//!         pub const State = struct { n: i64 = 0 };
//!         pub const Request = union(enum) { add: i64, get };
//!         pub const Msg = union(enum) { reset };
//!         pub const Reply = i64;
//!         pub const Args = void;
//!         pub fn init(alloc: Allocator, args: Args) !State { ... }
//!         // Optional: `init_ctx(alloc, ctx, args) !State` receives a Context so
//!         // the process can register a name or use node facilities at start.
//!         pub fn handle_call(state: *State, ctx: *Context, from: Pid, ref: Ref, req: Request) !CallAction(Reply) { ... }
//!         pub fn handle_cast(state: *State, ctx: *Context, msg: Msg) !CastAction { ... }
//!         pub fn handle_info(state: *State, ctx: *Context, from: Pid, msg: Msg) !CastAction { ... }
//!         pub fn terminate(state: *State, reason: ExitReason) void { ... }
//!     };
//!
//! Messages are EDF-serialized on every hop. Decoded request/message values
//! live in a per-message arena that is released when the callback returns, so
//! retain data by duplicating it into `ctx.alloc()`.
const std = @import("std");
const types = @import("types.zig");
const runtime = @import("runtime.zig");
const edf = @import("edf.zig");
const sys = @import("sys.zig");
const Allocator = std.mem.Allocator;

pub const Pid = types.Pid;
pub const Ref = types.Ref;
pub const ExitReason = types.ExitReason;
pub const Envelope = types.Envelope;
const Node = runtime.Node;
const Proc = runtime.Proc;

/// Outcome of `handle_call`.
pub fn CallAction(comptime R: type) type {
    return union(enum) {
        /// Reply with a value and keep running.
        reply: R,
        /// Do not reply now; use `ctx.replyTo(from, ref, value)` later.
        noreply,
        /// Optionally reply, then stop with `reason`.
        stop: struct { reply: ?R = null, reason: ExitReason = .normal },
        /// Reply, then arm an idle timeout (`handle_timeout` runs if no
        /// message arrives within `timeout_ms`; 0 clears any existing timeout).
        reply_timeout: struct { reply: R, timeout_ms: u32 },
        /// No reply, arm an idle timeout.
        noreply_timeout: struct { timeout_ms: u32 },
        /// Reply, then invoke `handle_continue` before the next message.
        reply_continue: R,
        /// Invoke `handle_continue` before the next message (no reply).
        continue_,
    };
}

/// Outcome of `handle_cast` / `handle_info` / `handle_continue` /
/// `handle_timeout` / `handle_exit` / `handle_down`.
pub const CastAction = union(enum) {
    ok,
    stop: ExitReason,
    /// Keep running and arm an idle timeout (`timeout_ms`; 0 clears it).
    timeout: u32,
    /// Invoke `handle_continue` before the next message.
    continue_,
};

/// Context passed to every callback (valid only for the duration of the call).
pub const Context = struct {
    proc: *Proc,
    node: *Node,

    pub fn selfPid(self: *Context) Pid {
        return self.proc.pid;
    }
    pub fn alloc(self: *Context) Allocator {
        return self.node.alloc;
    }
    pub fn io(self: *Context) std.Io {
        return self.node.io;
    }
    pub fn name(self: *Context) ?[]const u8 {
        return self.proc.name;
    }
    pub fn send(self: *Context, to: Pid, msg: anytype) bool {
        _ = self;
        return runtime.send(to, msg);
    }
    pub fn cast(self: *Context, to: Pid, msg: anytype) bool {
        _ = self;
        return runtime.cast(to, msg);
    }
    pub fn sendPriority(self: *Context, to: Pid, msg: anytype, priority: runtime.MessagePriority) bool {
        _ = self;
        return runtime.sendPriority(to, msg, priority);
    }
    pub fn castPriority(self: *Context, to: Pid, msg: anytype, priority: runtime.MessagePriority) bool {
        _ = self;
        return runtime.castPriority(to, msg, priority);
    }
    pub fn callPriority(self: *Context, to: Pid, req: anytype, comptime R: type, timeout_ms: u32, priority: runtime.MessagePriority) !R {
        return runtime.callPriority(to, req, R, timeout_ms, self.node.alloc, priority);
    }
    pub fn setSendPriority(self: *Context, priority: runtime.MessagePriority) void {
        self.proc.send_priority = priority;
    }
    pub fn sendPriorityDefault(self: *Context) runtime.MessagePriority {
        return self.proc.send_priority;
    }
    /// Synchronous call. The decoded reply is allocated with `ctx.alloc()`;
    /// release owned data with `edf.deinit(ReplyT, ctx.alloc(), value)`.
    pub fn call(self: *Context, to: Pid, req: anytype, comptime R: type, timeout_ms: u32) !R {
        return runtime.call(to, req, R, timeout_ms, self.node.alloc);
    }
    pub fn replyTo(self: *Context, to: Pid, ref: Ref, value: anytype) bool {
        return self.node.sendReply(to, ref, value);
    }
    pub fn whereis(self: *Context, target_name: []const u8) ?Pid {
        return self.node.whereis(target_name);
    }
    pub fn link(self: *Context, other: Pid) void {
        self.node.link(self.proc.pid, other);
    }
    pub fn unlink(self: *Context, other: Pid) void {
        self.node.unlink(self.proc.pid, other);
    }
    pub fn monitor(self: *Context, target: Pid) Ref {
        return self.node.monitor(self.proc.pid, target);
    }
    pub fn demonitor(self: *Context, ref: Ref) void {
        self.node.demonitor(ref);
    }
    pub fn isAlive(self: *Context, pid: Pid) bool {
        _ = self;
        const n = runtime.lookupNode(pid.node) orelse return false;
        return n.isAlive(pid);
    }
    /// Request the server to stop after the current callback returns.
    pub fn stop(self: *Context, reason: ExitReason) void {
        self.proc.stop_requested = true;
        self.proc.stop_reason.deinit(self.node.alloc);
        self.proc.stop_reason = reason.dupe(self.node.alloc) catch reason;
    }
    pub fn log(self: *Context, comptime fmt: []const u8, args: anytype) void {
        self.node.log.info(fmt, args);
    }
    pub fn counter(self: *Context, metric_name: []const u8) void {
        self.node.metrics.incr(metric_name, 1);
    }
    /// Send `msg` to `to` after `after_ms` milliseconds. Returns a timer id
    /// usable with `cancelTimer`.
    pub fn sendAfter(self: *Context, to: Pid, after_ms: u64, msg: anytype) !Ref {
        return self.node.sendAfter(after_ms, .{ .pid = to }, msg);
    }
    pub fn sendAfterByName(self: *Context, timer_name: []const u8, after_ms: u64, msg: anytype) !Ref {
        return self.node.sendAfterByName(after_ms, timer_name, msg);
    }
    pub fn sendEvery(self: *Context, to: Pid, period_ms: u64, msg: anytype) !Ref {
        return self.node.sendEvery(period_ms, .{ .pid = to }, msg);
    }
    pub fn cancelTimer(self: *Context, id: Ref) bool {
        return self.node.cancelTimer(id);
    }
    pub fn startNamedTimer(self: *Context, timer_name: []const u8, interval_ms: u64, msg: anytype) !Ref {
        return self.node.startNamedTimer(timer_name, interval_ms, .{ .pid = self.proc.pid }, msg);
    }
    pub fn cancelNamedTimer(self: *Context, timer_name: []const u8) bool {
        return self.node.cancelNamedTimer(timer_name);
    }
    pub fn readNamedTimer(self: *Context, timer_name: []const u8) ?runtime.TimerInfo {
        return self.node.readNamedTimer(timer_name);
    }
};

/// Instantiate a gen_server from its declaration type `Impl`.
pub fn Server(comptime Impl: type) type {
    return struct {
        const Self = @This();
        pub const State = Impl.State;
        pub const Msg = if (@hasDecl(Impl, "Msg")) Impl.Msg else void;
        pub const Request = if (@hasDecl(Impl, "Request")) Impl.Request else void;
        pub const Reply = if (@hasDecl(Impl, "Reply")) Impl.Reply else void;
        pub const Args = if (@hasDecl(Impl, "Args")) Impl.Args else void;
        pub const EventMsg = if (@hasDecl(Impl, "EventMsg")) Impl.EventMsg else void;

        state: State = undefined,
        args: Args = undefined,
        ctx: Context = undefined,
        alloc: Allocator,
        initialized: bool = false,

        const vtable = runtime.Behavior.VTable{
            .init = initFn,
            .handle = handleFn,
            .handle_exit = handleExitFn,
            .handle_timeout = timeoutFn,
            .terminate = terminateFn,
            .destroy = destroyFn,
            .handle_system = handleSystemFn,
            .prepare_change = if (@hasDecl(Impl, "code_change")) prepareChange else null,
        };

        /// Spawn a new server process.
        pub fn spawn(node: *Node, args: Args, opts: runtime.SpawnOptions) !Pid {
            const self = try node.alloc.create(Self);
            self.* = .{ .alloc = node.alloc, .args = args };
            const b = runtime.Behavior{ .ctx = @ptrCast(self), .vtable = &vtable, .name = @typeName(Impl), .kind = .actor };
            return node.spawn(b, opts) catch |err| {
                node.alloc.destroy(self);
                return err;
            };
        }

        /// Start a server (OTP `start/2`). Registers the name from `opts.name`.
        pub fn start(node: *Node, args: Args, opts: runtime.SpawnOptions) !Pid {
            return spawn(node, args, opts);
        }

        /// Like `start`, and links the calling process to the new server when
        /// called from inside a process.
        pub fn start_link(node: *Node, args: Args, opts: runtime.SpawnOptions) !Pid {
            const pid = try spawn(node, args, opts);
            const me = runtime.currentPid(node);
            if (me.id != 0) node.link(me, pid);
            return pid;
        }

        /// OTP `gen_server:call/3`.
        pub fn call(node: *Node, to: Pid, req: Request, timeout_ms: u32) !Reply {
            return runtime.call(to, req, Reply, timeout_ms, node.alloc);
        }

        /// OTP `gen_server:cast/2`.
        pub fn cast(node: *Node, to: Pid, msg: Msg) bool {
            _ = node;
            return runtime.cast(to, msg);
        }

        /// Raw send -> `handle_info`.
        pub fn sendMsg(node: *Node, to: Pid, msg: Msg) bool {
            _ = node;
            return runtime.send(to, msg);
        }

        // ---- vtable thunks ------------------------------------------------

        fn initFn(ctx_ptr: *anyopaque, p: *Proc) anyerror!void {
            const self: *Self = @ptrCast(@alignCast(ctx_ptr));
            self.ctx = .{ .proc = p, .node = p.node };
            if (@hasDecl(Impl, "init_ctx")) {
                self.state = try Impl.init_ctx(self.alloc, &self.ctx, self.args);
            } else {
                self.state = try Impl.init(self.alloc, self.args);
            }
            self.initialized = true;
        }

        fn prepareChange(raw: *anyopaque, change: runtime.Migration) anyerror!runtime.Prepared {
            const self: *Self = @ptrCast(@alignCast(raw));
            if (!self.initialized) return error.ProcessBusy;
            const next = try Impl.code_change(self.alloc, change, @as(*const State, &self.state));
            return runtime.stageState(Impl, self.alloc, &self.state, next);
        }

        fn destroyFn(ctx_ptr: *anyopaque, alloc: Allocator) void {
            const self: *Self = @ptrCast(@alignCast(ctx_ptr));
            if (self.initialized and @hasDecl(Impl, "deinit")) Impl.deinit(&self.state, alloc);
            alloc.destroy(self);
        }

        // OTP semantics: terminate/2 is not called when init/1 failed, and the
        // state is undefined in that case, so neither may touch it.
        fn terminateFn(ctx_ptr: *anyopaque, p: *Proc, reason: ExitReason) void {
            const self: *Self = @ptrCast(@alignCast(ctx_ptr));
            _ = p;
            if (self.initialized and @hasDecl(Impl, "terminate")) Impl.terminate(&self.state, reason);
        }

        fn handleExitFn(ctx_ptr: *anyopaque, p: *Proc, from: Pid, reason: ExitReason) anyerror!void {
            const self: *Self = @ptrCast(@alignCast(ctx_ptr));
            self.ctx.proc = p;
            self.ctx.node = p.node;
            if (@hasDecl(Impl, "handle_exit")) {
                const action = try Impl.handle_exit(&self.state, &self.ctx, from, reason);
                try applyCastAction(self, p, action);
            }
        }

        fn timeoutFn(ctx_ptr: *anyopaque, p: *Proc) anyerror!void {
            const self: *Self = @ptrCast(@alignCast(ctx_ptr));
            self.ctx.proc = p;
            self.ctx.node = p.node;
            if (@hasDecl(Impl, "handle_timeout")) {
                const action = try Impl.handle_timeout(&self.state, &self.ctx);
                try applyCastAction(self, p, action);
            }
        }

        fn applyCastAction(self: *Self, p: *Proc, action: CastAction) anyerror!void {
            var act = action;
            while (true) {
                switch (act) {
                    .ok => {
                        runtime.clearProcTimeout(p);
                        return;
                    },
                    .stop => |reason| {
                        runtime.clearProcTimeout(p);
                        p.stop_reason.deinit(self.alloc);
                        p.stop_reason = reason.dupe(self.alloc) catch reason;
                        p.stop_requested = true;
                        return;
                    },
                    .timeout => |ms| {
                        runtime.setProcTimeout(p, ms);
                        return;
                    },
                    .continue_ => {
                        if (@hasDecl(Impl, "handle_continue")) {
                            self.ctx.proc = p;
                            self.ctx.node = p.node;
                            runtime.bumpReductions(p.node, 1);
                            act = try Impl.handle_continue(&self.state, &self.ctx);
                        } else {
                            runtime.clearProcTimeout(p);
                            return;
                        }
                    },
                }
            }
        }

        fn sysGetStateFn(ctx_ptr: *anyopaque, alloc: Allocator) anyerror![]u8 {
            const self: *Self = @ptrCast(@alignCast(ctx_ptr));
            if (comptime @hasDecl(Impl, "sys_get_state")) {
                return Impl.sys_get_state(&self.state, alloc);
            }
            if (comptime sys.isEDFEncodable(State)) {
                return edf.encode(alloc, self.state);
            }
            return error.Unsupported;
        }

        fn sysSetStateFn(ctx_ptr: *anyopaque, bytes: []const u8, alloc: Allocator) anyerror!void {
            const self: *Self = @ptrCast(@alignCast(ctx_ptr));
            if (comptime @hasDecl(Impl, "sys_set_state")) {
                return Impl.sys_set_state(&self.state, bytes, alloc);
            }
            if (comptime sys.isEDFEncodable(State)) {
                const next = try edf.decode(State, self.alloc, bytes);
                if (self.initialized) {
                    if (comptime @hasDecl(Impl, "deinit")) Impl.deinit(&self.state, self.alloc);
                }
                self.state = next;
                return;
            }
            return error.Unsupported;
        }

        fn handleSystemFn(ctx_ptr: *anyopaque, p: *Proc, env: *Envelope) anyerror!void {
            const self: *Self = @ptrCast(@alignCast(ctx_ptr));
            self.ctx.proc = p;
            self.ctx.node = p.node;
            const has_get = comptime (@hasDecl(Impl, "sys_get_state") or sys.isEDFEncodable(State));
            const has_set = comptime (@hasDecl(Impl, "sys_set_state") or sys.isEDFEncodable(State));
            sys.dispatch(.{
                .ctx = @ptrCast(self),
                .get_state = if (has_get) sysGetStateFn else null,
                .replace_state = if (has_set) sysSetStateFn else null,
            }, p, env);
        }

        fn handleFn(ctx_ptr: *anyopaque, p: *Proc, env: *Envelope) anyerror!void {
            const self: *Self = @ptrCast(@alignCast(ctx_ptr));
            self.ctx.proc = p;
            self.ctx.node = p.node;

            defer p.resetMessageArena();
            const arena = p.arena_state.allocator();

            switch (env.kind) {
                .call => {
                    const req = runtime.decodePayload(Request, arena, &env.payload) catch return;
                    const action = try Impl.handle_call(&self.state, &self.ctx, env.from, env.ref, req);
                    switch (action) {
                        .reply => |r| {
                            _ = p.node.sendReply(env.from, env.ref, r);
                            runtime.clearProcTimeout(p);
                        },
                        .noreply => runtime.clearProcTimeout(p),
                        .stop => |s| {
                            if (s.reply) |r| _ = p.node.sendReply(env.from, env.ref, r);
                            runtime.clearProcTimeout(p);
                            p.stop_reason.deinit(self.alloc);
                            p.stop_reason = s.reason.dupe(self.alloc) catch s.reason;
                            p.stop_requested = true;
                        },
                        .reply_timeout => |s| {
                            _ = p.node.sendReply(env.from, env.ref, s.reply);
                            runtime.setProcTimeout(p, s.timeout_ms);
                        },
                        .noreply_timeout => |s| runtime.setProcTimeout(p, s.timeout_ms),
                        .reply_continue => |r| {
                            _ = p.node.sendReply(env.from, env.ref, r);
                            try applyCastAction(self, p, .continue_);
                        },
                        .continue_ => try applyCastAction(self, p, .continue_),
                    }
                },
                .send, .cast => {
                    const msg: Msg = runtime.decodePayload(Msg, arena, &env.payload) catch return;
                    var action: CastAction = .ok;
                    if (env.kind == .send and @hasDecl(Impl, "handle_info")) {
                        action = try Impl.handle_info(&self.state, &self.ctx, env.from, msg);
                    } else if (@hasDecl(Impl, "handle_cast")) {
                        action = try Impl.handle_cast(&self.state, &self.ctx, msg);
                    } else if (@hasDecl(Impl, "handle_info")) {
                        action = try Impl.handle_info(&self.state, &self.ctx, env.from, msg);
                    }
                    try applyCastAction(self, p, action);
                },
                .event => {
                    if (@hasDecl(Impl, "handle_event")) {
                        const ev: types.EventEnvelope(EventMsg) = runtime.decodePayload(types.EventEnvelope(EventMsg), arena, &env.payload) catch return;
                        const action = try Impl.handle_event(&self.state, &self.ctx, env.from, ev.event, ev.timestamp, ev.message);
                        try applyCastAction(self, p, action);
                    }
                },
                .down => {
                    if (@hasDecl(Impl, "handle_down")) {
                        const action = try Impl.handle_down(&self.state, &self.ctx, env.from, env.ref, env.reason);
                        try applyCastAction(self, p, action);
                    } else if (@hasDecl(Impl, "handle_exit")) {
                        const action = try Impl.handle_exit(&self.state, &self.ctx, env.from, env.reason);
                        try applyCastAction(self, p, action);
                    }
                },
                else => {},
            }
        }
    };
}
