//! OTP `gen_statem` behaviour for Zig, built on the runtime's process vtable.
//!
//! A state machine is described by a type `Impl` holding declarations:
//!
//!     const Door = struct {
//!         pub const StateName = enum { closed, open };
//!         pub const State = struct { pushes: u32 = 0 };
//!         pub const Request = union(enum) { push, status };
//!         pub const Msg = union(enum) { knock };
//!         pub const Reply = StateName;
//!         pub const Args = void;
//!         pub const initial_state: StateName = .closed;
//!
//!         pub fn init(alloc: Allocator, args: Args) !State { ... }
//!         pub fn handle_event(state: StateName, data: *State, ctx: *Context, event: Event) !Action { ... }
//!         pub fn enter(state: StateName, old: ?StateName, data: *State, ctx: *Context) !void { ... }
//!         pub fn terminate(state: StateName, data: *State, reason: ExitReason) void { ... }
//!     };
//!
//! Events are delivered as a tagged union: `call`, `cast`, `info`, `down`,
//! `exit`, `state_timeout`, `event_timeout` and `continue_`. `handle_event`
//! returns an `Action` that may change state, reply to a call, arm/cancel
//! timeouts, schedule a continuation or stop the machine.
//!
//! `state_timeout` is scoped to the current state: it is cancelled on state
//! change (or by returning `state_timeout_ms = 0`) and otherwise persists
//! across events. `event_timeout` is cancelled by any event and must be
//! re-armed by the handler. Call timeouts are enforced caller-side by
//! `Machine.call(..., timeout_ms)`; late replies are dropped by the runtime.
const std = @import("std");
const types = @import("types.zig");
const runtime = @import("runtime.zig");
const gen_server = @import("gen_server.zig");
const edf = @import("edf.zig");
const sys = @import("sys.zig");
const Allocator = std.mem.Allocator;

pub const Pid = types.Pid;
pub const Ref = types.Ref;
pub const ExitReason = types.ExitReason;
pub const Envelope = types.Envelope;
pub const Context = gen_server.Context;

const Node = runtime.Node;
const Proc = runtime.Proc;

fn declOrDefault(comptime Impl: type, comptime name: []const u8, comptime Default: type) type {
    return if (@hasDecl(Impl, name)) @field(Impl, name) else Default;
}

/// Typed event delivered to `handle_event`.
pub fn Event(comptime Impl: type) type {
    const Request = declOrDefault(Impl, "Request", void);
    const Msg = declOrDefault(Impl, "Msg", void);
    return union(enum) {
        call: struct { from: Pid, ref: Ref, request: Request },
        cast: Msg,
        info: struct { from: Pid, msg: Msg },
        down: struct { from: Pid, ref: Ref, reason: ExitReason },
        exit: struct { from: Pid, reason: ExitReason },
        state_timeout,
        event_timeout,
        continue_,
    };
}

/// Result of `handle_event` / `handle_continue`.
///
/// - `state`: next state name (`null` keeps the current state).
/// - `reply`: reply for the current `call` event (ignored otherwise).
/// - `state_timeout_ms`: `null` keeps the existing state timeout unless the
///   state changes (which cancels it); `0` cancels; `>0` arms/restarts it.
/// - `event_timeout_ms`: `null`/`0` leave no event timeout; `>0` arms one.
/// - `continue_`: run `handle_continue` (or a `.continue_` event) next.
/// - `stop`: stop with `reason` after applying reply/state/timeouts.
pub fn Action(comptime StateName: type, comptime Reply: type) type {
    return struct {
        state: ?StateName = null,
        reply: ?Reply = null,
        state_timeout_ms: ?u32 = null,
        event_timeout_ms: ?u32 = null,
        continue_: bool = false,
        stop: ?ExitReason = null,
    };
}

const TimerKind = enum(u8) { state = 0, event = 1 };
const timer_magic: u8 = 0xa5;
const TimerMsg = struct {
    gen_statem_timer: u8 = timer_magic,
    token: u64 = 0,
    kind: u8 = 0,
};
const TimerFire = enum { stale, state, event };

/// Instantiate a state machine from its declaration type `Impl`.
pub fn Machine(comptime Impl: type) type {
    return struct {
        const Self = @This();

        pub const StateName = Impl.StateName;
        pub const State = Impl.State;
        pub const Msg = declOrDefault(Impl, "Msg", void);
        pub const Request = declOrDefault(Impl, "Request", void);
        pub const Reply = declOrDefault(Impl, "Reply", void);
        pub const Args = declOrDefault(Impl, "Args", void);
        pub const EventType = Event(Impl);
        pub const ActionResult = Action(StateName, Reply);

        state_name: StateName = undefined,
        data: State = undefined,
        ctx: Context = undefined,
        alloc: Allocator,
        args: Args = undefined,
        initialized: bool = false,
        state_timer_id: ?Ref = null,
        state_timer_token: u64 = 0,
        event_timer_id: ?Ref = null,
        event_timer_token: u64 = 0,
        next_token: u64 = 1,

        const vtable = runtime.Behavior.VTable{
            .init = initFn,
            .handle = handleFn,
            .handle_exit = handleExitFn,
            .terminate = terminateFn,
            .destroy = destroyFn,
            .handle_system = handleSystemFn,
            .prepare_change = if (@hasDecl(Impl, "code_change")) prepareChange else null,
        };

        /// Spawn a new state machine process.
        pub fn spawn(node: *Node, args: Args, opts: runtime.SpawnOptions) !Pid {
            const self = try node.alloc.create(Self);
            self.* = .{ .alloc = node.alloc, .args = args };
            const b = runtime.Behavior{ .ctx = @ptrCast(self), .vtable = &vtable, .name = @typeName(Impl), .kind = .actor };
            return node.spawn(b, opts) catch |err| {
                node.alloc.destroy(self);
                return err;
            };
        }

        /// Start a machine (OTP `start/2`). Registers the name from `opts.name`.
        pub fn start(node: *Node, args: Args, opts: runtime.SpawnOptions) !Pid {
            return spawn(node, args, opts);
        }

        /// Like `start`, and links the calling process when called inside one.
        pub fn start_link(node: *Node, args: Args, opts: runtime.SpawnOptions) !Pid {
            const pid = try spawn(node, args, opts);
            const me = runtime.currentPid(node);
            if (me.id != 0) node.link(me, pid);
            return pid;
        }

        /// OTP `gen_statem:call/3` with a caller-side timeout.
        pub fn call(node: *Node, to: Pid, req: Request, timeout_ms: u32) !Reply {
            return runtime.call(to, req, Reply, timeout_ms, node.alloc);
        }

        /// OTP `gen_statem:cast/2`.
        pub fn cast(node: *Node, to: Pid, msg: Msg) bool {
            _ = node;
            return runtime.cast(to, msg);
        }

        /// Raw send delivered as an `info` event.
        pub fn sendMsg(node: *Node, to: Pid, msg: Msg) bool {
            _ = node;
            return runtime.send(to, msg);
        }

        // ---- timers ------------------------------------------------------

        fn cancelTimer(self: *Self, kind: TimerKind) void {
            switch (kind) {
                .state => {
                    if (self.state_timer_id) |id| _ = self.ctx.node.cancelTimer(id);
                    self.state_timer_id = null;
                    self.state_timer_token = 0;
                },
                .event => {
                    if (self.event_timer_id) |id| _ = self.ctx.node.cancelTimer(id);
                    self.event_timer_id = null;
                    self.event_timer_token = 0;
                },
            }
        }

        fn cancelAllTimers(self: *Self) void {
            self.cancelTimer(.state);
            self.cancelTimer(.event);
        }

        fn armTimer(self: *Self, p: *Proc, kind: TimerKind, ms: u32) !void {
            self.cancelTimer(kind);
            if (ms == 0) return;
            const token = self.next_token;
            self.next_token += 1;
            const msg = TimerMsg{ .token = token, .kind = @backingInt(kind) };
            const id = try self.ctx.node.sendAfter(ms, .{ .pid = p.pid }, msg);
            switch (kind) {
                .state => {
                    self.state_timer_id = id;
                    self.state_timer_token = token;
                },
                .event => {
                    self.event_timer_id = id;
                    self.event_timer_token = token;
                },
            }
        }

        fn takeTimer(self: *Self, arena: Allocator, env: *Envelope) ?TimerFire {
            if (env.kind != .send) return null;
            const tm = runtime.decodePayload(TimerMsg, arena, &env.payload) catch return null;
            if (tm.gen_statem_timer != timer_magic) return null;
            if (tm.kind == @backingInt(TimerKind.state) and self.state_timer_token != 0 and tm.token == self.state_timer_token) {
                self.state_timer_id = null;
                self.state_timer_token = 0;
                return .state;
            }
            if (tm.kind == @backingInt(TimerKind.event) and self.event_timer_token != 0 and tm.token == self.event_timer_token) {
                self.event_timer_id = null;
                self.event_timer_token = 0;
                return .event;
            }
            return .stale;
        }

        // ---- action application -----------------------------------------

        fn setStop(self: *Self, p: *Proc, reason: ExitReason) void {
            p.stop_reason.deinit(self.alloc);
            p.stop_reason = reason.dupe(self.alloc) catch reason;
            p.stop_requested = true;
        }

        fn applyAction(self: *Self, p: *Proc, action_in: ActionResult, is_call: bool, call_from: Pid, call_ref: Ref) anyerror!void {
            var action = action_in;
            var is_call_now = is_call;
            var from = call_from;
            var ref = call_ref;
            var iterations: usize = 0;
            while (true) {
                iterations += 1;
                if (iterations > 4096) return error.TooManyContinues;

                // Reply first so callers observe the result even if enter/stop
                // follows.
                if (is_call_now) {
                    if (action.reply) |r| _ = p.node.sendReply(from, ref, r);
                }

                // State transition + enter callback.
                const old_state = self.state_name;
                if (action.state) |next_state| {
                    if (next_state != old_state) {
                        // A state change cancels the previous state timeout.
                        self.cancelTimer(.state);
                        self.state_name = next_state;
                        sys.recordTransition(p, @tagName(old_state), @tagName(next_state));
                        if (@hasDecl(Impl, "enter")) {
                            try Impl.enter(self.state_name, old_state, &self.data, &self.ctx);
                        }
                    }
                }

                // Timeouts.
                if (action.state_timeout_ms) |ms| {
                    if (ms == 0) self.cancelTimer(.state) else try self.armTimer(p, .state, ms);
                }
                if (action.event_timeout_ms) |ms| {
                    if (ms == 0) self.cancelTimer(.event) else try self.armTimer(p, .event, ms);
                }

                if (action.stop) |reason| {
                    self.setStop(p, reason);
                    return;
                }
                if (p.stop_requested) return;
                if (!action.continue_) return;

                runtime.bumpReductions(p.node, 1);
                if (@hasDecl(Impl, "handle_continue")) {
                    action = try Impl.handle_continue(self.state_name, &self.data, &self.ctx);
                } else {
                    const ev: EventType = .continue_;
                    action = try Impl.handle_event(self.state_name, &self.data, &self.ctx, ev);
                }
                is_call_now = false;
                from = Pid.zero;
                ref = 0;
            }
        }

        fn dispatch(self: *Self, p: *Proc, event: EventType, call_from: Pid, call_ref: Ref) anyerror!void {
            const is_call = switch (event) {
                .call => true,
                else => false,
            };
            // Any incoming event cancels a pending event timeout; the handler
            // may arm a new one through its Action.
            self.cancelTimer(.event);
            const action = try Impl.handle_event(self.state_name, &self.data, &self.ctx, event);
            try self.applyAction(p, action, is_call, call_from, call_ref);
        }

        // ---- runtime.Behavior vtable ------------------------------------

        fn initFn(ctx_ptr: *anyopaque, p: *Proc) anyerror!void {
            const self: *Self = @ptrCast(@alignCast(ctx_ptr));
            self.ctx = .{ .proc = p, .node = p.node };
            if (@hasDecl(Impl, "init_ctx")) {
                self.data = try Impl.init_ctx(self.alloc, &self.ctx, self.args);
            } else {
                self.data = try Impl.init(self.alloc, self.args);
            }
            self.initialized = true;
            self.state_name = Impl.initial_state;
            if (@hasDecl(Impl, "enter")) {
                try Impl.enter(self.state_name, null, &self.data, &self.ctx);
            }
        }

        fn terminateFn(ctx_ptr: *anyopaque, p: *Proc, reason: ExitReason) void {
            const self: *Self = @ptrCast(@alignCast(ctx_ptr));
            _ = p;
            self.cancelAllTimers();
            if (self.initialized and @hasDecl(Impl, "terminate")) {
                Impl.terminate(self.state_name, &self.data, reason);
            }
        }

        fn prepareChange(raw: *anyopaque, change: runtime.Migration) anyerror!runtime.Prepared {
            const self: *Self = @ptrCast(@alignCast(raw));
            if (!self.initialized) return error.ProcessBusy;
            const next = try Impl.code_change(self.alloc, change, self.state_name, @as(*const State, &self.data));
            return runtime.stageState(Impl, self.alloc, &self.data, next);
        }

        fn destroyFn(ctx_ptr: *anyopaque, alloc: Allocator) void {
            const self: *Self = @ptrCast(@alignCast(ctx_ptr));
            if (self.initialized and @hasDecl(Impl, "deinit")) Impl.deinit(&self.data, alloc);
            alloc.destroy(self);
        }

        fn handleExitFn(ctx_ptr: *anyopaque, p: *Proc, from: Pid, reason: ExitReason) anyerror!void {
            const self: *Self = @ptrCast(@alignCast(ctx_ptr));
            self.ctx.proc = p;
            self.ctx.node = p.node;
            const ev: EventType = .{ .exit = .{ .from = from, .reason = reason } };
            try self.dispatch(p, ev, Pid.zero, 0);
        }

        fn sysGetStateFn(ctx_ptr: *anyopaque, alloc: Allocator) anyerror![]u8 {
            const self: *Self = @ptrCast(@alignCast(ctx_ptr));
            if (comptime @hasDecl(Impl, "sys_get_state")) {
                return Impl.sys_get_state(self.state_name, &self.data, alloc);
            }
            if (comptime sys.isEDFEncodable(State)) {
                const snap = sys.StateSnapshot(State){
                    .state = @tagName(self.state_name),
                    .data = self.data,
                };
                return edf.encode(alloc, snap);
            }
            return error.Unsupported;
        }

        fn sysSetStateFn(ctx_ptr: *anyopaque, bytes: []const u8, alloc: Allocator) anyerror!void {
            const self: *Self = @ptrCast(@alignCast(ctx_ptr));
            if (comptime @hasDecl(Impl, "sys_set_state")) {
                const old = self.state_name;
                const next = try Impl.sys_set_state(self.state_name, &self.data, bytes, alloc);
                self.state_name = next;
                sys.recordTransition(self.ctx.proc, @tagName(old), @tagName(next));
                return;
            }
            if (comptime sys.isEDFEncodable(State)) {
                var snap = try edf.decode(sys.StateSnapshot(State), self.alloc, bytes);
                defer self.alloc.free(snap.state);
                const next = std.meta.stringToEnum(StateName, snap.state) orelse {
                    if (self.initialized) {
                        if (comptime @hasDecl(Impl, "deinit")) Impl.deinit(&snap.data, self.alloc);
                    }
                    return error.InvalidState;
                };
                const old = self.state_name;
                if (self.initialized) {
                    if (comptime @hasDecl(Impl, "deinit")) Impl.deinit(&self.data, self.alloc);
                }
                self.data = snap.data;
                self.state_name = next;
                sys.recordTransition(self.ctx.proc, @tagName(old), @tagName(next));
                return;
            }
            return error.Unsupported;
        }

        fn sysStateNameFn(ctx_ptr: *anyopaque) []const u8 {
            const self: *Self = @ptrCast(@alignCast(ctx_ptr));
            return @tagName(self.state_name);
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
                .state_name = sysStateNameFn,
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
                    const ev: EventType = .{ .call = .{ .from = env.from, .ref = env.ref, .request = req } };
                    try self.dispatch(p, ev, env.from, env.ref);
                },
                .cast => {
                    const msg: Msg = runtime.decodePayload(Msg, arena, &env.payload) catch return;
                    const ev: EventType = .{ .cast = msg };
                    try self.dispatch(p, ev, Pid.zero, 0);
                },
                .send => {
                    if (self.takeTimer(arena, env)) |fire| {
                        switch (fire) {
                            .stale => return,
                            .state => {
                                const ev: EventType = .state_timeout;
                                try self.dispatch(p, ev, Pid.zero, 0);
                                return;
                            },
                            .event => {
                                const ev: EventType = .event_timeout;
                                try self.dispatch(p, ev, Pid.zero, 0);
                                return;
                            },
                        }
                    }
                    const msg: Msg = runtime.decodePayload(Msg, arena, &env.payload) catch return;
                    const ev: EventType = .{ .info = .{ .from = env.from, .msg = msg } };
                    try self.dispatch(p, ev, Pid.zero, 0);
                },
                .down => {
                    const ev: EventType = .{ .down = .{ .from = env.from, .ref = env.ref, .reason = env.reason } };
                    try self.dispatch(p, ev, Pid.zero, 0);
                },
                else => {},
            }
        }
    };
}
