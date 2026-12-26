//! Node runtime: one scheduler thread owns the process table, run queue,
//! mailboxes, timers and pools. Processes are stackful fibers with pooled
//! stacks; messages/payloads come from fixed pools; calls use a caller-owned
//! pending slot completed directly on reply. External threads and dist post
//! commands through a bounded ingress queue and wait on condition variables.
const std = @import("std");
const types = @import("types.zig");
const edf = @import("edf.zig");
const log_mod = @import("log.zig");
const metrics_mod = @import("metrics.zig");
const remote = @import("remote.zig");
const terms = @import("persistent_term.zig");
const dist_mod = @import("dist.zig");
const hotload_mod = @import("hotload.zig");
const sys_mod = @import("sys.zig");
const events_mod = @import("events.zig");
const fiber = @import("fiber.zig");
const pool = @import("pool.zig");

/// Stack size for the scheduler thread and the distribution threads. glibc's
/// pthread_create returns EINVAL for small requested stacks (256 KiB fails on
/// ubuntu-latest's glibc), so keep a comfortable margin.
pub const thread_stack_bytes = 1024 * 1024;

const Allocator = std.mem.Allocator;
pub const Pid = types.Pid;
pub const Ref = types.Ref;
pub const ExitReason = types.ExitReason;
pub const Envelope = types.Envelope;
pub const Payload = types.Payload;
pub const MsgKind = types.MsgKind;
pub const MessagePriority = types.MessagePriority;
pub const Atom = types.Atom;

/// What happens when a full mailbox receives another message.
pub const MailboxOverflow = enum {
    /// Reject the new message (sender sees `false`, `drops` increments).
    drop_new,
    /// Evict the head of the lowest-priority non-empty lane, then enqueue.
    drop_oldest,
};

pub const BehaviorKind = enum {
    actor,
    supervisor,
    application,
    system,
    custom,

    pub fn name(self: BehaviorKind) []const u8 {
        return @tagName(self);
    }
};

pub const Migration = struct {
    from: u64,
    to: u64,
    extra: []const u8 = "",
};

/// Prepared state is privately owned until commit. Neither finalizer can fail.
pub const Prepared = struct {
    data: *anyopaque,
    finish: *const fn (*anyopaque, bool) void,
};

pub fn stageState(comptime Impl: type, alloc: Allocator, live: *Impl.State, candidate: Impl.State) !Prepared {
    const Stage = struct {
        allocator: Allocator,
        target: *Impl.State,
        value: Impl.State,
        fn finish(raw: *anyopaque, commit: bool) void {
            const staged: *@This() = @ptrCast(@alignCast(raw));
            if (commit) std.mem.swap(Impl.State, staged.target, &staged.value);
            if (@hasDecl(Impl, "deinit")) Impl.deinit(&staged.value, staged.allocator);
            staged.allocator.destroy(staged);
        }
    };
    const stage = alloc.create(Stage) catch |err| {
        var discarded = candidate;
        if (@hasDecl(Impl, "deinit")) Impl.deinit(&discarded, alloc);
        return err;
    };
    stage.* = .{ .allocator = alloc, .target = live, .value = candidate };
    return .{ .data = stage, .finish = Stage.finish };
}

pub const Behavior = struct {
    ctx: *anyopaque,
    vtable: *const VTable,
    /// Human-readable behaviour name (e.g. the gen_server Impl type name).
    name: []const u8 = "custom",
    kind: BehaviorKind = .custom,

    pub const VTable = struct {
        init: *const fn (ctx: *anyopaque, p: *Proc) anyerror!void,
        handle: *const fn (ctx: *anyopaque, p: *Proc, env: *Envelope) anyerror!void,
        handle_exit: *const fn (ctx: *anyopaque, p: *Proc, from: Pid, reason: ExitReason) anyerror!void,
        handle_timeout: ?*const fn (ctx: *anyopaque, p: *Proc) anyerror!void = null,
        terminate: *const fn (ctx: *anyopaque, p: *Proc, reason: ExitReason) void,
        destroy: ?*const fn (ctx: *anyopaque, alloc: Allocator) void = null,
        prepare_change: ?*const fn (*anyopaque, Migration) anyerror!Prepared = null,
        /// Optional sys debug protocol handler (see `sys.zig`). When null,
        /// runtime dispatches recognized sys requests generically and falls
        /// back to `handle` for legacy `.system` payloads (hotload).
        handle_system: ?*const fn (ctx: *anyopaque, p: *Proc, env: *Envelope) anyerror!void = null,
    };
};

pub const Watcher = struct { pid: Pid, ref: Ref };
pub const Monitored = struct { pid: Pid, ref: Ref };

const ProcState = enum { runnable, running, waiting_mailbox, waiting_select, waiting_call, terminating, finished };

threadlocal var current_proc: ?*Proc = null;
threadlocal var current_scheduler: ?*Node = null;

pub fn inScheduler() bool {
    return current_scheduler != null;
}

pub fn currentProc() ?*Proc {
    return current_proc;
}

pub fn currentPid(node: *Node) Pid {
    if (current_proc) |p| {
        if (p.node == node) return p.pid;
    }
    return .{ .node = node.id, .id = 0 };
}

var global_nodes: std.AutoHashMapUnmanaged(u32, *Node) = .empty;
var global_lock: std.atomic.Value(bool) = .init(false);

fn spinLock(m: *std.atomic.Value(bool)) void {
    while (m.cmpxchgWeak(false, true, .acquire, .monotonic) != null) std.atomic.spinLoopHint();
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

const BufferLease = struct { class: u8, index: u32 };

const PayloadBuf = struct {
    bytes: []u8 = &.{},
    lease: ?BufferLease = null,

    fn release(self: *PayloadBuf, node: *Node) void {
        if (self.lease) |l| {
            node.buffers.release(l);
        } else if (self.bytes.len > 0) {
            node.alloc.free(self.bytes);
        }
        self.* = .{};
    }
};

const BufferClass = struct {
    block_size: u32,
    mem: []align(16) u8 = &.{},
    next: []u32 = &.{},
    free_head: u32 = pool.sentinel_none,
    in_use: u32 = 0,
    peak: u32 = 0,
    exhausted: u64 = 0,

    fn init(alloc: Allocator, block_size: u32, count: u32) !BufferClass {
        const mem = try alloc.alignedAlloc(u8, .@"16", @as(usize, block_size) * count);
        errdefer alloc.free(mem);
        const next = try alloc.alloc(u32, count);
        for (0..count) |i| next[i] = if (i + 1 < count) @intCast(i + 1) else pool.sentinel_none;
        return .{ .block_size = block_size, .mem = mem, .next = next, .free_head = if (count == 0) pool.sentinel_none else 0 };
    }

    fn deinit(self: *BufferClass, alloc: Allocator) void {
        if (self.mem.len > 0) alloc.free(self.mem);
        if (self.next.len > 0) alloc.free(self.next);
        self.* = undefined;
    }

    fn acquire(self: *BufferClass) ?u32 {
        const idx = self.free_head;
        if (idx == pool.sentinel_none) {
            self.exhausted +%= 1;
            return null;
        }
        self.in_use += 1;
        if (self.in_use > self.peak) self.peak = self.in_use;
        self.free_head = self.next[idx];
        return idx;
    }

    fn release(self: *BufferClass, idx: u32) void {
        self.in_use -= 1;
        self.next[idx] = self.free_head;
        self.free_head = idx;
    }

    fn block(self: *BufferClass, idx: u32) []u8 {
        const start = @as(usize, idx) * self.block_size;
        return self.mem[start .. start + self.block_size];
    }
};

const AcquiredBuf = struct { buf: []u8, lease: BufferLease };

pub const BufferClassStats = struct {
    block_bytes: u32,
    capacity: u32,
    in_use: u32,
    peak: u32,
    exhausted: u64,
};

pub const PayloadPoolStats = struct {
    classes: [BufferPool.sizes.len]BufferClassStats,
    fallback_allocations: u64,
    fallback_bytes: u64,
    envelope_exhausted: u64,
};

const BufferPool = struct {
    const sizes = [_]u32{ 512, 4096, 65536, 1024 * 1024 };
    fallback_allocations: u64 = 0,
    fallback_bytes: u64 = 0,
    envelope_exhausted: u64 = 0,
    classes: []BufferClass = &.{},

    fn init(alloc: Allocator) !BufferPool {
        const counts = [_]u32{ 1024, 128, 8, 2 };
        const classes = try alloc.alloc(BufferClass, sizes.len);
        errdefer alloc.free(classes);
        var done: usize = 0;
        errdefer for (classes[0..done]) |*c| c.deinit(alloc);
        for (sizes, counts, 0..) |s, n, i| {
            classes[i] = try BufferClass.init(alloc, s, n);
            done = i + 1;
        }
        return .{ .classes = classes };
    }

    fn deinit(self: *BufferPool, alloc: Allocator) void {
        for (self.classes) |*c| c.deinit(alloc);
        if (self.classes.len > 0) alloc.free(self.classes);
        self.* = undefined;
    }

    fn acquireAtLeast(self: *BufferPool, min: usize) ?AcquiredBuf {
        for (self.classes, 0..) |*c, ci| {
            if (c.block_size >= min) {
                if (c.acquire()) |idx| return .{ .buf = c.block(idx), .lease = .{ .class = @intCast(ci), .index = idx } };
            }
        }
        return null;
    }

    fn release(self: *BufferPool, lease: BufferLease) void {
        self.classes[lease.class].release(lease.index);
    }
};

pub const MessageFault = struct {
    target: Pid,
    kind: enum { send, cast },
    action: union(enum) { drop, delay_ms: u32 },
    remaining: u32 = 1,
};

const DelayedMessage = struct {
    timer: Timer,
    msg: *Msg,
    next: ?*DelayedMessage,
};

const Timer = struct {
    deadline_ns: i96 = 0,
    ptr: ?*anyopaque = null,
    pending: bool = true,
    kind: enum { call, wait_dead, sleep, select, proc_timeout, send_timer, delayed_message } = .call,
    heap_index: usize = std.math.maxInt(usize),
    sequence: u64 = 0,

    fn earlier(a: *const Timer, b: *const Timer) bool {
        if (a.deadline_ns != b.deadline_ns) return a.deadline_ns < b.deadline_ns;
        return a.sequence < b.sequence;
    }
};

/// Destination of a timer-driven send. Names are owned copies resolved at fire
/// time so the timer keeps working if the name is registered after arming.
const TimerTarget = union(enum) {
    pid: Pid,
    name: struct { node: u32, name: []u8 },
};

const SendTimer = struct {
    timer: Timer = .{ .kind = .send_timer, .pending = false },
    id: Ref = 0,
    name: ?[]u8 = null,
    target: TimerTarget = .{ .pid = Pid.zero },
    payload: []u8 = &.{},
    from: Pid = Pid.zero,
    repeat_ms: u64 = 0,
};

pub const TimerInfo = struct {
    id: Ref,
    remaining_ms: u64,
    interval_ms: u64,
};

const WaitDeadReq = struct {
    proc: *Proc,
    target: Pid,
    next: ?*WaitDeadReq = null,
    linked: bool = false,
    timed_out: bool = false,
    timer: Timer = .{ .pending = false, .kind = .wait_dead },
};

const SleepReq = struct {
    proc: *Proc,
    timer: Timer = .{ .kind = .sleep },
};

const SelectReq = struct {
    proc: *Proc,
    timed_out: bool = false,
    timer: Timer = .{ .kind = .select, .pending = false },
};

/// Ref-counted immutable payload shared by local event fan-out deliveries.
pub const SharedPayload = struct {
    refs: std.atomic.Value(u32),
    bytes: []u8,
    alloc: Allocator,

    pub fn createOwned(alloc: Allocator, bytes: []u8) !*SharedPayload {
        const self = try alloc.create(SharedPayload);
        self.* = .{ .refs = std.atomic.Value(u32).init(1), .bytes = bytes, .alloc = alloc };
        return self;
    }

    pub fn retain(self: *SharedPayload) void {
        _ = self.refs.fetchAdd(1, .monotonic);
    }

    pub fn release(self: *SharedPayload) void {
        if (self.refs.fetchSub(1, .acq_rel) == 1) {
            const alloc = self.alloc;
            if (self.bytes.len > 0) alloc.free(self.bytes);
            alloc.destroy(self);
        }
    }
};

const Msg = struct {
    next: ?*Msg = null,
    kind: MsgKind,
    from: Pid = Pid.zero,
    to: Pid = Pid.zero,
    ref: Ref = 0,
    priority: MessagePriority = .normal,
    reason: ExitReason = .{},
    err: u8 = 0,
    payload: ?[]u8 = null,
    lease: ?BufferLease = null,
    shared: ?*SharedPayload = null,
    pooled: bool = true,

    fn payloadLen(self: *const Msg) usize {
        if (self.payload) |bytes| return bytes.len;
        return if (self.shared) |sp| sp.bytes.len else 0;
    }
};

const MsgPool = pool.Pool(Msg);
pub const CallError = error{ NoProcess, Timeout, TargetDown };

const ReplyScratch = [64]u8;

pub const PendingCall = struct {
    scratch: ?*ReplyScratch = null,
    connection: u64 = 0,
    control: ?remote.Attachment = null,
    transport_failed: bool = false,
    remote_failed: bool = false,
    ref: Ref = 0,
    target: Pid = Pid.zero,
    done: bool = false,
    err: ?CallError = null,
    payload: Payload = .none,
    lease: ?BufferLease = null,
    waiter: union(enum) { fiber: *Proc, external: void } = .external,
    mu: std.Io.Mutex = .init,
    cond: std.Io.Condition = .init,
    timer: Timer = .{},
};

pub const Response = struct {
    borrowed: bool = false,
    payload: Payload = .none,
    lease: ?BufferLease = null,

    pub fn release(self: *Response, node: *Node) void {
        if (self.borrowed) {
            self.* = .{};
            return;
        }
        var buf = PayloadBuf{ .bytes = switch (self.payload) {
            .none => &.{},
            .bytes => |b| b,
        }, .lease = self.lease };
        buf.release(node);
        self.* = .{};
    }
};

fn Wait(comptime T: type) type {
    return struct {
        mu: std.Io.Mutex = .init,
        cond: std.Io.Condition = .init,
        done: bool = false,
        value: T = undefined,

        fn complete(self: *@This(), io: std.Io, v: T) void {
            self.mu.lockUncancelable(io);
            self.value = v;
            self.done = true;
            self.cond.signal(io);
            self.mu.unlock(io);
        }

        fn wait(self: *@This(), io: std.Io) T {
            self.mu.lockUncancelable(io);
            while (!self.done) self.cond.waitUncancelable(io, &self.mu);
            const v = self.value;
            self.mu.unlock(io);
            return v;
        }
    };
}

pub const Proc = struct {
    node: *Node,
    io: std.Io,
    pid: Pid,
    name: ?[]const u8 = null,
    exported: bool = false,
    name_buf: [128]u8 = undefined,
    behavior: Behavior,
    state: ProcState = .runnable,
    trap_exit: bool = false,
    fault_armed: bool = false,
    alive: std.atomic.Value(bool) = .init(true),
    run_next: ?*Proc = null,
    run_queued: bool = false,
    ctx: fiber.Context = undefined,
    fiber_entry: fiber.Entry = undefined,
    stack: []align(16) u8 = &.{},
    arena_state: std.heap.ArenaAllocator = undefined,
    arena_high_water_bytes: usize = 0,
    mailbox_payload_bytes: u64 = 0,
    mb_heads: [MessagePriority.count]?*Msg = @splat(null),
    mb_tails: [MessagePriority.count]?*Msg = @splat(null),
    mb_counts: [MessagePriority.count]u32 = @splat(0),
    mb_count: u32 = 0,
    send_priority: MessagePriority = .normal,
    mailbox_max: ?u32 = null,
    reductions: u32 = 0,
    total_reductions: u64 = 0,
    pool_idx: u32 = 0,
    pool_free_next: u32 = 0,
    stop_requested: bool = false,
    stop_reason: ExitReason = .{},
    exit_reason: ExitReason = .{},
    behavior_version: u64 = 1,
    /// When true, normal mailbox messages stay queued; only control messages
    /// (`.system`, `.stop`, untrappable abnormal exit) are processed.
    suspended: bool = false,
    /// Lazily allocated trace ring (null when tracing is off).
    trace_ring: ?*sys_mod.TraceRing = null,
    links: std.ArrayList(Pid) = .empty,
    watchers: std.ArrayList(Watcher) = .empty,
    monitored: std.ArrayList(Monitored) = .empty,
    event_subs: ?*events_mod.Sub = null,
    death_waiters: ?*WaitDeadReq = null,
    parent: Pid = Pid.zero,
    created_ns: i96 = 0,
    messages_in: u64 = 0,
    messages_out: u64 = 0,
    timeout_timer: Timer = .{ .kind = .proc_timeout, .pending = false },
    timeout_fired: bool = false,

    pub inline fn resetMessageArena(self: *Proc) void {
        const arena = &self.arena_state;
        // Borrowed and scalar messages commonly need no arena storage.
        if (arena.state.used_list == null and arena.state.free_list == null) return;
        self.resetAllocatedArena();
    }

    noinline fn resetAllocatedArena(self: *Proc) void {
        const arena = &self.arena_state;
        self.arena_high_water_bytes = @max(self.arena_high_water_bytes, arena.queryCapacity());
        if (self.node.options.message_arena_retain_bytes) |limit| {
            _ = arena.reset(.{ .retain_with_limit = limit });
        } else {
            _ = arena.reset(.retain_capacity);
        }
    }

    /// Name of the current process state (for introspection).
    pub fn stateName(self: *const Proc) []const u8 {
        if (self.suspended) return "suspended";
        return switch (self.state) {
            .runnable => "runnable",
            .running => "running",
            .waiting_mailbox => "waiting_mailbox",
            .waiting_select => "waiting_select",
            .waiting_call => "waiting_call",
            .terminating => "terminating",
            .finished => "finished",
        };
    }
};

pub const NodeOptions = struct {
    registry: @import("registry.zig").Options = .{},
    persistent_term: terms.Options = .{},
    distribution: dist_mod.Options = .{},
    cookie: []const u8 = "",
    log_level: log_mod.Level = .info,
    log_sink: log_mod.Sink = .stderr,
    crash_capacity: usize = 0,
    logging: log_mod.Options = .{},
    listen: ?[]const u8 = null,
    max_procs: u32 = 262_144,
    stack_bytes: u32 = 64 * 1024,
    mailbox_max: u32 = 4096,
    mailbox_overflow: MailboxOverflow = .drop_new,
    envelope_max: u32 = 4096,
    /// Capacity to keep between callbacks, not a limit on decoding a message.
    /// null preserves the previous high-water retention policy.
    message_arena_retain_bytes: ?usize = null,
    /// Reductions (messages sent/received/calls/timer ops) a process may spend
    /// before the scheduler requeues it. 0 disables reduction accounting.
    reduction_budget: u32 = 4000,
    /// Freeze scheduler deadlines at zero until explicitly advanced by a test.
    manual_clock: bool = false,
    /// Enable local test drivers only. Never controlled by peer messages.
    test_faults: bool = false,
};

pub const SpawnOptions = struct {
    name: ?[]const u8 = null,
    trap_exit: bool = false,
    /// Default priority for messages sent by this process.
    send_priority: MessagePriority = .normal,
    /// Per-process mailbox bound override; null uses the node default.
    mailbox_max: ?u32 = null,
    /// Optional larger (or smaller) fiber stack than the node default.
    stack_bytes: ?u32 = null,
};

pub const SendTarget = union(enum) {
    pid: Pid,
    name: struct { node: u32, name: []const u8 },
};

/// Borrowed view of a mailbox message passed to a selective-receive predicate.
pub const MessageView = struct {
    kind: MsgKind,
    from: Pid,
    to: Pid,
    ref: Ref,
    priority: MessagePriority,
    err: u8,
    payload: []const u8,
    reason: ExitReason,
};

/// Filter for `receive`. All specified fields must match; `match` runs last.
pub const ReceiveSelector = struct {
    kind: ?MsgKind = null,
    from: ?Pid = null,
    ref: ?Ref = null,
    priority: ?MessagePriority = null,
    match: ?*const fn (*const MessageView, ?*anyopaque) bool = null,
    match_ctx: ?*anyopaque = null,
};

pub const ReceiveError = error{ NotOnScheduler, NotInProcess, ProcessStopped };

/// An envelope removed from the mailbox by `receive`. `env.payload` stays
/// valid until `deinit` is called.
pub const Received = struct {
    node: *Node,
    env: Envelope,
    priority: MessagePriority,
    raw: *anyopaque,

    pub fn deinit(self: *Received) void {
        const m: *Msg = @ptrCast(@alignCast(self.raw));
        self.node.releaseMsg(m);
        self.* = undefined;
    }

    pub fn payloadBytes(self: *const Received) []const u8 {
        return switch (self.env.payload) {
            .none => &.{},
            .bytes => |b| b,
        };
    }
};

const Command = union(enum) {
    spawn: struct { behavior: Behavior, opts: SpawnOptions, wait: *Wait(anyerror!Pid) },
    call: struct { caller: Pid, target: SendTarget, ref: Ref, payload: ?[]u8, slot: *PendingCall, priority: MessagePriority = .normal, kind: MsgKind = .call },
    enqueue: struct { env: Envelope, wait: *Wait(bool) },
    deliver_env: struct { env: Envelope, connection: u64 },
    deliver_reply: struct { ref: Ref, payload: Payload, err: ?CallError },
    stop: struct { pid: Pid, reason: ExitReason },
    kill: struct { pid: Pid },
    exit_signal: struct { from: Pid, to: Pid, reason: ExitReason },
    link: struct { a: Pid, b: Pid },
    unlink: struct { a: Pid, b: Pid },
    monitor: struct { watcher: Pid, target: Pid, wait: *Wait(Ref) },
    demonitor: struct { ref: Ref, wait: *Wait(void) },
    whereis: struct { name: []const u8, wait: *Wait(?Pid) },
    is_alive: struct { pid: Pid, wait: *Wait(bool) },
    register_name: struct { pid: Pid, name: []const u8, wait: *Wait(anyerror!void) },
    unregister_name: struct { name: []const u8, wait: *Wait(void) },
    cancel_pending: struct { ref: Ref, wait: *Wait(void) },
    event_register: struct { name: []const u8, owner: Pid, wait: *Wait(anyerror!Ref) },
    event_unregister: struct { name: []const u8, wait: *Wait(void) },
    event_monitor: struct { pid: Pid, event: types.Event, wait: *Wait(anyerror!void) },
    event_demonitor: struct { pid: Pid, event: types.Event, wait: *Wait(void) },
    event_send: struct { name: []const u8, token: Ref, from: Pid, bytes: []u8, wait: *Wait(anyerror!void) },
    event_remote_sub: struct { consumer_node: u32, name: []u8 },
    event_remote_unsub: struct { consumer_node: u32, name: []u8 },
    event_remote_sub_ack: struct { name: []u8 },
    event_remote_send: struct { from: Pid, event_node: u32, name: []u8, payload: []u8 },
    inspect: struct {
        func: *const fn (*Node, *anyopaque) void,
        ctx: *anyopaque,
        wait: *Wait(void),
    },
    shutdown: struct { wait: *Wait(void) },
    exit_loop: struct {},
};

/// Lazy slab pool for base-sized fiber stacks. Slabs are allocated on demand
/// and stacks are recycled LIFO when processes exit.
const StackPool = struct {
    alloc: Allocator,
    base_bytes: u32,
    slab_stacks: u32,
    slabs: std.ArrayList([]align(16) u8) = .empty,
    free: std.ArrayList([]align(16) u8) = .empty,
    slab_count: u32 = 0,
    allocated_bytes: u64 = 0,
    acquisitions: u64 = 0,
    reuses: u64 = 0,
    large_acquisitions: u64 = 0,

    fn init(alloc: Allocator, base_bytes: u32) StackPool {
        const target_slab: usize = 2 * 1024 * 1024;
        var per = target_slab / @max(@as(usize, base_bytes), 1);
        if (per < 1) per = 1;
        if (per > 512) per = 512;
        return .{ .alloc = alloc, .base_bytes = base_bytes, .slab_stacks = @intCast(per) };
    }

    fn acquire(self: *StackPool, requested: ?u32) ![]align(16) u8 {
        const wanted: u32 = requested orelse self.base_bytes;
        if (wanted == self.base_bytes) {
            if (self.free.pop()) |s| {
                self.reuses += 1;
                self.acquisitions += 1;
                return s;
            }
            if (self.free.capacity == 0) try self.free.ensureTotalCapacity(self.alloc, self.slab_stacks * 2);
            const slab = try self.alloc.alignedAlloc(u8, .@"16", @as(usize, self.base_bytes) * self.slab_stacks);
            errdefer self.alloc.free(slab);
            try self.slabs.append(self.alloc, slab);
            self.slab_count += 1;
            self.allocated_bytes += slab.len;
            var i: usize = 0;
            while (i + 1 < self.slab_stacks) : (i += 1) {
                try self.free.append(self.alloc, @alignCast(slab[i * self.base_bytes .. (i + 1) * self.base_bytes]));
            }
            self.acquisitions += 1;
            const last = self.slab_stacks - 1;
            return @alignCast(slab[last * self.base_bytes .. (last + 1) * self.base_bytes]);
        }
        const stack = try self.alloc.alignedAlloc(u8, .@"16", wanted);
        self.large_acquisitions += 1;
        self.acquisitions += 1;
        self.allocated_bytes += wanted;
        return stack;
    }

    fn release(self: *StackPool, stack: []align(16) u8) void {
        if (stack.len == 0) return;
        if (stack.len == self.base_bytes) {
            self.free.append(self.alloc, stack) catch {};
            return;
        }
        if (self.allocated_bytes >= stack.len) self.allocated_bytes -= stack.len;
        self.alloc.free(stack);
    }

    fn deinit(self: *StackPool) void {
        for (self.slabs.items) |slab| self.alloc.free(slab);
        self.slabs.deinit(self.alloc);
        self.free.deinit(self.alloc);
    }
};

/// Lazy chunked allocator for Proc structs so a large `max_procs` carries no
/// upfront allocation cost.
const ProcPool = struct {
    alloc: Allocator,
    max: u32,
    chunk_size: u32 = 1024,
    chunks: std.ArrayList([]Proc) = .empty,
    created: u32 = 0,
    free_head: u32 = pool.sentinel_none,
    in_use: u32 = 0,
    peak: u32 = 0,

    fn init(alloc: Allocator, max: u32) ProcPool {
        return .{ .alloc = alloc, .max = max };
    }

    fn locate(self: *const ProcPool, idx: u32) *Proc {
        const ci: usize = idx / self.chunk_size;
        const off: usize = idx % self.chunk_size;
        return &self.chunks.items[ci][off];
    }

    fn addChunk(self: *ProcPool) !void {
        const remaining = self.max - self.created;
        const n: u32 = @min(self.chunk_size, remaining);
        if (n == 0) return error.OutOfMemory;
        const chunk = try self.alloc.alloc(Proc, n);
        errdefer self.alloc.free(chunk);
        try self.chunks.append(self.alloc, chunk);
        const chunk_base = self.created;
        self.created += n;
        var i: u32 = 0;
        while (i < n) : (i += 1) {
            const idx = chunk_base + i;
            chunk[i].pool_free_next = self.free_head;
            self.free_head = idx;
        }
    }

    fn acquire(self: *ProcPool) ?*Proc {
        if (self.free_head == pool.sentinel_none) {
            if (self.created >= self.max) return null;
            self.addChunk() catch return null;
        }
        const idx = self.free_head;
        const p = self.locate(idx);
        self.free_head = p.pool_free_next;
        p.pool_idx = idx;
        p.pool_free_next = 0;
        self.in_use += 1;
        if (self.in_use > self.peak) self.peak = self.in_use;
        return p;
    }

    fn release(self: *ProcPool, p: *Proc) void {
        p.pool_free_next = self.free_head;
        self.free_head = p.pool_idx;
        self.in_use -= 1;
    }

    fn deinit(self: *ProcPool) void {
        for (self.chunks.items) |chunk| self.alloc.free(chunk);
        self.chunks.deinit(self.alloc);
    }
};

pub const StackStats = struct {
    slabs: u32,
    slab_stacks: u32,
    allocated_bytes: u64,
    free_stacks: u32,
    acquisitions: u64,
    reuses: u64,
    large_acquisitions: u64,
};

pub const ProcStats = struct {
    created: u32,
    in_use: u32,
    peak: u32,
    chunks: u32,
    max: u32,
};

/// Estimated memory attributed to a process: the proc struct itself, its fiber
/// stack, arena capacity, envelopes and logical queued bytes. Shared payloads
/// count once per queued delivery; this is not a measurement of physical RSS.
pub fn procMemoryEstimate(p: *const Proc) u64 {
    const arena_bytes: u64 = p.arena_state.queryCapacity();
    return @sizeOf(Proc) + @as(u64, p.stack.len) + arena_bytes +
        @as(u64, p.mb_count) * @sizeOf(Msg) + p.mailbox_payload_bytes +
        @as(u64, p.links.items.len) * @sizeOf(Pid);
}

pub const Node = struct {
    alloc: Allocator,
    io: std.Io,
    id: u32,
    name: []const u8,
    cookie: []const u8,
    options: NodeOptions,
    log: log_mod.Logger,
    metrics: metrics_mod.Metrics,
    dist: dist_mod.Manager,
    modules: hotload_mod.Registry,
    placement_mu: std.Io.Mutex = .init,
    placement_revisions: std.StringHashMapUnmanaged(u64) = .empty,
    application_agent_installed: std.atomic.Value(bool) = .init(false),
    persistent_term: terms.Cache,
    tables: @import("ets.zig").Registry = .{},
    registry: @import("registry.zig").Manager = .{},
    crashes: @import("crash_dump.zig").History,
    scheduler_idle_ns: u64 = 0,
    pg: @import("pg.zig").Manager = .{},
    events: events_mod.Manager = .{},
    created_ns: i96 = 0,
    shutting_down: std.atomic.Value(bool) = .init(false),

    ingress_mu: std.Io.Mutex = .init,
    ingress_cond: std.Io.Condition = .init,
    ingress: std.ArrayList(Command) = .empty,
    ingress_flag: std.atomic.Value(bool) = .init(false),

    sched_ctx: fiber.Context = undefined,
    sched_thread: ?std.Thread = null,
    procs: std.AutoHashMapUnmanaged(u64, *Proc) = .empty,
    names: std.StringHashMapUnmanaged(u64) = .empty,
    pending: std.AutoHashMapUnmanaged(Ref, *PendingCall) = .empty,
    proc_pool: ProcPool = undefined,
    msg_pool: MsgPool = undefined,
    stack_pool: StackPool = undefined,
    buffers: BufferPool = .{},
    run_head: ?*Proc = null,
    run_tail: ?*Proc = null,
    manual_ms: std.atomic.Value(u64) = .init(0),
    timer_sequence: u64 = 0,
    message_fault: ?MessageFault = null,
    delayed_head: ?*DelayedMessage = null,
    delayed_count: usize = 0,
    timers: std.ArrayList(*Timer) = .empty,
    send_timers: std.AutoHashMapUnmanaged(Ref, *SendTimer) = .empty,
    named_timers: std.StringHashMapUnmanaged(*SendTimer) = .empty,
    incarnation: u64,
    next_pid: u64 = 1,
    next_ref: std.atomic.Value(u64) = .init(1),
    stopping: bool = false,
    exiting: bool = false,
    shutdown_wait: ?*Wait(void) = null,

    pub fn init(alloc: Allocator, io: std.Io, name: []const u8, opts: NodeOptions) !*Node {
        if (opts.stack_bytes < 1024 or opts.stack_bytes % 16 != 0) return error.InvalidArgument;
        var seed: [8]u8 = undefined;
        try io.randomSecure(&seed);
        const incarnation = std.mem.readInt(u64, &seed, .little) | 1;
        const crashes = try @import("crash_dump.zig").History.init(alloc, opts.crash_capacity);
        errdefer alloc.free(crashes.slots);
        const name_copy = try alloc.dupe(u8, name);
        errdefer alloc.free(name_copy);
        const cookie_copy = try alloc.dupe(u8, opts.cookie);
        errdefer alloc.free(cookie_copy);
        const self = try alloc.create(Node);
        errdefer alloc.destroy(self);
        self.* = .{
            .alloc = alloc,
            .io = io,
            .id = nodeId(name),
            .incarnation = incarnation,
            // Randomize the counter ranges across restarts without changing
            // Pid or EDF layout. Leave the high bit free for counter growth.
            .next_pid = incarnation >> 1 | 1,
            .next_ref = .init(incarnation >> 1 | 1),
            .name = name_copy,
            .cookie = cookie_copy,
            .options = opts,
            .persistent_term = terms.Cache.init(alloc, io, opts.persistent_term),
            .crashes = crashes,
            .log = log_mod.Logger.initOptions(alloc, io, opts.log_level, opts.log_sink, opts.logging),
            .metrics = metrics_mod.Metrics.init(alloc),
            .dist = undefined,
            .modules = hotload_mod.Registry.init(alloc, io),
            .created_ns = std.Io.Timestamp.now(io, .awake).nanoseconds,
        };
        errdefer {
            self.modules.deinit();
            self.metrics.deinit();
            self.log.deinit();
        }
        self.proc_pool = ProcPool.init(alloc, opts.max_procs);
        errdefer self.proc_pool.deinit();
        self.msg_pool = try MsgPool.init(alloc, opts.envelope_max);
        errdefer self.msg_pool.deinit(alloc);
        self.stack_pool = StackPool.init(alloc, opts.stack_bytes);
        errdefer self.stack_pool.deinit();
        self.buffers = try BufferPool.init(alloc);
        errdefer self.buffers.deinit(alloc);
        const initial_cap: u32 = @min(opts.max_procs, 256);
        try self.procs.ensureTotalCapacity(alloc, initial_cap);
        errdefer self.procs.deinit(alloc);
        try self.names.ensureTotalCapacity(alloc, initial_cap);
        errdefer self.names.deinit(alloc);
        try self.pending.ensureTotalCapacity(alloc, initial_cap);
        errdefer self.pending.deinit(alloc);
        try self.timers.ensureTotalCapacity(alloc, 32);
        errdefer self.timers.deinit(alloc);
        try self.send_timers.ensureTotalCapacity(alloc, 16);
        errdefer self.send_timers.deinit(alloc);
        try self.named_timers.ensureTotalCapacity(alloc, 16);
        errdefer self.named_timers.deinit(alloc);
        try self.dist.init(self, opts.listen);
        errdefer self.dist.deinit();
        registerGlobal(self);
        errdefer unregisterGlobal(self.id, self);
        // glibc's pthread_create returns EINVAL for small requested stacks
        // (256 KiB fails on ubuntu-latest's glibc), so keep a comfortable margin.
        self.sched_thread = try std.Thread.spawn(.{ .allocator = alloc, .stack_size = thread_stack_bytes }, schedulerMain, .{self});
        return self;
    }

    pub fn deinit(self: *Node) void {
        self.shutting_down.store(true, .release);
        self.dist.beginShutdown();
        if (self.sched_thread) |t| {
            var w: Wait(void) = .{};
            self.post(.{ .shutdown = .{ .wait = &w } });
            w.wait(self.io);
            self.dist.deinit();
            self.post(.{ .exit_loop = .{} });
            t.join();
            self.sched_thread = null;
        } else {
            self.dist.deinit();
        }
        var placement_names = self.placement_revisions.keyIterator();
        while (placement_names.next()) |name| self.alloc.free(name.*);
        self.placement_revisions.deinit(self.alloc);
        self.persistent_term.deinit();
        self.tables.deinit(self.alloc);
        self.registry.deinit(self.alloc);
        self.crashes.deinit(self.alloc);
        self.pg.deinit(self.alloc);
        self.events.deinit(self);
        self.ingress.deinit(self.alloc);
        var st_it = self.send_timers.valueIterator();
        while (st_it.next()) |stp| self.freeSendTimerFields(stp.*);
        self.send_timers.deinit(self.alloc);
        self.named_timers.deinit(self.alloc);
        self.timers.deinit(self.alloc);
        self.pending.deinit(self.alloc);
        self.names.deinit(self.alloc);
        self.procs.deinit(self.alloc);
        self.buffers.deinit(self.alloc);
        self.msg_pool.deinit(self.alloc);
        self.proc_pool.deinit();
        self.stack_pool.deinit();
        self.modules.deinit();
        self.metrics.deinit();
        self.log.deinit();
        unregisterGlobal(self.id, self);
        self.alloc.free(self.name);
        self.alloc.free(self.cookie);
        self.alloc.destroy(self);
    }

    fn onScheduler(self: *const Node) bool {
        return current_scheduler == self;
    }

    pub fn newRef(self: *Node) Ref {
        return self.next_ref.fetchAdd(1, .monotonic);
    }

    /// Run `func(self, ctx)` on the scheduler thread and wait for it to finish.
    /// Introspection uses this to read the process table and other scheduler-owned
    /// state without racing the scheduler.
    pub fn runOnScheduler(self: *Node, func: *const fn (*Node, *anyopaque) void, ctx: *anyopaque) void {
        if (self.onScheduler()) {
            func(self, ctx);
            return;
        }
        var w: Wait(void) = .{};
        self.post(.{ .inspect = .{ .func = func, .ctx = ctx, .wait = &w } });
        w.wait(self.io);
    }

    // ---- timers -------------------------------------------------------

    /// Send `value` to `target` after `after_ms` milliseconds. Returns a timer
    /// id usable with `cancelTimer`. The message is delivered as `.send`
    /// (gen_server `handle_info`).
    pub fn sendAfter(self: *Node, after_ms: u64, target: SendTarget, value: anytype) !Ref {
        return self.scheduleTimerApi(after_ms, 0, null, target, value, currentPid(self));
    }

    /// Like `sendAfter` with a local registered process name.
    pub fn sendAfterByName(self: *Node, after_ms: u64, name: []const u8, value: anytype) !Ref {
        return self.sendAfter(after_ms, .{ .name = .{ .node = self.id, .name = name } }, value);
    }

    /// Send `value` to `target` every `period_ms` milliseconds until cancelled.
    pub fn sendEvery(self: *Node, period_ms: u64, target: SendTarget, value: anytype) !Ref {
        return self.scheduleTimerApi(period_ms, period_ms, null, target, value, currentPid(self));
    }

    /// Start (or replace) a named timer. The message is sent after `after_ms`
    /// and, when `repeat_ms > 0`, again every `repeat_ms` milliseconds.
    pub fn startTimer(self: *Node, name: []const u8, after_ms: u64, repeat_ms: u64, target: SendTarget, value: anytype) !Ref {
        return self.scheduleTimerApi(after_ms, repeat_ms, name, target, value, currentPid(self));
    }

    /// Start a named periodic timer targeting `target` every `interval_ms`.
    pub fn startNamedTimer(self: *Node, name: []const u8, interval_ms: u64, target: SendTarget, value: anytype) !Ref {
        return self.startTimer(name, interval_ms, interval_ms, target, value);
    }

    fn scheduleTimerApi(self: *Node, after_ms: u64, repeat_ms: u64, name: ?[]const u8, target: SendTarget, value: anytype, from: Pid) !Ref {
        const Ctx = struct {
            after_ms: u64,
            repeat_ms: u64,
            name: ?[]const u8,
            target: SendTarget,
            bytes: []u8,
            from: Pid,
            result: anyerror!Ref = error.Unexpected,

            fn run(node: *Node, raw: *anyopaque) void {
                const c: *@This() = @ptrCast(@alignCast(raw));
                c.result = node.scheduleSendTimer(c.after_ms, c.repeat_ms, c.name, c.target, c.bytes, c.from);
            }
        };
        const bytes = try edf.encode(self.alloc, value);
        var ctx = Ctx{ .after_ms = after_ms, .repeat_ms = repeat_ms, .name = name, .target = target, .bytes = bytes, .from = from };
        self.runOnScheduler(Ctx.run, @ptrCast(&ctx));
        return ctx.result;
    }

    fn scheduleSendTimer(self: *Node, after_ms: u64, repeat_ms: u64, name: ?[]const u8, target: SendTarget, bytes: []u8, from: Pid) !Ref {
        const st = try self.alloc.create(SendTimer);
        st.* = .{ .id = self.newRef(), .payload = bytes, .from = from, .repeat_ms = repeat_ms };
        errdefer {
            if (st.payload.len > 0) self.alloc.free(st.payload);
            if (st.name) |n| self.alloc.free(n);
            switch (st.target) {
                .pid => {},
                .name => |n| self.alloc.free(n.name),
            }
            self.alloc.destroy(st);
        }
        if (name) |n| st.name = try self.alloc.dupe(u8, n);
        switch (target) {
            .pid => |p| st.target = .{ .pid = p },
            .name => |n| {
                const copy = try self.alloc.dupe(u8, n.name);
                st.target = .{ .name = .{ .node = n.node, .name = copy } };
            },
        }
        if (st.name) |n| {
            if (self.named_timers.get(n)) |old| self.destroySendTimer(old);
        }
        try self.send_timers.put(self.alloc, st.id, st);
        errdefer _ = self.send_timers.remove(st.id);
        if (st.name) |n| {
            try self.named_timers.put(self.alloc, n, st);
            errdefer _ = self.named_timers.remove(n);
        }
        st.timer = .{
            .deadline_ns = timerNowNs(self) + @as(i96, @intCast(after_ms)) * std.time.ns_per_ms,
            .ptr = @ptrCast(st),
            .pending = true,
            .kind = .send_timer,
        };
        self.pushTimer(&st.timer);
        if (st.timer.heap_index == std.math.maxInt(usize)) return error.OutOfMemory;
        return st.id;
    }

    /// Cancel a timer returned by `sendAfter`/`sendEvery`/`startTimer`.
    pub fn cancelTimer(self: *Node, id: Ref) bool {
        const Ctx = struct {
            id: Ref,
            result: bool = false,
            fn run(node: *Node, raw: *anyopaque) void {
                const c: *@This() = @ptrCast(@alignCast(raw));
                c.result = node.cancelTimerById(c.id);
            }
        };
        var ctx = Ctx{ .id = id };
        self.runOnScheduler(Ctx.run, @ptrCast(&ctx));
        return ctx.result;
    }

    /// Cancel the named timer `name`; returns false if it does not exist.
    pub fn cancelNamedTimer(self: *Node, name: []const u8) bool {
        const Ctx = struct {
            name: []const u8,
            result: bool = false,
            fn run(node: *Node, raw: *anyopaque) void {
                const c: *@This() = @ptrCast(@alignCast(raw));
                const st = node.named_timers.get(c.name) orelse return;
                c.result = node.cancelTimerById(st.id);
            }
        };
        var ctx = Ctx{ .name = name };
        self.runOnScheduler(Ctx.run, @ptrCast(&ctx));
        return ctx.result;
    }

    /// Remaining time and interval for a named timer, or null if absent.
    pub fn readNamedTimer(self: *Node, name: []const u8) ?TimerInfo {
        const Ctx = struct {
            name: []const u8,
            result: ?TimerInfo = null,
            fn run(node: *Node, raw: *anyopaque) void {
                const c: *@This() = @ptrCast(@alignCast(raw));
                const st = node.named_timers.get(c.name) orelse return;
                const now = timerNowNs(node);
                const remaining: u64 = if (st.timer.deadline_ns > now)
                    @intCast(@divTrunc(st.timer.deadline_ns - now, std.time.ns_per_ms))
                else
                    0;
                c.result = .{ .id = st.id, .remaining_ms = remaining, .interval_ms = st.repeat_ms };
            }
        };
        var ctx = Ctx{ .name = name };
        self.runOnScheduler(Ctx.run, @ptrCast(&ctx));
        return ctx.result;
    }

    fn cancelTimerById(self: *Node, id: Ref) bool {
        const st = self.send_timers.get(id) orelse return false;
        self.destroySendTimer(st);
        return true;
    }

    fn destroySendTimer(self: *Node, st: *SendTimer) void {
        self.detachTimerIfSet(&st.timer);
        _ = self.send_timers.remove(st.id);
        if (st.name) |n| _ = self.named_timers.remove(n);
        self.freeSendTimerFields(st);
    }

    fn freeSendTimerFields(self: *Node, st: *SendTimer) void {
        if (st.payload.len > 0) self.alloc.free(st.payload);
        if (st.name) |n| self.alloc.free(n);
        switch (st.target) {
            .pid => {},
            .name => |n| self.alloc.free(n.name),
        }
        self.alloc.destroy(st);
    }

    fn fireSendTimer(self: *Node, st: *SendTimer) void {
        const to: ?Pid = switch (st.target) {
            .pid => |p| if (p.node == self.id) p else null,
            .name => |n| if (n.node == self.id) self.whereisDirect(n.name) else null,
        };
        if (to) |pid| {
            const bytes: ?[]u8 = if (st.repeat_ms > 0) blk: {
                if (st.payload.len == 0) break :blk null;
                break :blk self.alloc.dupe(u8, st.payload) catch return;
            } else blk: {
                const p = st.payload;
                st.payload = st.payload[0..0];
                break :blk if (p.len > 0) p else null;
            };
            const msg = self.newMsg(.send, st.from, pid, 0, bytes, null) orelse {
                if (bytes) |b| {
                    if (b.len > 0) self.alloc.free(b);
                }
                _ = self.metrics.drops.fetchAdd(1, .monotonic);
                return;
            };
            _ = self.enqueueMsgLocal(pid, msg);
        } else {
            _ = self.metrics.drops.fetchAdd(1, .monotonic);
        }
    }

    fn post(self: *Node, cmd: Command) void {
        self.ingress_mu.lockUncancelable(self.io);
        self.ingress.append(self.alloc, cmd) catch {
            self.ingress_mu.unlock(self.io);
            return;
        };
        // One scheduler drains the entire queue under ingress_mu. Only the
        // empty-to-nonempty transition can require a wakeup.
        if (self.ingress.items.len == 1) {
            self.ingress_flag.store(true, .release);
            self.ingress_cond.signal(self.io);
        }
        self.ingress_mu.unlock(self.io);
    }

    pub fn spawn(self: *Node, behavior: Behavior, opts: SpawnOptions) !Pid {
        if (self.onScheduler()) return self.spawnDirect(behavior, opts);
        var w: Wait(anyerror!Pid) = .{};
        self.post(.{ .spawn = .{ .behavior = behavior, .opts = opts, .wait = &w } });
        return w.wait(self.io);
    }

    fn spawnDirect(self: *Node, behavior: Behavior, opts: SpawnOptions) !Pid {
        if (self.stopping) return error.ShuttingDown;
        const p = self.proc_pool.acquire() orelse return error.OutOfMemory;
        errdefer self.proc_pool.release(p);
        var name_copy: ?[]const u8 = null;
        if (opts.name) |n| {
            if (n.len > p.name_buf.len) return error.NameTooLong;
            @memcpy(p.name_buf[0..n.len], n);
            name_copy = p.name_buf[0..n.len];
            if (self.names.contains(name_copy.?)) return error.NameTaken;
        }
        if (opts.stack_bytes) |sb| {
            if (sb < 1024 or sb % 16 != 0) return error.InvalidArgument;
        }
        const stack = try self.stack_pool.acquire(opts.stack_bytes);
        errdefer self.stack_pool.release(stack);
        const id = self.next_pid;
        self.next_pid += 1;
        const pool_idx = p.pool_idx;
        p.* = .{
            .node = self,
            .io = self.io,
            .pid = .{ .node = self.id, .id = id },
            .name = name_copy,
            .behavior = behavior,
            .trap_exit = opts.trap_exit,
            .stack = stack,
            .send_priority = opts.send_priority,
            .mailbox_max = opts.mailbox_max,
            .pool_idx = pool_idx,
            .parent = if (current_proc) |cp| (if (cp.node == self) cp.pid else Pid.zero) else Pid.zero,
            .created_ns = nowNs(self),
        };
        p.arena_state = std.heap.ArenaAllocator.init(self.alloc);
        p.fiber_entry = .{ .func = procFiberMain, .arg = p };
        const top: [*]u8 = stack.ptr + stack.len;
        p.ctx = fiber.initContext(top, &p.fiber_entry);
        self.procs.put(self.alloc, id, p) catch |err| {
            p.arena_state.deinit();
            return err;
        };
        if (name_copy) |n| {
            self.names.put(self.alloc, n, id) catch |err| {
                _ = self.procs.remove(id);
                p.arena_state.deinit();
                return err;
            };
        }
        p.state = .runnable;
        self.pushRun(p);
        if (name_copy) |n| self.registry.changed(self, n, p.pid, .registered);
        _ = self.metrics.spawned.fetchAdd(1, .monotonic);
        self.log.debug("spawn {any} name={s}", .{ p.pid, p.name orelse "-" });
        return p.pid;
    }

    /// Scheduler-only snapshot. External callers use inspect.nodeInfo.
    pub fn payloadPoolStats(self: *const Node) PayloadPoolStats {
        var stats = PayloadPoolStats{
            .classes = undefined,
            .fallback_allocations = self.buffers.fallback_allocations,
            .fallback_bytes = self.buffers.fallback_bytes,
            .envelope_exhausted = self.buffers.envelope_exhausted,
        };
        for (&stats.classes, self.buffers.classes) |*out, c| {
            out.* = .{ .block_bytes = c.block_size, .capacity = @intCast(c.next.len), .in_use = c.in_use, .peak = c.peak, .exhausted = c.exhausted };
        }
        return stats;
    }

    pub fn stackStats(self: *const Node) StackStats {
        return .{
            .slabs = self.stack_pool.slab_count,
            .slab_stacks = self.stack_pool.slab_stacks,
            .allocated_bytes = self.stack_pool.allocated_bytes,
            .free_stacks = @intCast(self.stack_pool.free.items.len),
            .acquisitions = self.stack_pool.acquisitions,
            .reuses = self.stack_pool.reuses,
            .large_acquisitions = self.stack_pool.large_acquisitions,
        };
    }

    pub fn procStats(self: *const Node) ProcStats {
        return .{
            .created = self.proc_pool.created,
            .in_use = self.proc_pool.in_use,
            .peak = self.proc_pool.peak,
            .chunks = @intCast(self.proc_pool.chunks.items.len),
            .max = self.proc_pool.max,
        };
    }

    pub fn isAlive(self: *Node, pid: Pid) bool {
        if (self.onScheduler()) return self.isAliveDirect(pid);
        var w: Wait(bool) = .{};
        self.post(.{ .is_alive = .{ .pid = pid, .wait = &w } });
        return w.wait(self.io);
    }

    fn isAliveDirect(self: *Node, pid: Pid) bool {
        if (pid.node != self.id) return false;
        const p = self.procs.get(pid.id) orelse return false;
        return p.alive.load(.acquire) and p.state != .finished;
    }

    pub fn lookupProc(self: *Node, pid: Pid) ?*Proc {
        if (pid.node != self.id) return null;
        return self.procs.get(pid.id);
    }

    pub fn whereis(self: *Node, name: []const u8) ?Pid {
        if (self.onScheduler()) return self.whereisDirect(name);
        var w: Wait(?Pid) = .{};
        self.post(.{ .whereis = .{ .name = name, .wait = &w } });
        return w.wait(self.io);
    }

    fn whereisDirect(self: *Node, name: []const u8) ?Pid {
        if (self.names.get(name)) |id| return .{ .node = self.id, .id = id };
        return null;
    }

    pub fn registerName(self: *Node, pid: Pid, name: []const u8) !void {
        if (self.onScheduler()) return self.registerNameDirect(pid, name);
        var w: Wait(anyerror!void) = .{};
        self.post(.{ .register_name = .{ .pid = pid, .name = name, .wait = &w } });
        return w.wait(self.io);
    }

    fn registerNameDirect(self: *Node, pid: Pid, name: []const u8) !void {
        if (pid.node != self.id) return error.NoProcess;
        const p = self.procs.get(pid.id) orelse return error.NoProcess;
        if (self.names.contains(name) or p.name != null) return error.NameTaken;
        if (name.len > p.name_buf.len) return error.NameTooLong;
        @memcpy(p.name_buf[0..name.len], name);
        const key = p.name_buf[0..name.len];
        try self.names.put(self.alloc, key, pid.id);
        p.name = key;
        self.registry.changed(self, key, pid, .registered);
    }

    pub fn unregisterName(self: *Node, name: []const u8) void {
        if (self.onScheduler()) return self.unregisterNameDirect(name);
        var w: Wait(void) = .{};
        self.post(.{ .unregister_name = .{ .name = name, .wait = &w } });
        w.wait(self.io);
    }

    fn unregisterNameDirect(self: *Node, name: []const u8) void {
        if (self.names.get(name)) |id| {
            if (self.procs.get(id)) |p| {
                if (p.name) |n| {
                    if (std.mem.eql(u8, n, name)) {
                        self.registry.changed(self, n, p.pid, .unregistered);
                        p.name = null;
                        p.exported = false;
                    }
                }
            }
            _ = self.names.remove(name);
        }
    }

    // ---- events -----------------------------------------------------------

    pub fn registerEvent(self: *Node, name: []const u8) !Ref {
        const owner = currentPid(self);
        if (self.onScheduler()) return self.events.register(self, name, owner);
        var w: Wait(anyerror!Ref) = .{};
        self.post(.{ .event_register = .{ .name = name, .owner = owner, .wait = &w } });
        return w.wait(self.io);
    }

    pub fn unregisterEvent(self: *Node, name: []const u8) void {
        if (self.onScheduler()) return self.events.unregister(self, name);
        var w: Wait(void) = .{};
        self.post(.{ .event_unregister = .{ .name = name, .wait = &w } });
        w.wait(self.io);
    }

    pub fn monitorEvent(self: *Node, pid: Pid, event: types.Event) !void {
        if (self.onScheduler()) return self.events.monitor(self, pid, event);
        var w: Wait(anyerror!void) = .{};
        self.post(.{ .event_monitor = .{ .pid = pid, .event = event, .wait = &w } });
        return w.wait(self.io);
    }

    pub fn demonitorEvent(self: *Node, pid: Pid, event: types.Event) void {
        if (self.onScheduler()) return self.events.demonitor(self, pid, event);
        var w: Wait(void) = .{};
        self.post(.{ .event_demonitor = .{ .pid = pid, .event = event, .wait = &w } });
        w.wait(self.io);
    }

    pub fn eventSendEncodedOwned(self: *Node, name: []const u8, token: Ref, from: Pid, bytes: []u8) !void {
        if (self.onScheduler()) return self.events.sendEncoded(self, name, token, from, bytes);
        var w: Wait(anyerror!void) = .{};
        self.post(.{ .event_send = .{ .name = name, .token = token, .from = from, .bytes = bytes, .wait = &w } });
        return w.wait(self.io);
    }

    pub fn eventRemoteSub(self: *Node, consumer_node: u32, name: []const u8) void {
        if (self.onScheduler()) {
            self.events.remoteSub(self, consumer_node, name);
            return;
        }
        const copy = self.alloc.dupe(u8, name) catch return;
        self.post(.{ .event_remote_sub = .{ .consumer_node = consumer_node, .name = copy } });
    }

    pub fn eventRemoteUnsub(self: *Node, consumer_node: u32, name: []const u8) void {
        if (self.onScheduler()) {
            self.events.remoteUnsub(self, consumer_node, name);
            return;
        }
        const copy = self.alloc.dupe(u8, name) catch return;
        self.post(.{ .event_remote_unsub = .{ .consumer_node = consumer_node, .name = copy } });
    }

    pub fn eventRemoteSubAck(self: *Node, name: []const u8) void {
        if (self.onScheduler()) {
            self.events.remoteSubAck(self, name);
            return;
        }
        const copy = self.alloc.dupe(u8, name) catch return;
        self.post(.{ .event_remote_sub_ack = .{ .name = copy } });
    }

    pub fn eventRemoteSend(self: *Node, event_node: u32, from: Pid, name: []const u8, payload: []const u8) void {
        const name_copy = self.alloc.dupe(u8, name) catch return;
        const payload_copy = self.alloc.dupe(u8, payload) catch {
            self.alloc.free(name_copy);
            return;
        };
        if (self.onScheduler()) {
            self.events.remoteDeliver(self, event_node, name_copy, from, payload_copy);
            return;
        }
        self.post(.{ .event_remote_send = .{ .from = from, .event_node = event_node, .name = name_copy, .payload = payload_copy } });
    }

    fn newMsg(self: *Node, kind: MsgKind, from: Pid, to: Pid, ref: Ref, payload: ?[]u8, lease: ?BufferLease) ?*Msg {
        if (self.msg_pool.acquire()) |m| {
            m.* = .{ .kind = kind, .from = from, .to = to, .ref = ref, .payload = payload, .lease = lease, .pooled = true };
            return m;
        }
        self.buffers.envelope_exhausted +%= 1;
        const m = self.alloc.create(Msg) catch return null;
        m.* = .{ .kind = kind, .from = from, .to = to, .ref = ref, .payload = payload, .lease = lease, .pooled = false };
        return m;
    }

    fn mailboxLimit(self: *Node, p: *const Proc) u32 {
        return p.mailbox_max orelse self.options.mailbox_max;
    }

    fn mbPopHead(p: *Proc) ?*Msg {
        var i: usize = MessagePriority.count;
        while (i > 0) {
            i -= 1;
            if (p.mb_heads[i]) |m| {
                p.mb_heads[i] = m.next;
                if (p.mb_heads[i] == null) p.mb_tails[i] = null;
                p.mb_counts[i] -= 1;
                p.mb_count -= 1;
                p.mailbox_payload_bytes -= m.payloadLen();
                m.next = null;
                return m;
            }
        }
        return null;
    }

    fn mbPopLowest(p: *Proc) ?*Msg {
        var i: usize = 0;
        while (i < MessagePriority.count) : (i += 1) {
            if (p.mb_heads[i]) |m| {
                p.mb_heads[i] = m.next;
                if (p.mb_heads[i] == null) p.mb_tails[i] = null;
                p.mb_counts[i] -= 1;
                p.mb_count -= 1;
                p.mailbox_payload_bytes -= m.payloadLen();
                m.next = null;
                return m;
            }
        }
        return null;
    }

    fn mbPushTail(p: *Proc, msg: *Msg) void {
        const lane = msg.priority.idx();
        msg.next = null;
        if (p.mb_tails[lane]) |t| {
            t.next = msg;
        } else {
            p.mb_heads[lane] = msg;
        }
        p.mb_tails[lane] = msg;
        p.mb_counts[lane] += 1;
        p.mb_count += 1;
        p.mailbox_payload_bytes += msg.payloadLen();
    }

    fn mbPushHead(p: *Proc, msg: *Msg) void {
        const lane = msg.priority.idx();
        msg.next = p.mb_heads[lane];
        p.mb_heads[lane] = msg;
        if (p.mb_tails[lane] == null) p.mb_tails[lane] = msg;
        p.mb_counts[lane] += 1;
        p.mb_count += 1;
        p.mailbox_payload_bytes += msg.payloadLen();
    }

    fn isControlMsg(p: *Proc, m: *const Msg) bool {
        return switch (m.kind) {
            .system, .stop => true,
            .exit => m.reason.isAbnormal() and !p.trap_exit,
            else => false,
        };
    }

    fn procHasControl(p: *Proc) bool {
        var lane: usize = MessagePriority.count;
        while (lane > 0) {
            lane -= 1;
            var cur = p.mb_heads[lane];
            while (cur) |m| : (cur = m.next) {
                if (isControlMsg(p, m)) return true;
            }
        }
        return false;
    }

    fn mbWake(self: *Node, p: *Proc) void {
        if (p.state == .waiting_mailbox or p.state == .waiting_select) {
            // A suspended process only wakes for control messages; normal
            // messages stay queued until resume.
            if (p.suspended and !procHasControl(p)) return;
            p.state = .runnable;
            self.pushRun(p);
        }
    }

    fn mbPopSuspended(p: *Proc) ?*Msg {
        var lane: usize = MessagePriority.count;
        while (lane > 0) {
            lane -= 1;
            var prev: ?*Msg = null;
            var cur = p.mb_heads[lane];
            while (cur) |m| {
                if (isControlMsg(p, m)) {
                    unlinkMsg(p, lane, prev, m);
                    return m;
                }
                prev = m;
                cur = m.next;
            }
        }
        return null;
    }

    fn admitMsg(self: *Node, p: *Proc) bool {
        const limit = self.mailboxLimit(p);
        if (limit == 0 or p.mb_count < limit) return true;
        switch (self.options.mailbox_overflow) {
            .drop_new => {
                _ = self.metrics.drops.fetchAdd(1, .monotonic);
                return false;
            },
            .drop_oldest => {
                if (mbPopLowest(p)) |old| self.releaseMsg(old);
                _ = self.metrics.drops.fetchAdd(1, .monotonic);
                return true;
            },
        }
    }

    const SelectOutcome = union(enum) { msg: *Msg, stop: *Msg, none };

    fn unlinkMsg(p: *Proc, lane: usize, prev: ?*Msg, m: *Msg) void {
        if (prev) |pv| {
            pv.next = m.next;
        } else {
            p.mb_heads[lane] = m.next;
        }
        if (p.mb_heads[lane] == null) p.mb_tails[lane] = null;
        p.mb_counts[lane] -= 1;
        p.mb_count -= 1;
        p.mailbox_payload_bytes -= m.payloadLen();
        m.next = null;
    }

    fn selectorMatches(msg: *const Msg, sel: ReceiveSelector) bool {
        if (sel.kind) |k| if (msg.kind != k) return false;
        if (sel.from) |f| if (!msg.from.eql(f)) return false;
        if (sel.ref) |r| if (msg.ref != r) return false;
        if (sel.priority) |pr| if (msg.priority != pr) return false;
        if (sel.match) |f| {
            const view = MessageView{
                .kind = msg.kind,
                .from = msg.from,
                .to = msg.to,
                .ref = msg.ref,
                .priority = msg.priority,
                .err = msg.err,
                .payload = if (msg.shared) |sp| sp.bytes else (msg.payload orelse &.{}),
                .reason = msg.reason,
            };
            if (!f(&view, sel.match_ctx)) return false;
        }
        return true;
    }

    fn findControl(p: *Proc) ?*Msg {
        var lane: usize = MessagePriority.count;
        while (lane > 0) {
            lane -= 1;
            var prev: ?*Msg = null;
            var cur = p.mb_heads[lane];
            while (cur) |m| {
                const is_stop = m.kind == .stop or (m.kind == .exit and m.reason.isAbnormal() and !p.trap_exit);
                if (is_stop) {
                    unlinkMsg(p, lane, prev, m);
                    return m;
                }
                prev = m;
                cur = m.next;
            }
        }
        return null;
    }

    fn findMatching(p: *Proc, sel: ReceiveSelector) ?*Msg {
        var lane: usize = MessagePriority.count;
        while (lane > 0) {
            lane -= 1;
            const lane_prio: MessagePriority = @fromBackingInt(@intCast(@as(u8, @intCast(lane))));
            if (sel.priority) |pr| if (pr != lane_prio) continue;
            var prev: ?*Msg = null;
            var cur = p.mb_heads[lane];
            while (cur) |m| {
                if (selectorMatches(m, sel)) {
                    unlinkMsg(p, lane, prev, m);
                    return m;
                }
                prev = m;
                cur = m.next;
            }
        }
        return null;
    }

    fn applyControlStop(self: *Node, p: *Proc, m: *Msg) void {
        p.stop_reason.deinit(self.alloc);
        p.stop_reason = m.reason;
        m.reason = .{};
        p.stop_requested = true;
        self.releaseMsg(m);
    }

    fn pushMsgLocal(self: *Node, p: *Proc, msg: *Msg) bool {
        // Remote terminal signals are backed by an existing relation, not
        // ordinary traffic. Losing one leaves a supervisor waiting forever.
        const terminal = (msg.kind == .down or msg.kind == .exit) and msg.from.node != self.id;
        if (!terminal and !self.admitMsg(p)) {
            self.releaseMsg(msg);
            return false;
        }
        mbPushTail(p, msg);
        self.mbWake(p);
        return true;
    }

    fn releaseMsg(self: *Node, m: *Msg) void {
        if (m.shared) |sp| {
            sp.release();
        } else if (m.payload) |b| {
            if (m.lease) |l| {
                self.buffers.release(l);
            } else if (b.len > 0) self.alloc.free(b);
        }
        m.reason.deinit(self.alloc);
        if (m.pooled) self.msg_pool.release(m) else self.alloc.destroy(m);
    }

    fn adoptEnvelope(self: *Node, env: *Envelope) ?*Msg {
        const payload: ?[]u8 = switch (env.payload) {
            .none => null,
            .bytes => |b| b,
        };
        env.payload = .none;
        const reason = env.reason;
        env.reason = .{};
        const m = self.newMsg(env.kind, env.from, env.to, env.ref, payload, null) orelse {
            if (payload) |b| {
                if (b.len > 0) self.alloc.free(b);
            }
            var r = reason;
            r.deinit(self.alloc);
            return null;
        };
        m.reason = reason;
        m.priority = env.priority;
        m.err = env.err;
        env.kind = .system;
        env.from = Pid.zero;
        env.to = Pid.zero;
        env.ref = 0;
        env.priority = .normal;
        env.err = 0;
        return m;
    }

    pub fn enqueue(self: *Node, to: Pid, env: Envelope) bool {
        if (self.onScheduler()) return self.enqueueEnvelopeDirect(to, env);
        var w: Wait(bool) = .{};
        self.post(.{ .enqueue = .{ .env = env, .wait = &w } });
        return w.wait(self.io);
    }

    fn enqueueEnvelopeDirect(self: *Node, to: Pid, env_in: Envelope) bool {
        var env = env_in;
        if (to.node != self.id) {
            const ok = self.dist.sendEnvelope(to, env);
            if (ok) _ = self.metrics.remote_sent.fetchAdd(1, .monotonic);
            return ok;
        }
        const msg = self.adoptEnvelope(&env) orelse {
            _ = self.metrics.drops.fetchAdd(1, .monotonic);
            return false;
        };
        return self.enqueueMsgLocal(to, msg);
    }

    pub fn enqueueLocal(self: *Node, to: Pid, env: Envelope) bool {
        if (self.onScheduler()) {
            var e = env;
            if (to.node != self.id) {
                e.deinit(self.alloc);
                return false;
            }
            const msg = self.adoptEnvelope(&e) orelse {
                _ = self.metrics.drops.fetchAdd(1, .monotonic);
                return false;
            };
            return self.enqueueMsgLocal(to, msg);
        }
        var w: Wait(bool) = .{};
        self.post(.{ .enqueue = .{ .env = env, .wait = &w } });
        return w.wait(self.io);
    }

    pub const max_delayed_messages = 256;

    /// The scheduler owns both the rule and delayed payloads. Once intercepted,
    /// delivery bypasses subsequent rules and still observes mailbox limits.
    fn interceptMessage(self: *Node, p: *Proc, msg: *Msg) ?bool {
        const rule = self.message_fault orelse return null;
        if (!rule.target.eql(p.pid)) return null;
        switch (rule.kind) {
            .send => if (msg.kind != .send) return null,
            .cast => if (msg.kind != .cast) return null,
        }
        switch (rule.action) {
            .drop => {
                self.releaseMsg(msg);
                _ = self.metrics.drops.fetchAdd(1, .monotonic);
            },
            .delay_ms => |ms| self.delayMessage(msg, ms) catch {
                self.releaseMsg(msg);
                _ = self.metrics.drops.fetchAdd(1, .monotonic);
                return false;
            },
        }
        if (rule.remaining == 1) {
            p.fault_armed = false;
            self.message_fault = null;
        } else self.message_fault.?.remaining -= 1;
        return true;
    }

    fn delayMessage(self: *Node, msg: *Msg, ms: u32) !void {
        if (self.delayed_count >= max_delayed_messages) return error.TooManyDelayed;
        const d = try self.alloc.create(DelayedMessage);
        errdefer self.alloc.destroy(d);
        d.* = .{
            .timer = .{ .kind = .delayed_message, .ptr = d, .deadline_ns = timerNowNs(self) + @as(i96, ms) * std.time.ns_per_ms },
            .msg = msg,
            .next = self.delayed_head,
        };
        self.pushTimer(&d.timer);
        if (d.timer.heap_index == std.math.maxInt(usize)) return error.OutOfMemory;
        self.delayed_head = d;
        self.delayed_count += 1;
    }

    fn removeDelayed(self: *Node, cursor: *?*DelayedMessage, deliver: bool) void {
        const d = cursor.*.?;
        cursor.* = d.next;
        self.delayed_count -= 1;
        self.detachTimerIfSet(&d.timer);
        const msg = d.msg;
        self.alloc.destroy(d);
        if (deliver) {
            if (self.lookupProc(msg.to)) |p| {
                _ = self.pushMsgLocal(p, msg);
                return;
            }
        }
        self.releaseMsg(msg);
    }

    noinline fn enqueueWithFault(self: *Node, p: *Proc, msg: *Msg) bool {
        const from = msg.from;
        msg.to = p.pid;
        const accepted = self.interceptMessage(p, msg) orelse self.pushMsgLocal(p, msg);
        if (accepted) {
            self.noteMessageOut(from);
            _ = self.metrics.messages_sent.fetchAdd(1, .monotonic);
        }
        return accepted;
    }

    fn enqueueMsgLocal(self: *Node, to: Pid, msg: *Msg) bool {
        const p = self.procs.get(to.id) orelse {
            _ = self.metrics.drops.fetchAdd(1, .monotonic);
            self.releaseMsg(msg);
            return false;
        };
        const live = p.alive.load(.acquire) and p.state != .finished;
        if (!live or p.fault_armed) {
            @branchHint(.unlikely);
            if (live) return self.enqueueWithFault(p, msg);
            _ = self.metrics.drops.fetchAdd(1, .monotonic);
            self.releaseMsg(msg);
            return false;
        }
        if (!self.pushMsgLocal(p, msg)) return false;
        self.noteMessageOut(msg.from);
        _ = self.metrics.messages_sent.fetchAdd(1, .monotonic);
        return true;
    }

    fn noteMessageOut(self: *Node, from: Pid) void {
        if (from.node != self.id or from.id == 0) return;
        if (self.procs.get(from.id)) |sp| {
            if (sp.alive.load(.acquire)) sp.messages_out += 1;
        }
    }

    /// Enqueue an event message that shares a ref-counted encoded payload.
    pub fn enqueueEventShared(self: *Node, to: Pid, from: Pid, shared: *SharedPayload) bool {
        if (to.node != self.id) return false;
        const p = self.procs.get(to.id) orelse {
            _ = self.metrics.drops.fetchAdd(1, .monotonic);
            return false;
        };
        if (!p.alive.load(.acquire) or p.state == .finished) {
            _ = self.metrics.drops.fetchAdd(1, .monotonic);
            return false;
        }
        if (!self.admitMsg(p)) return false;
        const msg = self.newMsg(.event, from, to, 0, null, null) orelse {
            _ = self.metrics.drops.fetchAdd(1, .monotonic);
            return false;
        };
        shared.retain();
        msg.shared = shared;
        msg.priority = .normal;
        mbPushTail(p, msg);
        self.mbWake(p);
        self.noteMessageOut(from);
        _ = self.metrics.messages_sent.fetchAdd(1, .monotonic);
        return true;
    }

    pub fn deliverIncoming(self: *Node, env: Envelope) void {
        self.deliverOnConnection(env, 0);
    }

    pub fn deliverOnConnection(self: *Node, env: Envelope, connection: u64) void {
        _ = self.metrics.remote_received.fetchAdd(1, .monotonic);
        if (self.onScheduler()) {
            self.deliverEnvDirect(env, connection);
            return;
        }
        self.post(.{ .deliver_env = .{ .env = env, .connection = connection } });
    }

    fn deliverEnvDirect(self: *Node, env_in: Envelope, connection: u64) void {
        var env = env_in;
        switch (env.kind) {
            .reply => {
                if (connection != 0) {
                    const slot = self.pending.get(env.ref) orelse return env.deinit(self.alloc);
                    if (slot.control != null or slot.target.node != env.from.node or slot.connection != connection) return env.deinit(self.alloc);
                    slot.remote_failed = env.err == 2;
                }
                const err: ?CallError = if (env.err != 0) error.NoProcess else null;
                const payload = env.payload;
                env.payload = .none;
                const r = env.ref;
                env.deinit(self.alloc);
                self.completePendingByRef(r, payload, err);
            },
            else => {
                _ = self.enqueueEnvelopeDirect(env.to, env);
            },
        }
    }

    fn encodeValue(self: *Node, value: anytype) !PayloadBuf {
        if (self.onScheduler()) return self.encodePooled(value);
        const bytes = try edf.encode(self.alloc, value);
        return .{ .bytes = bytes, .lease = null };
    }

    fn encodePooled(self: *Node, value: anytype) !PayloadBuf {
        if (self.buffers.classes.len > 0) {
            const c = &self.buffers.classes[0];
            if (c.acquire()) |idx| {
                const blk = c.block(idx);
                if (edf.encodeInto(blk, value)) |bytes| {
                    return .{ .bytes = bytes, .lease = .{ .class = 0, .index = idx } };
                } else |err| switch (err) {
                    error.BufferTooSmall => c.release(idx),
                    else => {
                        c.release(idx);
                        return err;
                    },
                }
            }
        }
        const size = try edf.encodedSize(value);
        if (self.buffers.acquireAtLeast(size)) |ab| {
            errdefer self.buffers.release(ab.lease);
            const bytes = try edf.encodeInto(ab.buf, value);
            return .{ .bytes = bytes, .lease = ab.lease };
        }
        const buf = try self.alloc.alloc(u8, size);
        errdefer self.alloc.free(buf);
        self.buffers.fallback_allocations +%= 1;
        self.buffers.fallback_bytes +%= size;
        _ = try edf.encodeInto(buf, value);
        return .{ .bytes = buf, .lease = null };
    }

    fn releaseReq(self: *Node, bytes: ?[]u8, lease: ?BufferLease) void {
        if (lease) |l| {
            self.buffers.release(l);
        } else if (bytes) |b| {
            if (b.len > 0) self.alloc.free(b);
        }
    }

    pub fn callPayload(self: *Node, caller: Pid, to: Pid, req_payload: Payload, timeout_ms: u32) CallError!Payload {
        return self.callPayloadTo(caller, .{ .pid = to }, req_payload, timeout_ms);
    }

    pub fn callPayloadTo(self: *Node, _: Pid, target: SendTarget, req_payload: Payload, timeout_ms: u32) CallError!Payload {
        const req_bytes: ?[]u8 = switch (req_payload) {
            .none => null,
            .bytes => |b| b,
        };
        var resp = try self.callRaw(null, target, req_bytes, null, timeout_ms, .normal, .call);
        if (resp.lease != null) {
            const bytes = self.alloc.dupe(u8, resp.payload.bytes) catch {
                resp.release(self);
                return error.NoProcess;
            };
            resp.release(self);
            return .{ .bytes = bytes };
        }
        return resp.payload;
    }

    /// A dedicated frame, never a user-addressable mailbox name. Only the
    /// distribution manager can interpret the payload as a control request.
    pub fn controlCall(self: *Node, id: u32, bytes: []u8, timeout_ms: u32) !Payload {
        if (id == self.id) {
            self.alloc.free(bytes);
            return error.InvalidTarget;
        }
        const resp = try self.callRaw(null, .{ .pid = .{ .node = id } }, bytes, null, timeout_ms, .normal, .system);
        return resp.payload;
    }

    pub fn controlReply(self: *Node, peer: u32, connection: u64, ref: Ref, result: remote.Result) void {
        const slot = self.pending.get(ref) orelse return;
        if (slot.connection != connection or slot.target.node != peer) return;
        const attachment = slot.control orelse return;
        if (result.status == .ok and (result.pid.node != peer or result.pid.id == 0)) return;
        const bytes = edf.encode(self.alloc, .{ .ref = ref, .result = result }) catch {
            self.dist.abortPeer(peer);
            return self.completePendingByRef(ref, .none, error.TargetDown);
        };
        if (result.status == .ok) remote.attach(self, attachment, result.pid, ref) catch {
            self.alloc.free(bytes);
            self.dist.abortPeer(peer);
            return self.completePendingByRef(ref, .none, error.TargetDown);
        };
        self.completePendingByRef(ref, .{ .bytes = bytes }, null);
    }

    fn callRaw(self: *Node, scratch: ?*ReplyScratch, target: SendTarget, req_bytes: ?[]u8, req_lease: ?BufferLease, timeout_ms: u32, priority: MessagePriority, kind: MsgKind) CallError!Response {
        const started = nowNs(self);
        defer self.metrics.sync_call_latency.observe(@intCast(nowNs(self) - started));
        if (self.onScheduler()) {
            const p = current_proc orelse {
                self.releaseReq(req_bytes, req_lease);
                return error.NoProcess;
            };
            if (p.node != self) {
                self.releaseReq(req_bytes, req_lease);
                return error.NoProcess;
            }
            return self.fiberCall(p, target, req_bytes, req_lease, timeout_ms, priority, kind);
        }
        return self.externalCall(scratch, target, req_bytes, req_lease, timeout_ms, priority, kind);
    }

    fn remoteCallSend(self: *Node, slot: *PendingCall, target: SendTarget, from: Pid, ref: Ref, req_bytes: ?[]u8, req_lease: ?BufferLease, kind: MsgKind) bool {
        var heap: []u8 = &.{};
        if (req_lease != null) {
            const b = self.alloc.dupe(u8, req_bytes orelse &.{}) catch {
                self.releaseReq(req_bytes, req_lease);
                return false;
            };
            self.releaseReq(req_bytes, req_lease);
            heap = b;
        } else if (req_bytes) |b| {
            heap = b;
        }
        return self.dist.sendCall(slot, from, ref, kind, heap, switch (target) {
            .name => |n| .{ .name = n.name },
            .pid => |p| .{ .pid = p },
        });
    }

    fn fiberCall(self: *Node, p: *Proc, target: SendTarget, req_bytes: ?[]u8, req_lease: ?BufferLease, timeout_ms: u32, priority: MessagePriority, kind: MsgKind) CallError!Response {
        var local_pid: ?Pid = null;
        var is_remote = false;
        var pending_target: Pid = Pid.zero;
        switch (target) {
            .pid => |to| {
                if (to.node == self.id) local_pid = to else is_remote = true;
                pending_target = to;
            },
            .name => |n| {
                if (n.node == self.id) {
                    local_pid = self.whereisDirect(n.name) orelse {
                        self.releaseReq(req_bytes, req_lease);
                        return error.NoProcess;
                    };
                    pending_target = local_pid.?;
                } else {
                    is_remote = true;
                    pending_target = .{ .node = n.node, .id = 0 };
                }
            },
        }
        const ref = self.newRef();
        var slot = PendingCall{ .ref = ref, .target = pending_target, .waiter = .{ .fiber = p } };
        self.pending.put(self.alloc, ref, &slot) catch {
            self.releaseReq(req_bytes, req_lease);
            return error.NoProcess;
        };
        if (is_remote) {
            if (!self.remoteCallSend(&slot, target, p.pid, ref, req_bytes, req_lease, kind)) {
                _ = self.pending.remove(ref);
                return error.NoProcess;
            }
        } else {
            const to = local_pid.?;
            const msg = self.newMsg(kind, p.pid, to, ref, req_bytes, req_lease) orelse {
                _ = self.pending.remove(ref);
                self.releaseReq(req_bytes, req_lease);
                return error.NoProcess;
            };
            msg.priority = priority;
            if (!self.enqueueMsgLocal(to, msg)) {
                _ = self.pending.remove(ref);
                return error.NoProcess;
            }
        }
        _ = self.metrics.calls.fetchAdd(1, .monotonic);
        if (timeout_ms != 0) {
            slot.timer = .{ .deadline_ns = timerNowNs(self) + @as(i96, @intCast(timeout_ms)) * std.time.ns_per_ms, .ptr = @ptrCast(&slot), .pending = true };
            self.pushTimer(&slot.timer);
        }
        while (!slot.done) {
            p.state = .waiting_call;
            fiber.switchContext(&p.ctx, &self.sched_ctx);
        }
        if (slot.err) |e| return e;
        const resp = Response{ .payload = slot.payload, .lease = slot.lease };
        slot.payload = .none;
        slot.lease = null;
        return resp;
    }

    /// Heap-stable pending slot for split-phase calls. Admission is synchronous
    /// so neither the target name nor any caller stack memory escapes.
    pub fn requestStart(self: *Node, target: SendTarget, bytes: []u8, timeout_ms: u32) !*PendingCall {
        const slot = self.alloc.create(PendingCall) catch |err| {
            self.alloc.free(bytes);
            return err;
        };
        slot.* = .{ .ref = self.newRef() };
        const Start = struct {
            slot: *PendingCall,
            caller: Pid,
            target: SendTarget,
            bytes: []u8,
            deadline: ?i96,
            fn run(n: *Node, opaque_ctx: *anyopaque) void {
                const start: *@This() = @ptrCast(@alignCast(opaque_ctx));
                const pending = start.slot;
                n.startExternalCall(start.caller, start.target, pending.ref, start.bytes, pending, .normal, .call);
                if (!pending.done) if (start.deadline) |deadline| {
                    pending.timer = .{ .deadline_ns = deadline, .ptr = @ptrCast(pending) };
                    n.pushTimer(&pending.timer);
                    if (pending.timer.heap_index == std.math.maxInt(usize)) {
                        _ = n.pending.remove(pending.ref);
                        n.completeSlotError(pending, error.Timeout);
                    }
                };
            }
        };
        var start = Start{ .slot = slot, .caller = currentPid(self), .target = target, .bytes = bytes, .deadline = if (timeout_ms == 0) null else timerNowNs(self) + @as(i96, timeout_ms) * std.time.ns_per_ms };
        self.runOnScheduler(Start.run, &start);
        _ = self.metrics.calls.fetchAdd(1, .monotonic);
        return slot;
    }

    pub fn requestWait(self: *Node, slot: *PendingCall) !void {
        if (self.onScheduler()) {
            if (slot.done) return;
            const p = current_proc orelse return error.NotInProcess;
            slot.waiter = .{ .fiber = p };
            while (!slot.done) {
                p.state = .waiting_call;
                fiber.switchContext(&p.ctx, &self.sched_ctx);
            }
            return;
        }
        slot.mu.lockUncancelable(self.io);
        defer slot.mu.unlock(self.io);
        while (!slot.done) slot.cond.waitUncancelable(self.io, &slot.mu);
    }

    pub fn requestFree(self: *Node, slot: *PendingCall) void {
        const Cleanup = struct {
            fn run(n: *Node, raw: *anyopaque) void {
                const s: *PendingCall = @ptrCast(@alignCast(raw));
                _ = n.pending.remove(s.ref);
                n.detachTimerIfSet(&s.timer);
                var response = Response{ .payload = s.payload, .lease = s.lease };
                response.release(n);
                n.alloc.destroy(s);
            }
        };
        self.runOnScheduler(Cleanup.run, slot);
    }

    fn externalCall(self: *Node, scratch: ?*ReplyScratch, target: SendTarget, req_bytes: ?[]u8, req_lease: ?BufferLease, timeout_ms: u32, priority: MessagePriority, kind: MsgKind) CallError!Response {
        if (req_lease != null) {
            self.releaseReq(req_bytes, req_lease);
            return error.NoProcess;
        }
        const ref = self.newRef();
        var slot = PendingCall{ .ref = ref, .waiter = .external, .scratch = scratch };
        self.post(.{ .call = .{ .caller = currentPid(self), .target = target, .ref = ref, .payload = req_bytes, .slot = &slot, .priority = priority, .kind = kind } });
        _ = self.metrics.calls.fetchAdd(1, .monotonic);
        const io = self.io;
        slot.mu.lockUncancelable(io);
        var timed_out = false;
        while (!slot.done) {
            if (timeout_ms == 0) {
                slot.cond.waitUncancelable(io, &slot.mu);
            } else {
                const dur: std.Io.Duration = .fromMilliseconds(@intCast(timeout_ms));
                slot.cond.waitTimeout(io, &slot.mu, .{ .duration = .{ .raw = dur, .clock = .awake } }) catch |err| switch (err) {
                    error.Timeout => {
                        timed_out = true;
                        break;
                    },
                    else => {},
                };
            }
        }
        if (timed_out and !slot.done) {
            slot.mu.unlock(io);
            var ack: Wait(void) = .{};
            self.post(.{ .cancel_pending = .{ .ref = ref, .wait = &ack } });
            ack.wait(io);
            slot.mu.lockUncancelable(io);
            if (!slot.done) {
                slot.mu.unlock(io);
                _ = self.metrics.call_timeouts.fetchAdd(1, .monotonic);
                return error.Timeout;
            }
        }
        const payload = slot.payload;
        const err = slot.err;
        slot.mu.unlock(io);
        if (err) |e| return e;
        const borrowed = if (scratch) |dst| switch (payload) {
            .bytes => |b| b.ptr == dst.ptr,
            .none => false,
        } else false;
        return .{ .payload = payload, .borrowed = borrowed };
    }

    fn startExternalCall(self: *Node, caller: Pid, target: SendTarget, ref: Ref, req_bytes: ?[]u8, slot: *PendingCall, priority: MessagePriority, kind: MsgKind) void {
        var to_pid: ?Pid = null;
        var is_remote = false;
        switch (target) {
            .pid => |to| {
                if (to.node == self.id) to_pid = to else is_remote = true;
            },
            .name => |n| {
                if (n.node == self.id) {
                    to_pid = self.whereisDirect(n.name) orelse {
                        self.releaseReq(req_bytes, null);
                        self.completeSlotError(slot, error.NoProcess);
                        return;
                    };
                } else is_remote = true;
            },
        }
        slot.target = switch (target) {
            .pid => |to| to,
            .name => |n| if (n.node == self.id) to_pid orelse Pid.zero else .{ .node = n.node, .id = 0 },
        };
        self.pending.put(self.alloc, ref, slot) catch {
            self.releaseReq(req_bytes, null);
            self.completeSlotError(slot, error.NoProcess);
            return;
        };
        if (is_remote) {
            if (!self.remoteCallSend(slot, target, caller, ref, req_bytes, null, kind)) {
                slot.transport_failed = true;
                _ = self.pending.remove(ref);
                self.completeSlotError(slot, error.NoProcess);
                return;
            }
            return;
        }
        const to = to_pid orelse {
            _ = self.pending.remove(ref);
            self.releaseReq(req_bytes, null);
            self.completeSlotError(slot, error.NoProcess);
            return;
        };
        const msg = self.newMsg(kind, caller, to, ref, req_bytes, null) orelse {
            _ = self.pending.remove(ref);
            self.releaseReq(req_bytes, null);
            self.completeSlotError(slot, error.NoProcess);
            return;
        };
        msg.priority = priority;
        if (!self.enqueueMsgLocal(to, msg)) {
            _ = self.pending.remove(ref);
            self.completeSlotError(slot, error.NoProcess);
        }
    }

    fn completePendingByRef(self: *Node, ref: Ref, payload: Payload, err: ?CallError) void {
        const kv = self.pending.fetchRemove(ref) orelse {
            var pl = payload;
            pl.deinit(self.alloc);
            return;
        };
        const slot = kv.value;
        self.detachTimerIfSet(&slot.timer);
        if (err) |e| {
            var pl = payload;
            pl.deinit(self.alloc);
            self.completeSlotError(slot, e);
            return;
        }
        const bytes: ?[]u8 = switch (payload) {
            .none => null,
            .bytes => |b| b,
        };
        self.completeSlotPayload(slot, bytes, null);
    }

    fn completePendingByRefBuf(self: *Node, ref: Ref, buf: PayloadBuf) void {
        const kv = self.pending.fetchRemove(ref) orelse {
            var b = buf;
            b.release(self);
            return;
        };
        const slot = kv.value;
        self.detachTimerIfSet(&slot.timer);
        self.completeSlotPayload(slot, if (buf.bytes.len > 0) buf.bytes else null, buf.lease);
    }

    fn completeSlotPayload(self: *Node, slot: *PendingCall, bytes: ?[]u8, lease: ?BufferLease) void {
        switch (slot.waiter) {
            .fiber => |p| {
                slot.done = true;
                slot.err = null;
                slot.payload = if (bytes) |b| .{ .bytes = b } else .none;
                slot.lease = lease;
                self.wakeProc(p);
            },
            .external => {
                var owned: ?[]u8 = bytes;
                const scratch = slot.scratch;
                if (lease) |l| {
                    // Typed callers keep scratch alive through decode. The
                    // timeout path waits for scheduler cancellation before
                    // returning, so the slot and scratch have the same lifetime.
                    if (bytes) |b| {
                        if (scratch != null and b.len <= scratch.?.len) {
                            owned = scratch.?[0..b.len];
                            @memcpy(owned.?, b);
                        } else owned = self.alloc.dupe(u8, b) catch null;
                    }
                    self.buffers.release(l);
                }
                slot.mu.lockUncancelable(self.io);
                const accept = !slot.done;
                if (accept) {
                    slot.done = true;
                    slot.err = null;
                    slot.payload = if (owned) |b| .{ .bytes = b } else .none;
                    slot.lease = null;
                }
                if (accept) slot.cond.signal(self.io);
                slot.mu.unlock(self.io);
                if (!accept) {
                    if (owned) |b| {
                        if (b.len > 0 and (scratch == null or b.ptr != scratch.?.ptr)) self.alloc.free(b);
                    }
                }
            },
        }
    }

    fn completeSlotError(self: *Node, slot: *PendingCall, err: CallError) void {
        switch (slot.waiter) {
            .fiber => |p| {
                slot.done = true;
                slot.err = err;
                slot.payload = .none;
                slot.lease = null;
                self.wakeProc(p);
            },
            .external => {
                slot.mu.lockUncancelable(self.io);
                const accept = !slot.done;
                if (accept) {
                    slot.done = true;
                    slot.err = err;
                    slot.payload = .none;
                }
                if (accept) slot.cond.signal(self.io);
                slot.mu.unlock(self.io);
            },
        }
    }

    fn wakeProc(self: *Node, p: *Proc) void {
        if (p.state == .waiting_call) {
            p.state = .runnable;
            self.pushRun(p);
        }
    }

    pub fn deliverReply(self: *Node, ref: Ref, payload: Payload, err: ?CallError) void {
        if (self.onScheduler()) {
            self.completePendingByRef(ref, payload, err);
        } else {
            self.post(.{ .deliver_reply = .{ .ref = ref, .payload = payload, .err = err } });
        }
    }

    pub fn sendReply(self: *Node, to: Pid, ref: Ref, value: anytype) bool {
        if (!self.onScheduler()) {
            const bytes = edf.encode(self.alloc, value) catch return false;
            if (to.node == self.id) {
                self.post(.{ .deliver_reply = .{ .ref = ref, .payload = .{ .bytes = bytes }, .err = null } });
                return true;
            }
            _ = self.dist.sendReply(to, ref, bytes);
            return true;
        }
        if (to.node != self.id) {
            const bytes = edf.encode(self.alloc, value) catch return false;
            _ = self.dist.sendReply(to, ref, bytes);
            return true;
        }
        const buf = self.encodeValue(value) catch return false;
        _ = self.completePendingByRefBuf(ref, buf);
        return true;
    }

    pub fn sendReplyBytes(self: *Node, to: Pid, ref: Ref, bytes: []u8) bool {
        if (to.node != self.id) {
            _ = self.dist.sendReply(to, ref, bytes);
            return true;
        }
        if (!self.onScheduler()) {
            self.post(.{ .deliver_reply = .{ .ref = ref, .payload = .{ .bytes = bytes }, .err = null } });
            return true;
        }
        _ = self.completePendingByRefBuf(ref, .{ .bytes = bytes, .lease = null });
        return true;
    }

    /// Called only on the scheduler by distribution publication/withdrawal.
    pub fn peerChange(self: *Node, change: dist_mod.NodeEvent) void {
        std.debug.assert(self.onScheduler());
        if (change.kind == .nodedown) {
            remote.disconnected(self, change.node_id);
            var it = self.pending.iterator();
            while (it.next()) |entry| {
                const slot = entry.value_ptr.*;
                if (slot.connection != change.connection or slot.target.node != change.node_id) continue;
                _ = self.pending.remove(entry.key_ptr.*);
                self.detachTimerIfSet(&slot.timer);
                self.completeSlotError(slot, error.TargetDown);
            }
        }
        self.pg.peerChange(self, change.node_id, change.kind == .nodeup);
        self.dist.notify(change);
    }

    fn failPendingFor(self: *Node, pid: Pid) void {
        var found = true;
        while (found) {
            found = false;
            var it = self.pending.iterator();
            while (it.next()) |e| {
                const slot = e.value_ptr.*;
                if (!slot.target.eql(pid)) continue;
                const ref = e.key_ptr.*;
                _ = self.pending.remove(ref);
                self.detachTimerIfSet(&slot.timer);
                self.completeSlotError(slot, error.NoProcess);
                found = true;
                break;
            }
        }
    }

    fn ownReason(self: *Node, reason: ExitReason) ExitReason {
        if (reason.msg.len == 0) return reason;
        var out = reason;
        out.msg = self.alloc.dupe(u8, reason.msg) catch return reason;
        out.owned = true;
        return out;
    }

    pub fn stop(self: *Node, pid: Pid, reason: ExitReason) void {
        if (pid.node != self.id) return;
        const owned = self.ownReason(reason);
        if (!self.onScheduler()) {
            self.post(.{ .stop = .{ .pid = pid, .reason = owned } });
            return;
        }
        self.stopOwned(pid, owned);
    }

    fn stopOwned(self: *Node, pid: Pid, owned: ExitReason) void {
        const msg = self.newMsg(.stop, Pid.zero, pid, 0, null, null) orelse {
            var r = owned;
            r.deinit(self.alloc);
            return;
        };
        msg.reason = owned;
        _ = self.enqueueMsgLocal(pid, msg);
    }

    /// Brutal, untrappable kill: terminates `pid` with reason `killed` even if
    /// it traps exits. Queued messages are skipped.
    pub fn kill(self: *Node, pid: Pid) void {
        if (pid.node != self.id) return;
        if (!self.onScheduler()) {
            self.post(.{ .kill = .{ .pid = pid } });
            return;
        }
        self.killOwned(pid);
    }

    fn killOwned(self: *Node, pid: Pid) void {
        const p = self.procs.get(pid.id) orelse return;
        if (!p.alive.load(.acquire) or p.state == .finished) return;
        const msg = self.newMsg(.stop, Pid.zero, pid, 0, null, null) orelse return;
        msg.reason = .{ .kind = .killed };
        msg.priority = .max;
        Node.mbPushHead(p, msg);
        self.mbWake(p);
        _ = self.metrics.messages_sent.fetchAdd(1, .monotonic);
    }

    pub fn exitSignal(self: *Node, from: Pid, to: Pid, reason: ExitReason) void {
        if (to.node != self.id) return;
        const owned = self.ownReason(reason);
        if (!self.onScheduler()) {
            self.post(.{ .exit_signal = .{ .from = from, .to = to, .reason = owned } });
            return;
        }
        self.exitSignalOwned(from, to, owned);
    }

    fn exitSignalOwned(self: *Node, from: Pid, to: Pid, owned: ExitReason) void {
        const p = self.procs.get(to.id) orelse {
            var r = owned;
            r.deinit(self.alloc);
            return;
        };
        if (p.trap_exit) {
            const msg = self.newMsg(.exit, from, to, 0, null, null) orelse {
                var r = owned;
                r.deinit(self.alloc);
                return;
            };
            msg.reason = owned;
            _ = self.enqueueMsgLocal(to, msg);
        } else if (owned.isAbnormal()) {
            self.stopOwned(to, owned);
        } else {
            var r = owned;
            r.deinit(self.alloc);
        }
    }

    pub fn link(self: *Node, a: Pid, b: Pid) void {
        if (a.eql(b)) return;
        if (!self.onScheduler()) {
            self.post(.{ .link = .{ .a = a, .b = b } });
            return;
        }
        self.linkDirect(a, b);
    }

    fn linkDirect(self: *Node, a: Pid, b: Pid) void {
        if (a.node != self.id or b.node != self.id) {
            if (a.node == self.id) remote.link(self, a, b, true) else if (b.node == self.id) remote.link(self, b, a, true);
            return;
        }
        const pa = self.procs.get(a.id);
        const pb = self.procs.get(b.id);
        if (pa == null or pb == null or !pa.?.alive.load(.acquire) or !pb.?.alive.load(.acquire)) {
            if (pa == null) self.exitSignal(a, b, ExitReason.crash("noproc")) else self.exitSignal(b, a, ExitReason.crash("noproc"));
            return;
        }
        if (!containsPid(pa.?.links.items, b)) pa.?.links.append(self.alloc, b) catch {};
        if (!containsPid(pb.?.links.items, a)) pb.?.links.append(self.alloc, a) catch {};
    }

    pub fn unlink(self: *Node, a: Pid, b: Pid) void {
        if (!self.onScheduler()) {
            self.post(.{ .unlink = .{ .a = a, .b = b } });
            return;
        }
        if (a.node != self.id or b.node != self.id) {
            if (a.node == self.id) remote.link(self, a, b, false) else if (b.node == self.id) remote.link(self, b, a, false);
            return;
        }
        if (self.procs.get(a.id)) |pa| removePid(&pa.links, b);
        if (self.procs.get(b.id)) |pb| removePid(&pb.links, a);
    }

    pub fn monitor(self: *Node, watcher: Pid, target: Pid) Ref {
        if (!self.onScheduler()) {
            var w: Wait(Ref) = .{};
            self.post(.{ .monitor = .{ .watcher = watcher, .target = target, .wait = &w } });
            return w.wait(self.io);
        }
        return self.monitorDirect(watcher, target);
    }

    fn monitorDirect(self: *Node, watcher: Pid, target: Pid) Ref {
        const ref = self.newRef();
        if (watcher.node != self.id) return ref;
        if (target.node != self.id) {
            remote.monitor(self, watcher, target, ref);
            return ref;
        }
        const pt = self.procs.get(target.id);
        const pw = self.procs.get(watcher.id);
        if (pt != null and pw != null and pt.?.alive.load(.acquire) and pt.?.state != .finished) {
            pt.?.watchers.append(self.alloc, .{ .pid = watcher, .ref = ref }) catch {};
            pw.?.monitored.append(self.alloc, .{ .pid = target, .ref = ref }) catch {};
            return ref;
        }
        self.sendDownNoproc(watcher, target, ref);
        return ref;
    }

    fn sendDownNoproc(self: *Node, watcher: Pid, target: Pid, ref: Ref) void {
        const msg = self.newMsg(.down, target, watcher, ref, null, null) orelse return;
        msg.reason = ExitReason.crash("noproc");
        _ = self.enqueueMsgLocal(watcher, msg);
    }

    pub fn demonitor(self: *Node, ref: Ref) void {
        if (!self.onScheduler()) {
            var w: Wait(void) = .{};
            self.post(.{ .demonitor = .{ .ref = ref, .wait = &w } });
            w.wait(self.io);
            return;
        }
        self.demonitorDirect(ref);
    }

    fn demonitorDirect(self: *Node, ref: Ref) void {
        var it = self.procs.valueIterator();
        while (it.next()) |pp| {
            for (pp.*.monitored.items) |m| {
                if (m.ref == ref and m.pid.node != self.id) remote.cancel(self, pp.*.pid, m);
            }
            removeWatcherByRef(&pp.*.watchers, self.id, ref);
            removeMonitoredByRef(&pp.*.monitored, ref);
        }
    }

    fn procExited(self: *Node, p: *Proc) void {
        _ = self.metrics.exited.fetchAdd(1, .monotonic);
        const reason = p.exit_reason;
        if (p.name) |n| {
            if (self.names.get(n)) |id| {
                if (id == p.pid.id) {
                    _ = self.names.remove(n);
                    self.registry.changed(self, n, p.pid, .exited);
                }
            }
        }
        _ = self.procs.remove(p.pid.id);
        const watchers = self.alloc.dupe(Watcher, p.watchers.items) catch &[_]Watcher{};
        defer self.alloc.free(watchers);
        const links = self.alloc.dupe(Pid, p.links.items) catch &[_]Pid{};
        defer self.alloc.free(links);
        for (p.monitored.items) |m| {
            if (m.pid.node != self.id) {
                remote.cancel(self, p.pid, m);
                continue;
            }
            if (self.procs.get(m.pid.id)) |other| removeWatcherByRef(&other.watchers, self.id, m.ref);
        }
        for (links) |l| {
            if (l.node != self.id) {
                remote.terminal(self, p.pid, l, 0, reason);
                continue;
            }
            if (self.procs.get(l.id)) |other| removePid(&other.links, p.pid);
        }
        p.watchers.clearRetainingCapacity();
        p.monitored.clearRetainingCapacity();
        p.links.clearRetainingCapacity();
        for (watchers) |w| {
            if (w.pid.node != self.id) {
                remote.terminal(self, p.pid, w.pid, w.ref, reason);
                continue;
            }
            if (self.lookupProc(w.pid)) |watcher| removeMonitoredByRef(&watcher.monitored, w.ref);
            const msg = self.newMsg(.down, p.pid, w.pid, w.ref, null, null) orelse continue;
            msg.reason = reason.dupe(self.alloc) catch ExitReason.crash("out_of_memory");
            _ = self.enqueueMsgLocal(w.pid, msg);
        }
        for (links) |l| self.exitSignal(p.pid, l, reason);
        self.failPendingFor(p.pid);
        var wr = p.death_waiters;
        p.death_waiters = null;
        while (wr) |req| {
            const next = req.next;
            req.linked = false;
            self.detachTimerIfSet(&req.timer);
            if (req.proc.state == .waiting_call) {
                req.proc.state = .runnable;
                self.pushRun(req.proc);
            }
            wr = next;
        }
        self.log.debug("exit {any} reason={s} name={s}", .{ p.pid, reason.kind.name(), p.name orelse "-" });
    }

    pub fn counter(self: *Node, name: []const u8) void {
        self.metrics.incr(name, 1);
    }

    pub fn snapshot(self: *const Node) metrics_mod.Snapshot {
        return self.metrics.snapshot();
    }

    fn pushRun(self: *Node, p: *Proc) void {
        if (p.run_queued) return;
        p.run_queued = true;
        p.run_next = null;
        if (self.run_tail) |t| {
            t.run_next = p;
        } else {
            self.run_head = p;
        }
        self.run_tail = p;
    }

    fn popRun(self: *Node) ?*Proc {
        const p = self.run_head orelse return null;
        self.run_head = p.run_next;
        if (self.run_head == null) self.run_tail = null;
        p.run_next = null;
        p.run_queued = false;
        return p;
    }

    fn resumeProc(self: *Node, p: *Proc) void {
        current_proc = p;
        p.state = .running;
        fiber.switchContext(&self.sched_ctx, &p.ctx);
        current_proc = null;
        switch (p.state) {
            .runnable => self.pushRun(p),
            .waiting_mailbox, .waiting_select, .waiting_call, .terminating, .running => {},
            .finished => self.finishProc(p),
        }
    }

    fn finishProc(self: *Node, p: *Proc) void {
        self.crashes.capture(p);
        if (self.message_fault) |rule| {
            if (rule.target.eql(p.pid)) self.message_fault = null;
        }
        var delayed = &self.delayed_head;
        while (delayed.*) |d| {
            if (d.msg.to.eql(p.pid)) self.removeDelayed(delayed, false) else delayed = &d.next;
        }
        p.alive.store(false, .release);
        var lane: usize = 0;
        while (lane < MessagePriority.count) : (lane += 1) {
            while (p.mb_heads[lane]) |m| {
                p.mb_heads[lane] = m.next;
                self.releaseMsg(m);
            }
            p.mb_tails[lane] = null;
            p.mb_counts[lane] = 0;
        }
        p.mb_count = 0;
        p.mailbox_payload_bytes = 0;
        self.detachTimerIfSet(&p.timeout_timer);
        sys_mod.freeTraceRing(self.alloc, p);
        self.tables.exited(self, p.pid);
        self.registry.exited(self, p.pid);
        self.pg.exited(self, p.pid);
        self.dist.unsubscribe(p.pid);
        self.events.onProcExit(self, p);
        self.procExited(p);
        if (p.behavior.vtable.destroy) |d| d(p.behavior.ctx, self.alloc);
        p.exit_reason.deinit(self.alloc);
        p.stop_reason.deinit(self.alloc);
        p.links.deinit(self.alloc);
        p.watchers.deinit(self.alloc);
        p.monitored.deinit(self.alloc);
        p.arena_state.deinit();
        self.stack_pool.release(p.stack);
        self.proc_pool.release(p);
    }

    fn swapTimers(self: *Node, a: usize, b: usize) void {
        const ta = self.timers.items[a];
        const tb = self.timers.items[b];
        self.timers.items[a] = tb;
        self.timers.items[b] = ta;
        tb.heap_index = a;
        ta.heap_index = b;
    }

    fn pushTimer(self: *Node, t: *Timer) void {
        self.timer_sequence +%= 1;
        t.sequence = self.timer_sequence;
        t.heap_index = self.timers.items.len;
        self.timers.append(self.alloc, t) catch {
            t.heap_index = std.math.maxInt(usize);
            return;
        };
        var i = t.heap_index;
        while (i > 0) {
            const parent = (i - 1) / 2;
            if (!self.timers.items[i].earlier(self.timers.items[parent])) break;
            self.swapTimers(parent, i);
            i = parent;
        }
    }

    fn detachTimerIfSet(self: *Node, t: *Timer) void {
        if (t.heap_index == std.math.maxInt(usize)) return;
        self.detachTimer(t);
    }

    fn detachTimer(self: *Node, t: *Timer) void {
        const n = self.timers.items.len;
        const idx = t.heap_index;
        const last = self.timers.items[n - 1];
        self.timers.items.len = n - 1;
        t.heap_index = std.math.maxInt(usize);
        if (idx == n - 1) return;
        self.timers.items[idx] = last;
        last.heap_index = idx;
        self.siftDown(idx);
        self.siftUp(idx);
    }

    fn siftUp(self: *Node, start: usize) void {
        var i = start;
        while (i > 0) {
            const parent = (i - 1) / 2;
            if (!self.timers.items[i].earlier(self.timers.items[parent])) break;
            self.swapTimers(parent, i);
            i = parent;
        }
    }

    fn siftDown(self: *Node, start: usize) void {
        var i = start;
        const n = self.timers.items.len;
        while (true) {
            const l = i * 2 + 1;
            if (l >= n) break;
            const r = l + 1;
            var m = l;
            if (r < n and self.timers.items[r].earlier(self.timers.items[l])) m = r;
            if (!self.timers.items[m].earlier(self.timers.items[i])) break;
            self.swapTimers(i, m);
            i = m;
        }
    }

    /// Complete expiration on the scheduler. This is not a barrier for
    /// execution of the actor callbacks made runnable by those timers.
    pub fn advanceClock(self: *Node, delta_ms: u64) !void {
        if (!self.options.manual_clock) return error.RealClock;
        if (inScheduler()) return error.WouldBlock;
        const Advance = struct {
            delta: u64,
            result: anyerror!void = {},
            fn run(n: *Node, raw: *anyopaque) void {
                const req: *@This() = @ptrCast(@alignCast(raw));
                if (n.stopping) {
                    req.result = error.ShuttingDown;
                    return;
                }
                const next = std.math.add(u64, n.manual_ms.load(.monotonic), req.delta) catch {
                    req.result = error.ClockOverflow;
                    return;
                };
                n.manual_ms.store(next, .release);
                n.processTimers();
            }
        };
        var req = Advance{ .delta = delta_ms };
        self.runOnScheduler(Advance.run, &req);
        return req.result;
    }

    fn processTimers(self: *Node) void {
        if (self.timers.items.len == 0) return;
        const now = timerNowNs(self);
        // No test driver remains during teardown. Wake parked fibers, but
        // discard future sends instead of delivering or rearming them.
        const draining = self.stopping and self.options.manual_clock;
        while (self.timers.items.len > 0 and (draining or self.timers.items[0].deadline_ns <= now)) {
            const t = self.timers.items[0];
            self.detachTimer(t);
            switch (t.kind) {
                .call => {
                    if (t.pending) {
                        const slot: *PendingCall = @ptrCast(@alignCast(t.ptr.?));
                        if (self.pending.fetchRemove(slot.ref)) |kv| {
                            if (kv.value == slot) {
                                _ = self.metrics.call_timeouts.fetchAdd(1, .monotonic);
                                if (slot.control != null) self.dist.abortPeer(slot.target.node);
                                self.completeSlotError(slot, error.Timeout);
                            }
                        }
                    }
                },
                .wait_dead => {
                    const req: *WaitDeadReq = @ptrCast(@alignCast(t.ptr.?));
                    req.timed_out = true;
                    if (req.linked) {
                        if (self.procs.get(req.target.id)) |tp| removeDeathWaiter(tp, req);
                        req.linked = false;
                    }
                    if (req.proc.state == .waiting_call) {
                        req.proc.state = .runnable;
                        self.pushRun(req.proc);
                    }
                },
                .sleep => {
                    const req: *SleepReq = @ptrCast(@alignCast(t.ptr.?));
                    if (req.proc.state == .waiting_call) {
                        req.proc.state = .runnable;
                        self.pushRun(req.proc);
                    }
                },
                .select => {
                    const req: *SelectReq = @ptrCast(@alignCast(t.ptr.?));
                    req.timed_out = true;
                    if (req.proc.state == .waiting_select) {
                        req.proc.state = .runnable;
                        self.pushRun(req.proc);
                    }
                },
                .delayed_message => {
                    const d: *DelayedMessage = @ptrCast(@alignCast(t.ptr.?));
                    var cursor = &self.delayed_head;
                    while (cursor.*.? != d) cursor = &cursor.*.?.next;
                    self.removeDelayed(cursor, !self.stopping);
                },
                .send_timer => {
                    const st: *SendTimer = @ptrCast(@alignCast(t.ptr.?));
                    if (draining) {
                        self.destroySendTimer(st);
                        continue;
                    }
                    self.fireSendTimer(st);
                    if (st.repeat_ms > 0) {
                        st.timer.deadline_ns = now + @as(i96, @intCast(st.repeat_ms)) * std.time.ns_per_ms;
                        st.timer.pending = true;
                        self.pushTimer(&st.timer);
                        if (st.timer.heap_index == std.math.maxInt(usize)) self.destroySendTimer(st);
                    } else {
                        self.destroySendTimer(st);
                    }
                },
                .proc_timeout => {
                    const p: *Proc = @ptrCast(@alignCast(t.ptr.?));
                    p.timeout_fired = true;
                    if (p.state == .waiting_mailbox) {
                        p.state = .runnable;
                        self.pushRun(p);
                    }
                },
            }
        }
    }

    fn processIngress(self: *Node) void {
        const io = self.io;
        self.ingress_mu.lockUncancelable(io);
        var idx: usize = 0;
        while (idx < self.ingress.items.len) : (idx += 1) {
            self.handleCommand(self.ingress.items[idx]);
        }
        self.ingress.clearRetainingCapacity();
        self.ingress_flag.store(false, .release);
        self.ingress_mu.unlock(io);
    }

    fn handleCommand(self: *Node, cmd: Command) void {
        const io = self.io;
        switch (cmd) {
            .spawn => |c| c.wait.complete(io, self.spawnDirect(c.behavior, c.opts)),
            .call => |c| self.startExternalCall(c.caller, c.target, c.ref, c.payload, c.slot, c.priority, c.kind),
            .enqueue => |c| c.wait.complete(io, self.enqueueEnvelopeDirect(c.env.to, c.env)),
            .deliver_env => |c| self.deliverEnvDirect(c.env, c.connection),
            .deliver_reply => |c| self.completePendingByRef(c.ref, c.payload, c.err),
            .stop => |c| self.stopOwned(c.pid, c.reason),
            .kill => |c| self.killOwned(c.pid),
            .exit_signal => |c| self.exitSignalOwned(c.from, c.to, c.reason),
            .link => |c| self.linkDirect(c.a, c.b),
            .unlink => |c| self.unlink(c.a, c.b),
            .monitor => |c| c.wait.complete(io, self.monitorDirect(c.watcher, c.target)),
            .demonitor => |c| {
                self.demonitorDirect(c.ref);
                c.wait.complete(io, {});
            },
            .whereis => |c| c.wait.complete(io, self.whereisDirect(c.name)),
            .is_alive => |c| c.wait.complete(io, self.isAliveDirect(c.pid)),
            .register_name => |c| c.wait.complete(io, self.registerNameDirect(c.pid, c.name)),
            .unregister_name => |c| {
                self.unregisterNameDirect(c.name);
                c.wait.complete(io, {});
            },
            .cancel_pending => |c| {
                if (self.pending.fetchRemove(c.ref)) |kv| {
                    if (kv.value.control != null) self.dist.abortPeer(kv.value.target.node);
                }
                c.wait.complete(io, {});
            },
            .event_register => |c| c.wait.complete(io, self.events.register(self, c.name, c.owner)),
            .event_unregister => |c| {
                self.events.unregister(self, c.name);
                c.wait.complete(io, {});
            },
            .event_monitor => |c| c.wait.complete(io, self.events.monitor(self, c.pid, c.event)),
            .event_demonitor => |c| {
                self.events.demonitor(self, c.pid, c.event);
                c.wait.complete(io, {});
            },
            .event_send => |c| c.wait.complete(io, self.events.sendEncoded(self, c.name, c.token, c.from, c.bytes)),
            .event_remote_sub => |c| {
                self.events.remoteSub(self, c.consumer_node, c.name);
                self.alloc.free(c.name);
            },
            .event_remote_unsub => |c| {
                self.events.remoteUnsub(self, c.consumer_node, c.name);
                self.alloc.free(c.name);
            },
            .event_remote_sub_ack => |c| {
                self.events.remoteSubAck(self, c.name);
                self.alloc.free(c.name);
            },
            .event_remote_send => |c| self.events.remoteDeliver(self, c.event_node, c.name, c.from, c.payload),
            .inspect => |c| {
                c.func(self, c.ctx);
                c.wait.complete(io, {});
            },
            .shutdown => |c| {
                self.stopping = true;
                self.shutting_down.store(true, .release);
                self.shutdown_wait = c.wait;
                var it = self.procs.valueIterator();
                while (it.next()) |pp| {
                    if (pp.*.alive.load(.acquire)) self.stopOwned(pp.*.pid, ExitReason.shutdown);
                }
            },
            .exit_loop => self.exiting = true,
        }
    }
};

fn timerNowNs(node: *Node) i96 {
    if (node.options.manual_clock) return @as(i96, node.manual_ms.load(.acquire)) * std.time.ns_per_ms;
    return nowNs(node);
}

fn nowNs(node: *Node) i96 {
    return std.Io.Timestamp.now(node.io, .awake).nanoseconds;
}

fn schedulerMain(node: *Node) void {
    current_scheduler = node;
    const io = node.io;
    while (true) {
        var worked = false;
        if (node.ingress_flag.load(.acquire)) {
            node.processIngress();
            worked = true;
        }
        if (node.exiting) break;
        node.processTimers();
        var batch: u32 = 0;
        while (batch < 64) : (batch += 1) {
            const p = node.popRun() orelse break;
            node.resumeProc(p);
            worked = true;
            if (node.ingress_flag.load(.acquire)) break;
        }
        if (node.shutdown_wait) |w| {
            if (node.procs.count() == 0) {
                w.complete(io, {});
                node.shutdown_wait = null;
            }
        }
        if (worked) continue;
        node.ingress_mu.lockUncancelable(io);
        if (node.ingress.items.len == 0 and !node.exiting) {
            const idle_start = nowNs(node);
            if (!node.options.manual_clock and node.timers.items.len > 0) {
                const timeout: std.Io.Timeout = .{ .deadline = std.Io.Timestamp.fromNanoseconds(node.timers.items[0].deadline_ns).withClock(.awake) };
                node.ingress_cond.waitTimeout(io, &node.ingress_mu, timeout) catch {};
            } else {
                node.ingress_cond.waitUncancelable(io, &node.ingress_mu);
            }
            node.scheduler_idle_ns +|= @intCast(nowNs(node) - idle_start);
        }
        node.ingress_mu.unlock(io);
    }
    current_scheduler = null;
}

fn failProc(p: *Proc, err: anyerror) void {
    const node = p.node;
    p.exit_reason.deinit(node.alloc);
    if (p.stop_requested) {
        p.stop_requested = false;
        p.exit_reason = p.stop_reason;
        p.stop_reason = .{};
    } else {
        p.exit_reason = reasonFromError(node.alloc, err);
    }
}

fn dispatchSystemMessage(p: *Proc, env: *Envelope) anyerror!void {
    if (p.behavior.vtable.handle_system) |hook| {
        try hook(p.behavior.ctx, p, env);
        return;
    }
    if (sys_mod.tryDispatchDefault(p, env)) return;
    try p.behavior.vtable.handle(p.behavior.ctx, p, env);
}

fn traceReceived(p: *Proc, msg: *const Msg) void {
    if (p.trace_ring == null) return;
    switch (msg.kind) {
        .send => sys_mod.appendTrace(p, .info, msg.from, msg.ref, ""),
        .cast => sys_mod.appendTrace(p, .cast, msg.from, msg.ref, ""),
        .call => sys_mod.appendTrace(p, .call, msg.from, msg.ref, ""),
        .down => sys_mod.appendTrace(p, .down, msg.from, msg.ref, ""),
        .exit => sys_mod.appendTrace(p, .exit, msg.from, msg.ref, ""),
        .stop => sys_mod.appendTrace(p, .exit, msg.from, msg.ref, "stop"),
        .system => sys_mod.appendTrace(p, .system, msg.from, msg.ref, ""),
        else => sys_mod.appendTrace(p, .receive, msg.from, msg.ref, ""),
    }
}

/// Process one mailbox message. Returns true when the fiber should exit.
fn handleOneMsg(p: *Proc, msg: *Msg) anyerror!bool {
    const node = p.node;
    const env_payload: Payload = if (msg.shared) |sp|
        (if (sp.bytes.len > 0) .{ .bytes = sp.bytes } else .none)
    else if (msg.payload) |b|
        .{ .bytes = b }
    else
        .none;
    var env = Envelope{
        .kind = msg.kind,
        .from = msg.from,
        .to = msg.to,
        .ref = msg.ref,
        .priority = msg.priority,
        .payload = env_payload,
        .reason = msg.reason,
        .err = msg.err,
    };
    switch (msg.kind) {
        .exit => {
            if (p.trap_exit) {
                try p.behavior.vtable.handle_exit(p.behavior.ctx, p, msg.from, msg.reason);
            } else if (msg.reason.isAbnormal()) {
                p.exit_reason.deinit(node.alloc);
                p.exit_reason = msg.reason;
                msg.reason = .{};
                p.stop_requested = false;
                return true;
            }
        },
        .stop => {
            p.exit_reason.deinit(node.alloc);
            p.exit_reason = msg.reason;
            msg.reason = .{};
            return true;
        },
        .system => try dispatchSystemMessage(p, &env),
        else => p.behavior.vtable.handle(p.behavior.ctx, p, &env) catch |err| {
            if (msg.kind == .call and msg.from.node != node.id) node.dist.handlerFailed(msg.from, msg.ref);
            return err;
        },
    }
    if (p.stop_requested) {
        p.stop_requested = false;
        p.exit_reason.deinit(node.alloc);
        p.exit_reason = p.stop_reason;
        p.stop_reason = .{};
        return true;
    }
    return false;
}

fn procFiberMain(ctx: *anyopaque) callconv(.withStackAlign(.c, 16)) noreturn {
    const p: *Proc = @ptrCast(@alignCast(ctx));
    const node = p.node;
    current_proc = p;
    var failed = false;
    p.behavior.vtable.init(p.behavior.ctx, p) catch |err| {
        p.exit_reason.deinit(node.alloc);
        p.exit_reason = reasonFromError(node.alloc, err);
        failed = true;
    };
    if (!failed) {
        loop: while (true) {
            if (p.suspended) {
                if (Node.mbPopSuspended(p)) |msg| {
                    node.detachTimerIfSet(&p.timeout_timer);
                    p.timeout_fired = false;
                    p.messages_in += 1;
                    _ = node.metrics.messages_received.fetchAdd(1, .monotonic);
                    traceReceived(p, msg);
                    const stop = handleOneMsg(p, msg) catch |err| {
                        node.releaseMsg(msg);
                        failProc(p, err);
                        break :loop;
                    };
                    node.releaseMsg(msg);
                    if (stop) break :loop;
                    continue;
                }
                p.state = .waiting_mailbox;
                fiber.switchContext(&p.ctx, &node.sched_ctx);
                continue;
            }
            while (p.mb_count == 0) {
                if (p.timeout_fired) {
                    p.timeout_fired = false;
                    if (p.behavior.vtable.handle_timeout) |hook| {
                        hook(p.behavior.ctx, p) catch |err| {
                            failProc(p, err);
                            break :loop;
                        };
                        if (p.stop_requested) {
                            p.stop_requested = false;
                            p.exit_reason.deinit(node.alloc);
                            p.exit_reason = p.stop_reason;
                            p.stop_reason = .{};
                            break :loop;
                        }
                    }
                    continue;
                }
                p.state = .waiting_mailbox;
                fiber.switchContext(&p.ctx, &node.sched_ctx);
            }
            // A message cancels any pending idle timeout.
            node.detachTimerIfSet(&p.timeout_timer);
            p.timeout_fired = false;
            const msg = Node.mbPopHead(p).?;
            p.messages_in += 1;
            _ = node.metrics.messages_received.fetchAdd(1, .monotonic);
            traceReceived(p, msg);
            const stop = handleOneMsg(p, msg) catch |err| {
                node.releaseMsg(msg);
                failProc(p, err);
                break :loop;
            };
            node.releaseMsg(msg);
            if (stop) break :loop;
            // Reduction-budget preemption: after enough work, requeue the
            // fiber behind other runnable processes.
            p.total_reductions +|= 1;
            p.reductions += 1;
            const budget = node.options.reduction_budget;
            if (budget > 0 and p.reductions >= budget) {
                p.reductions = 0;
                if (p.mb_count > 0) {
                    p.state = .runnable;
                    fiber.switchContext(&p.ctx, &node.sched_ctx);
                }
            }
        }
    }
    p.state = .terminating;
    sys_mod.appendTrace(p, .terminate, Pid.zero, 0, "");
    p.behavior.vtable.terminate(p.behavior.ctx, p, p.exit_reason);
    p.state = .finished;
    fiber.switchContext(&p.ctx, &node.sched_ctx);
    unreachable;
}

pub fn reasonFromError(alloc: Allocator, err: anyerror) ExitReason {
    const msg = alloc.dupe(u8, @errorName(err)) catch return .{ .kind = .crash };
    return .{ .kind = .crash, .msg = msg, .owned = true };
}

fn containsPid(list: []const Pid, pid: Pid) bool {
    for (list) |x| if (x.eql(pid)) return true;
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

fn removeWatcherByRef(list: *std.ArrayList(Watcher), owner: u32, ref: Ref) void {
    var i: usize = 0;
    while (i < list.items.len) {
        if (list.items[i].pid.node == owner and list.items[i].ref == ref) {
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

fn removeDeathWaiter(p: *Proc, req: *WaitDeadReq) void {
    var link = &p.death_waiters;
    while (link.*) |cur| {
        if (cur == req) {
            link.* = cur.next;
            return;
        }
        link = &cur.next;
    }
}

/// Arm (or clear, when `timeout_ms == 0`) a process idle timeout. When it fires
/// with an empty mailbox, the behaviour's `handle_timeout` hook is invoked on
/// the scheduler thread. Scheduler-only (call from a callback or runOnScheduler).
pub fn setProcTimeout(p: *Proc, timeout_ms: u32) void {
    const node = p.node;
    node.detachTimerIfSet(&p.timeout_timer);
    p.timeout_fired = false;
    if (timeout_ms == 0) return;
    p.timeout_timer = .{
        .deadline_ns = timerNowNs(node) + @as(i96, @intCast(timeout_ms)) * std.time.ns_per_ms,
        .ptr = @ptrCast(p),
        .pending = true,
        .kind = .proc_timeout,
    };
    node.pushTimer(&p.timeout_timer);
    if (p.timeout_timer.heap_index == std.math.maxInt(usize)) p.timeout_fired = false;
}

/// Cancel a pending process idle timeout and clear its fired flag.
pub fn clearProcTimeout(p: *Proc) void {
    p.node.detachTimerIfSet(&p.timeout_timer);
    p.timeout_fired = false;
}

/// Cooperative yield: re-queues the calling process at the back of the
/// scheduler run queue and resumes it on a later turn. Lets other runnable
/// processes (for example a receiver draining its mailbox) interleave while a
/// fiber runs a busy loop of sends. No-op outside a process fiber on this
/// node's scheduler.
pub fn yield(node: *Node) void {
    if (current_proc) |p| {
        if (p.node == node and node.onScheduler()) {
            p.reductions = 0;
            p.state = .runnable;
            fiber.switchContext(&p.ctx, &node.sched_ctx);
        }
    }
}

/// Charge `n` reductions to the current fiber and yield to the scheduler when
/// the node's reduction budget is exhausted. Long CPU-bound loops in user code
/// can call this to stay cooperative. No-op outside a process fiber.
pub fn bumpReductions(node: *Node, n: u32) void {
    if (!node.onScheduler()) return;
    const p = current_proc orelse return;
    if (p.node != node) return;
    p.total_reductions +|= n;
    const budget = node.options.reduction_budget;
    if (budget == 0) return;
    p.reductions +|= n;
    if (p.reductions >= budget) {
        p.reductions = 0;
        p.state = .runnable;
        fiber.switchContext(&p.ctx, &node.sched_ctx);
    }
}

/// Selectively receive the first message matching `selector`, leaving
/// non-matching messages in the mailbox in order. `timeout_ms == null` waits
/// indefinitely; `0` polls once. Returns null on timeout. A `.stop` or
/// untrapped abnormal `.exit` control message interrupts with
/// `error.ProcessStopped`.
pub fn receive(node: *Node, selector: ReceiveSelector, timeout_ms: ?u32) ReceiveError!?Received {
    if (!node.onScheduler()) return error.NotOnScheduler;
    const p = current_proc orelse return error.NotInProcess;
    if (p.node != node) return error.NotInProcess;
    // An unmatched message wakes the selector but must not renew its budget.
    const deadline = if (timeout_ms) |ms| timerNowNs(node) + @as(i96, ms) * std.time.ns_per_ms else null;
    while (true) {
        if (Node.findControl(p)) |m| {
            node.applyControlStop(p, m);
            return error.ProcessStopped;
        }
        if (Node.findMatching(p, selector)) |m| {
            p.messages_in += 1;
            _ = node.metrics.messages_received.fetchAdd(1, .monotonic);
            const payload: Payload = if (m.shared) |sp|
                (if (sp.bytes.len > 0) .{ .bytes = sp.bytes } else .none)
            else if (m.payload) |b|
                .{ .bytes = b }
            else
                .none;
            const env = Envelope{
                .kind = m.kind,
                .from = m.from,
                .to = m.to,
                .ref = m.ref,
                .priority = m.priority,
                .payload = payload,
                .reason = m.reason,
                .err = m.err,
            };
            bumpReductions(node, 1);
            return Received{ .node = node, .env = env, .priority = m.priority, .raw = @ptrCast(m) };
        }
        var req = SelectReq{ .proc = p };
        if (deadline) |end| {
            if (timerNowNs(node) >= end) return null;
            req.timer = .{
                .deadline_ns = end,
                .ptr = @ptrCast(&req),
                .pending = true,
                .kind = .select,
            };
            node.pushTimer(&req.timer);
            if (req.timer.heap_index == std.math.maxInt(usize)) return null;
        }
        p.state = .waiting_select;
        fiber.switchContext(&p.ctx, &node.sched_ctx);
        node.detachTimerIfSet(&req.timer);
        if (req.timed_out) return null;
    }
}

/// Cooperative sleep for process fibers: suspends the calling process and
/// resumes it after `ms` milliseconds, letting other processes run meanwhile.
/// Outside a process (or off the scheduler) it falls back to a blocking sleep.
pub fn sleep(node: *Node, ms: u64) void {
    if (ms == 0) return;
    if (current_proc) |p| {
        if (p.node == node and node.onScheduler()) {
            var req = SleepReq{ .proc = p, .timer = .{
                .deadline_ns = timerNowNs(node) + @as(i96, @intCast(ms)) * std.time.ns_per_ms,
                .kind = .sleep,
            } };
            req.timer.ptr = @ptrCast(&req);
            node.pushTimer(&req.timer);
            if (req.timer.heap_index != std.math.maxInt(usize)) {
                p.state = .waiting_call;
                fiber.switchContext(&p.ctx, &node.sched_ctx);
            }
            return;
        }
    }
    std.Io.sleep(node.io, .fromMilliseconds(@intCast(ms)), .awake) catch {};
}

pub fn waitDead(node: *Node, pid: Pid, timeout_ms: u64) bool {
    if (current_proc) |p| {
        if (p.node == node and node.onScheduler()) return waitDeadFiber(node, p, pid, timeout_ms);
    }
    var waited: u64 = 0;
    while (node.isAlive(pid) and waited < timeout_ms) : (waited += 1) {
        std.Io.sleep(node.io, .fromMilliseconds(1), .awake) catch {};
    }
    return !node.isAlive(pid);
}

fn waitDeadFiber(node: *Node, p: *Proc, pid: Pid, timeout_ms: u64) bool {
    if (!node.isAliveDirect(pid)) return true;
    const deadline: ?i96 = if (timeout_ms == 0) null else timerNowNs(node) + @as(i96, @intCast(timeout_ms)) * std.time.ns_per_ms;
    while (true) {
        if (!node.isAliveDirect(pid)) return true;
        const target = node.procs.get(pid.id) orelse return true;
        if (!target.alive.load(.acquire) or target.state == .finished) return true;
        if (deadline) |d| {
            if (timerNowNs(node) >= d) return !node.isAliveDirect(pid);
        }
        var req = WaitDeadReq{ .proc = p, .target = pid };
        req.linked = true;
        req.next = target.death_waiters;
        target.death_waiters = &req;
        if (deadline) |d| {
            req.timer = .{ .deadline_ns = d, .ptr = @ptrCast(&req), .pending = false, .kind = .wait_dead };
            node.pushTimer(&req.timer);
        }
        p.state = .waiting_call;
        fiber.switchContext(&p.ctx, &node.sched_ctx);
        if (req.timed_out) {
            if (!node.isAliveDirect(pid)) return true;
            return false;
        }
        if (!node.isAliveDirect(pid)) return true;
    }
}

pub fn decodePayload(comptime T: type, alloc: Allocator, payload: *const Payload) !T {
    switch (payload.*) {
        .none => {
            if (T == void) return {};
            return error.InvalidPayload;
        },
        .bytes => |bytes| return edf.decodeBorrowed(T, alloc, bytes),
    }
}

fn sendKindPrio(to: Pid, kind: MsgKind, value: anytype, priority: ?MessagePriority) bool {
    const node = lookupNode(to.node) orelse return false;
    const prio: MessagePriority = priority orelse blk: {
        if (current_proc) |p| {
            if (p.node == node) break :blk p.send_priority;
        }
        break :blk .normal;
    };
    var buf = node.encodeValue(value) catch return false;
    const ok = blk: {
        if (node.onScheduler()) {
            const msg = node.newMsg(kind, currentPid(node), to, 0, buf.bytes, buf.lease) orelse {
                buf.release(node);
                break :blk false;
            };
            msg.priority = prio;
            break :blk node.enqueueMsgLocal(to, msg);
        }
        const env = Envelope{ .kind = kind, .from = currentPid(node), .to = to, .priority = prio, .payload = if (buf.bytes.len > 0) .{ .bytes = buf.bytes } else .none };
        break :blk node.enqueue(to, env);
    };
    if (ok and node.onScheduler()) bumpReductions(node, 1);
    return ok;
}

fn sendKind(to: Pid, kind: MsgKind, value: anytype) bool {
    return sendKindPrio(to, kind, value, null);
}

pub fn send(to: Pid, value: anytype) bool {
    return sendKind(to, .send, value);
}

pub fn cast(to: Pid, value: anytype) bool {
    return sendKind(to, .cast, value);
}

/// Asynchronous send with an explicit mailbox priority.
pub fn sendPriority(to: Pid, value: anytype, priority: MessagePriority) bool {
    return sendKindPrio(to, .send, value, priority);
}

/// Asynchronous cast with an explicit mailbox priority.
pub fn castPriority(to: Pid, value: anytype, priority: MessagePriority) bool {
    return sendKindPrio(to, .cast, value, priority);
}

fn currentSendPriority(node: *Node) MessagePriority {
    if (current_proc) |p| {
        if (p.node == node) return p.send_priority;
    }
    return .normal;
}

pub fn call(to: Pid, req: anytype, comptime ReplyT: type, timeout_ms: u32, alloc: Allocator) !ReplyT {
    const node = lookupNode(to.node) orelse return error.NoProcess;
    return callPriority(to, req, ReplyT, timeout_ms, alloc, currentSendPriority(node));
}

/// Synchronous call with an explicit mailbox priority.
pub fn callPriority(to: Pid, req: anytype, comptime ReplyT: type, timeout_ms: u32, alloc: Allocator, priority: MessagePriority) !ReplyT {
    const node = lookupNode(to.node) orelse return error.NoProcess;
    const buf = try node.encodeValue(req);
    var scratch: ReplyScratch = undefined;
    var resp = try node.callRaw(&scratch, .{ .pid = to }, buf.bytes, buf.lease, timeout_ms, priority, .call);
    defer resp.release(node);
    switch (resp.payload) {
        .none => return error.NoProcess,
        .bytes => |b| return try edf.decode(ReplyT, alloc, b),
    }
}

/// Synchronous system-priority call (`.system` envelope, priority `.max`)
/// used by the `sys` protocol so requests work while a process is suspended.
pub fn callSystemValue(to: Pid, req: anytype, comptime ReplyT: type, timeout_ms: u32, alloc: Allocator) !ReplyT {
    const node = lookupNode(to.node) orelse return error.NoProcess;
    const buf = try node.encodeValue(req);
    var resp = try node.callRaw(null, .{ .pid = to }, buf.bytes, buf.lease, timeout_ms, .max, .system);
    defer resp.release(node);
    switch (resp.payload) {
        .none => return error.NoProcess,
        .bytes => |b| return try edf.decode(ReplyT, alloc, b),
    }
}

pub fn reply(env: *const Envelope, value: anytype) bool {
    const node: *Node = if (current_proc) |p| p.node else (lookupNode(env.from.node) orelse return false);
    return node.sendReply(env.from, env.ref, value);
}

pub fn sendByName(node: *Node, remote_node: u32, name: []const u8, kind: MsgKind, value: anytype) bool {
    if (remote_node == node.id) {
        const pid = node.whereis(name) orelse return false;
        return sendKind(pid, kind, value);
    }
    const bytes = edf.encode(node.alloc, value) catch return false;
    return node.dist.sendNameEnvelope(remote_node, name, kind, currentPid(node), 0, .{ .bytes = bytes });
}

pub fn callByName(node: *Node, remote_node: u32, name: []const u8, req: anytype, comptime ReplyT: type, timeout_ms: u32, alloc: Allocator) !ReplyT {
    const buf = try node.encodeValue(req);
    var resp = try node.callRaw(null, .{ .name = .{ .node = remote_node, .name = name } }, buf.bytes, buf.lease, timeout_ms, currentSendPriority(node), .call);
    defer resp.release(node);
    switch (resp.payload) {
        .none => return error.NoProcess,
        .bytes => |b| return try edf.decode(ReplyT, alloc, b),
    }
}
