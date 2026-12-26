//! OTP-style `sys` debug protocol: inspect and mutate a running process's
//! state, suspend/resume its normal mailbox processing, and record a bounded
//! trace of messages and state transitions.
const std = @import("std");
const types = @import("types.zig");
const edf = @import("edf.zig");
const runtime = @import("runtime.zig");

const Allocator = std.mem.Allocator;
const Node = runtime.Node;
const Proc = runtime.Proc;
const Pid = types.Pid;
const Ref = types.Ref;

/// Discriminator so sys requests are distinguishable from hotload's legacy
/// empty `.system` payload.
pub const magic: u32 = 0x53595331; // "SYS1"

pub const Request = union(enum) {
    get_status,
    get_state,
    replace_state: []const u8,
    @"suspend",
    @"resume",
    trace: bool,
    get_log,
};

pub const Wire = struct {
    sys_magic: u32 = magic,
    request: Request,
};

pub const Response = struct {
    ok: bool = true,
    error_name: []const u8 = "",
    payload: []const u8 = "",
};

pub const Status = struct {
    pid: Pid,
    name: []const u8,
    behavior: []const u8,
    kind: []const u8,
    state: []const u8,
    behavior_state: []const u8 = "",
    behavior_version: u64 = 1,
    suspended: bool,
    mailbox_len: u32,
    reductions: u64,
    links: u32,
    watchers: u32,
    monitored: u32,
    tracing: bool,
    trace_entries: u32,
};

/// Snapshot envelope used by `gen_statem` (state name + data) for
/// `get_state`/`replace_state`.
pub fn StateSnapshot(comptime S: type) type {
    return struct {
        state: []const u8,
        data: S,
    };
}

pub const TraceKind = enum {
    receive,
    call,
    cast,
    info,
    down,
    exit,
    system,
    @"suspend",
    @"resume",
    state,
    terminate,
};

pub const trace_capacity: usize = 256;
const detail_cap: usize = 64;

const TraceEntry = struct {
    seq: u64 = 0,
    timestamp_ms: i64 = 0,
    kind: TraceKind = .receive,
    from: Pid = Pid.zero,
    ref: Ref = 0,
    detail_buf: [detail_cap]u8 = undefined,
    detail_len: u8 = 0,

    fn detailText(self: *const TraceEntry) []const u8 {
        return self.detail_buf[0..self.detail_len];
    }
};

pub const TraceFilter = struct {
    kind: ?TraceKind = null,
    from: ?Pid = null,
    limit: usize = trace_capacity,
};

pub const TraceRing = struct {
    filter: TraceFilter = .{},
    entries: [trace_capacity]TraceEntry = undefined,
    head: usize = 0,
    len: usize = 0,
    next_seq: u64 = 1,
};

/// Decoded trace entry returned by `getLog`.
pub const TraceEvent = struct {
    seq: u64,
    timestamp_ms: i64,
    kind: []const u8,
    from: Pid,
    ref: Ref,
    detail: []const u8,
};

pub const GetStateFn = *const fn (ctx: *anyopaque, alloc: Allocator) anyerror![]u8;
pub const ReplaceStateFn = *const fn (ctx: *anyopaque, bytes: []const u8, alloc: Allocator) anyerror!void;
pub const StateNameFn = *const fn (ctx: *anyopaque) []const u8;

pub const Hooks = struct {
    ctx: ?*anyopaque = null,
    get_state: ?GetStateFn = null,
    replace_state: ?ReplaceStateFn = null,
    state_name: ?StateNameFn = null,
};

fn nowMs(io: std.Io) i64 {
    const ts = std.Io.Timestamp.now(io, .awake);
    return @intCast(@divTrunc(ts.nanoseconds, 1_000_000));
}

/// Append one fixed-size entry to the process's trace ring (no-op when
/// tracing is disabled).
pub fn appendTrace(p: *Proc, kind: TraceKind, from: Pid, ref: Ref, detail: []const u8) void {
    const ring = p.trace_ring orelse return;
    if (ring.filter.kind) |k| if (k != kind) return;
    if (ring.filter.from) |pid| if (!pid.eql(from)) return;
    const e = &ring.entries[ring.head];
    e.seq = ring.next_seq;
    ring.next_seq += 1;
    e.timestamp_ms = nowMs(p.io);
    e.kind = kind;
    e.from = from;
    e.ref = ref;
    const n = @min(detail.len, detail_cap);
    if (n > 0) @memcpy(e.detail_buf[0..n], detail[0..n]);
    e.detail_len = @intCast(n);
    ring.head = (ring.head + 1) % ring.filter.limit;
    if (ring.len < ring.filter.limit) ring.len += 1;
}

pub fn recordTransition(p: *Proc, old: []const u8, new: []const u8) void {
    if (p.trace_ring == null) return;
    var buf: [96]u8 = undefined;
    const text = std.fmt.bufPrint(&buf, "{s}->{s}", .{ old, new }) catch "";
    appendTrace(p, .state, Pid.zero, 0, text);
}

fn createRing(alloc: Allocator) !*TraceRing {
    const ring = try alloc.create(TraceRing);
    ring.* = .{ .entries = undefined };
    return ring;
}

pub fn freeTraceRing(alloc: Allocator, p: *Proc) void {
    if (p.trace_ring) |ring| {
        alloc.destroy(ring);
        p.trace_ring = null;
    }
}

/// Compile-time check mirroring the subset of types `edf` can encode/decode.
pub fn isEDFEncodable(comptime T: type) bool {
    if (T == Pid or T == Ref or T == void) return true;
    switch (@typeInfo(T)) {
        .bool => return true,
        .int => |info| return info.bits <= 64,
        .float => return true,
        .@"enum" => return true,
        .optional => |info| return isEDFEncodable(info.child),
        .pointer => |info| {
            if (info.size != .slice) return false;
            if (info.child == u8) return true;
            return isEDFEncodable(info.child);
        },
        .array => |info| return isEDFEncodable(info.child),
        .@"struct" => |info| {
            inline for (info.field_types) |FT| {
                if (!isEDFEncodable(FT)) return false;
            }
            return true;
        },
        .@"union" => |info| {
            if (info.tag_type == null) return false;
            inline for (info.field_types) |FT| {
                if (!isEDFEncodable(FT)) return false;
            }
            return true;
        },
        else => return false,
    }
}

fn decodeWire(alloc: Allocator, env: *types.Envelope) ?Wire {
    const bytes: []const u8 = switch (env.payload) {
        .none => return null,
        .bytes => |b| b,
    };
    if (bytes.len == 0) return null;
    const wire = edf.decode(Wire, alloc, bytes) catch return null;
    if (wire.sys_magic != magic) return null;
    return wire;
}

/// Entry point for behaviours exposing `handle_system`: handles control ops
/// generically and invokes `hooks` for state get/replace.
pub fn dispatch(hooks: Hooks, p: *Proc, env: *types.Envelope) void {
    var arena_state = std.heap.ArenaAllocator.init(p.node.alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const wire = decodeWire(arena, env) orelse return;
    apply(hooks, p, env, wire.request, arena);
}

/// Generic fallback for behaviours without `handle_system`. Returns true when
/// the envelope was a sys request (even if the op is unsupported).
pub fn tryDispatchDefault(p: *Proc, env: *types.Envelope) bool {
    var arena_state = std.heap.ArenaAllocator.init(p.node.alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const wire = decodeWire(arena, env) orelse return false;
    apply(.{}, p, env, wire.request, arena);
    return true;
}

fn sendErr(p: *Proc, env: *types.Envelope, name: []const u8) void {
    _ = p.node.sendReply(env.from, env.ref, Response{ .ok = false, .error_name = name });
}

fn sendOkBytes(p: *Proc, env: *types.Envelope, payload: []const u8) void {
    _ = p.node.sendReply(env.from, env.ref, Response{ .payload = payload });
}

fn apply(hooks: Hooks, p: *Proc, env: *types.Envelope, req: Request, arena: Allocator) void {
    switch (req) {
        .get_status => {
            const status = statusOf(hooks, p);
            const bytes = edf.encode(arena, status) catch |err| return sendErr(p, env, @errorName(err));
            sendOkBytes(p, env, bytes);
        },
        .get_state => {
            const f = hooks.get_state orelse return sendErr(p, env, "unsupported");
            const ctx = hooks.ctx orelse return sendErr(p, env, "unsupported");
            const bytes = f(ctx, arena) catch |err| {
                const name: []const u8 = if (err == error.Unsupported) "unsupported" else @errorName(err);
                return sendErr(p, env, name);
            };
            sendOkBytes(p, env, bytes);
        },
        .replace_state => |state_bytes| {
            const f = hooks.replace_state orelse return sendErr(p, env, "unsupported");
            const ctx = hooks.ctx orelse return sendErr(p, env, "unsupported");
            f(ctx, state_bytes, arena) catch |err| {
                const name: []const u8 = if (err == error.Unsupported) "unsupported" else @errorName(err);
                return sendErr(p, env, name);
            };
            appendTrace(p, .state, env.from, env.ref, "replace_state");
            _ = p.node.sendReply(env.from, env.ref, Response{});
        },
        .@"suspend" => {
            p.suspended = true;
            appendTrace(p, .@"suspend", env.from, env.ref, "");
            _ = p.node.sendReply(env.from, env.ref, Response{});
        },
        .@"resume" => {
            p.suspended = false;
            appendTrace(p, .@"resume", env.from, env.ref, "");
            _ = p.node.sendReply(env.from, env.ref, Response{});
        },
        .trace => |on| {
            if (on) {
                if (p.trace_ring == null) {
                    p.trace_ring = createRing(p.node.alloc) catch return sendErr(p, env, "OutOfMemory");
                }
            } else {
                freeTraceRing(p.node.alloc, p);
            }
            _ = p.node.sendReply(env.from, env.ref, Response{});
        },
        .get_log => {
            const bytes = encodeLog(p, arena) catch |err| return sendErr(p, env, @errorName(err));
            sendOkBytes(p, env, bytes);
        },
    }
}

fn statusOf(hooks: Hooks, p: *Proc) Status {
    var bstate: []const u8 = "";
    if (hooks.state_name) |f| {
        if (hooks.ctx) |ctx| bstate = f(ctx);
    }
    return .{
        .pid = p.pid,
        .name = p.name orelse "",
        .behavior = p.behavior.name,
        .kind = p.behavior.kind.name(),
        .state = p.stateName(),
        .behavior_state = bstate,
        .behavior_version = p.behavior_version,
        .suspended = p.suspended,
        .mailbox_len = p.mb_count,
        .reductions = p.total_reductions,
        .links = @intCast(p.links.items.len),
        .watchers = @intCast(p.watchers.items.len),
        .monitored = @intCast(p.monitored.items.len),
        .tracing = p.trace_ring != null,
        .trace_entries = if (p.trace_ring) |r| @intCast(r.len) else 0,
    };
}

fn encodeLog(p: *Proc, arena: Allocator) ![]u8 {
    var events: std.ArrayList(TraceEvent) = .empty;
    if (p.trace_ring) |ring| {
        const start = if (ring.len < ring.filter.limit) 0 else ring.head;
        var i: usize = 0;
        while (i < ring.len) : (i += 1) {
            const e = &ring.entries[(start + i) % ring.filter.limit];
            try events.append(arena, .{
                .seq = e.seq,
                .timestamp_ms = e.timestamp_ms,
                .kind = @tagName(e.kind),
                .from = e.from,
                .ref = e.ref,
                .detail = e.detailText(),
            });
        }
    }
    return edf.encode(arena, events.items);
}

fn sendRequest(node: *Node, pid: Pid, req: Request, timeout_ms: u32, arena: Allocator) !Response {
    _ = node;
    const wire = Wire{ .request = req };
    const resp = try runtime.callSystemValue(pid, wire, Response, timeout_ms, arena);
    if (!resp.ok) {
        if (std.mem.eql(u8, resp.error_name, "unsupported")) return error.Unsupported;
        if (std.mem.eql(u8, resp.error_name, "InvalidState")) return error.InvalidState;
        return error.SysFailure;
    }
    return resp;
}

pub fn getStatus(node: *Node, pid: Pid, timeout_ms: u32, alloc: Allocator) !Status {
    var arena_state = std.heap.ArenaAllocator.init(node.alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const resp = try sendRequest(node, pid, .get_status, timeout_ms, arena);
    if (resp.payload.len == 0) return error.SysFailure;
    return try edf.decode(Status, alloc, resp.payload);
}

pub fn getState(node: *Node, pid: Pid, comptime T: type, timeout_ms: u32, alloc: Allocator) !T {
    var arena_state = std.heap.ArenaAllocator.init(node.alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const resp = try sendRequest(node, pid, .get_state, timeout_ms, arena);
    if (resp.payload.len == 0) return error.SysFailure;
    return try edf.decode(T, alloc, resp.payload);
}

pub fn getStateRaw(node: *Node, pid: Pid, timeout_ms: u32, alloc: Allocator) ![]u8 {
    var arena_state = std.heap.ArenaAllocator.init(node.alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const resp = try sendRequest(node, pid, .get_state, timeout_ms, arena);
    if (resp.payload.len == 0) return error.SysFailure;
    return try alloc.dupe(u8, resp.payload);
}

pub fn replaceState(node: *Node, pid: Pid, value: anytype, timeout_ms: u32) !void {
    var arena_state = std.heap.ArenaAllocator.init(node.alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const bytes = try edf.encode(arena, value);
    _ = try sendRequest(node, pid, .{ .replace_state = bytes }, timeout_ms, arena);
}

pub fn @"suspend"(node: *Node, pid: Pid, timeout_ms: u32) !void {
    var arena_state = std.heap.ArenaAllocator.init(node.alloc);
    defer arena_state.deinit();
    _ = try sendRequest(node, pid, .@"suspend", timeout_ms, arena_state.allocator());
}

pub fn @"resume"(node: *Node, pid: Pid, timeout_ms: u32) !void {
    var arena_state = std.heap.ArenaAllocator.init(node.alloc);
    defer arena_state.deinit();
    _ = try sendRequest(node, pid, .@"resume", timeout_ms, arena_state.allocator());
}

pub fn trace(node: *Node, pid: Pid, on: bool, timeout_ms: u32) !void {
    var arena_state = std.heap.ArenaAllocator.init(node.alloc);
    defer arena_state.deinit();
    _ = try sendRequest(node, pid, .{ .trace = on }, timeout_ms, arena_state.allocator());
}

pub fn getLog(node: *Node, pid: Pid, timeout_ms: u32, alloc: Allocator) ![]TraceEvent {
    var arena_state = std.heap.ArenaAllocator.init(node.alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const resp = try sendRequest(node, pid, .get_log, timeout_ms, arena);
    if (resp.payload.len == 0) return &[_]TraceEvent{};
    return try edf.decode([]TraceEvent, alloc, resp.payload);
}

/// Local only. Starting a new filter clears history; null releases storage.
pub fn configureTrace(node: *Node, pid: Pid, filter: ?TraceFilter) !void {
    if (filter) |f| if (f.limit == 0 or f.limit > trace_capacity) return error.InvalidLimit;
    const Change = struct {
        target: Pid,
        config: ?TraceFilter,
        result: anyerror!void = {},
        fn run(n: *Node, raw: *anyopaque) void {
            const c: *@This() = @ptrCast(@alignCast(raw));
            const p = n.lookupProc(c.target) orelse {
                c.result = error.NoProcess;
                return;
            };
            if (c.config) |f| {
                const ring = p.trace_ring orelse createRing(n.alloc) catch |err| {
                    c.result = err;
                    return;
                };
                ring.filter = f;
                ring.head = 0;
                ring.len = 0;
                p.trace_ring = ring;
            } else freeTraceRing(n.alloc, p);
        }
    };
    var change = Change{ .target = pid, .config = filter };
    node.runOnScheduler(Change.run, &change);
    return change.result;
}

pub const TraceMetadata = struct { seq: u64, timestamp_ms: i64, kind: TraceKind, from: Pid, ref: Ref };
pub const TraceSnapshot = struct { enabled: bool, capacity: usize, events: []const TraceMetadata };

/// Read without injecting a system message into the observed process.
/// Caller owns the events slice. Never export detailText or payloads.
pub fn traceSnapshot(node: *Node, pid: Pid, limit: usize, alloc: Allocator) !TraceSnapshot {
    if (limit > trace_capacity) return error.InvalidLimit;
    const Read = struct {
        target: Pid,
        limit: usize,
        alloc: Allocator,
        result: anyerror!TraceSnapshot = error.NoProcess,
        fn run(n: *Node, raw: *anyopaque) void {
            const c: *@This() = @ptrCast(@alignCast(raw));
            const p = n.lookupProc(c.target) orelse return;
            const ring = p.trace_ring orelse {
                c.result = .{ .enabled = false, .capacity = 0, .events = &.{} };
                return;
            };
            const out = c.alloc.alloc(TraceMetadata, @min(c.limit, ring.len)) catch |err| {
                c.result = err;
                return;
            };
            const cap = ring.filter.limit;
            for (out, 0..) |*item, i| {
                const e = &ring.entries[(ring.head + cap - out.len + i) % cap];
                item.* = .{ .seq = e.seq, .timestamp_ms = e.timestamp_ms, .kind = e.kind, .from = e.from, .ref = e.ref };
            }
            c.result = .{ .enabled = true, .capacity = cap, .events = out };
        }
    };
    var read = Read{ .target = pid, .limit = limit, .alloc = alloc };
    node.runOnScheduler(Read.run, &read);
    return read.result;
}

/// The termination marker is not itself a received message.
pub fn lastMessageKind(p: *Proc) ?TraceKind {
    const ring = p.trace_ring orelse return null;
    const cap = ring.filter.limit;
    for (0..ring.len) |i| {
        const kind = ring.entries[(ring.head + cap - 1 - i) % cap].kind;
        switch (kind) {
            .terminate, .state, .@"suspend", .@"resume" => continue,
            else => return kind,
        }
    }
    return null;
}
