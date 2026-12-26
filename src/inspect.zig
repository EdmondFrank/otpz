//! Read-side introspection snapshots for the observer.
//!
//! Scheduler-owned state (process table, names, events) is read inside a
//! `Node.runOnScheduler` callback so external observer threads never race the
//! scheduler. Everything returned is copied into the caller's allocator (an
//! arena per HTTP request).
const std = @import("std");
const types = @import("types.zig");
const runtime = @import("runtime.zig");
const application = @import("application.zig");
const supervisor = @import("supervisor.zig");
const events = @import("events.zig");
const dist = @import("dist.zig");
const hotload = @import("hotload.zig");
const log_mod = @import("log.zig");
const metrics_mod = @import("metrics.zig");
const builtin = @import("builtin");

pub const schema_version: u32 = 1;

const Allocator = std.mem.Allocator;
const Node = runtime.Node;
const Pid = types.Pid;
const Proc = runtime.Proc;
const ExitReason = types.ExitReason;

fn nowNs(node: *Node) i96 {
    return std.Io.Timestamp.now(node.io, .awake).nanoseconds;
}

fn uptimeMs(node: *Node, created_ns: i96) u64 {
    if (created_ns <= 0) return 0;
    const now = nowNs(node);
    if (now <= created_ns) return 0;
    return @intCast(@divTrunc(now - created_ns, 1_000_000));
}

fn containsIgnoreCase(haystack: []const u8, needle: []const u8) bool {
    if (needle.len == 0) return true;
    if (needle.len > haystack.len) return false;
    var i: usize = 0;
    while (i + needle.len <= haystack.len) : (i += 1) {
        var j: usize = 0;
        while (j < needle.len) : (j += 1) {
            if (std.ascii.toLower(haystack[i + j]) != std.ascii.toLower(needle[j])) break;
        }
        if (j == needle.len) return true;
    }
    return false;
}

fn eqlIgnoreCase(a: []const u8, b: []const u8) bool {
    if (a.len != b.len) return false;
    for (a, b) |ca, cb| {
        if (std.ascii.toLower(ca) != std.ascii.toLower(cb)) return false;
    }
    return true;
}

// ---------------------------------------------------------------------------
// Node
// ---------------------------------------------------------------------------

pub const StateCount = struct {
    name: []const u8,
    count: u32,
};

pub const Pressure = struct {
    scheduler_busy_ns: u64,
    scheduler_idle_ns: u64,
    mailbox_full: u64 = 0,
    mailbox_peak_depth: u64 = 0,
    arena_capacity_bytes: u64 = 0,
};
pub const NodeInfo = struct {
    pressure: Pressure,
    schema_version: u32,
    name: []const u8,
    id: u32,
    uptime_ms: u64,
    log_level: []const u8,
    max_procs: u32,
    stack_bytes: u32,
    mailbox_max: u32,
    mailbox_overflow: []const u8,
    reduction_budget: u32,
    stack_slabs: u32,
    stack_bytes_allocated: u64,
    stack_free: u32,
    stack_acquisitions: u64,
    stack_reuses: u64,
    stack_large_acquisitions: u64,
    proc_pool_created: u32,
    proc_pool_in_use: u32,
    proc_pool_peak: u32,
    proc_pool_chunks: u32,
    proc_pool_max: u32,
    timers_pending: u32,
    send_timers: u32,
    named_timers: u32,
    pending_calls: u32,
    mailbox_messages: u64,
    mailbox_payload_bytes: u64,
    payload_pool: runtime.PayloadPoolStats,
    memory_estimate_bytes: u64,
    total_reductions: u64,
    total_links: u64,
    total_watchers: u64,
    total_monitored: u64,
    os: []const u8,
    arch: []const u8,
    cpu_count: u32,
    listen: []const u8,
    procs_total: u32,
    procs_alive: u32,
    names: u32,
    events_owned: u32,
    events_subscribed: u32,
    modules: u32,
    peers: u32,
    metrics: metrics_mod.Snapshot,
    states: []const StateCount,
};

const NodeCtx = struct { alloc: Allocator, out: NodeInfo = undefined };

fn collectNodeInfo(n: *Node, p: *anyopaque) void {
    const c: *NodeCtx = @ptrCast(@alignCast(p));
    const a = c.alloc;
    var runnable: u32 = 0;
    var running: u32 = 0;
    var waiting_mailbox: u32 = 0;
    var waiting_select: u32 = 0;
    var waiting_call: u32 = 0;
    var terminating: u32 = 0;
    var suspended: u32 = 0;
    var total: u32 = 0;
    var alive: u32 = 0;
    const elapsed: u64 = @intCast(std.Io.Timestamp.now(n.io, .awake).nanoseconds - n.created_ns);
    var pressure = Pressure{ .scheduler_busy_ns = elapsed -| n.scheduler_idle_ns, .scheduler_idle_ns = n.scheduler_idle_ns };
    var mailbox_messages: u64 = 0;
    var mailbox_payload_bytes: u64 = 0;
    var memory_estimate_bytes: u64 = 0;
    var total_reductions: u64 = 0;
    var total_links: u64 = 0;
    var total_watchers: u64 = 0;
    var total_monitored: u64 = 0;
    var it = n.procs.valueIterator();
    while (it.next()) |pp| {
        const proc = pp.*;
        total += 1;
        if (proc.alive.load(.acquire)) alive += 1;
        const limit = proc.mailbox_max orelse n.options.mailbox_max;
        if (limit != 0 and proc.mb_count >= limit) pressure.mailbox_full += 1;
        pressure.mailbox_peak_depth = @max(pressure.mailbox_peak_depth, proc.mb_count);
        pressure.arena_capacity_bytes +|= proc.arena_state.queryCapacity();
        mailbox_messages += @as(u64, proc.mb_count);
        mailbox_payload_bytes += proc.mailbox_payload_bytes;
        if (proc.state != .finished) memory_estimate_bytes +|= runtime.procMemoryEstimate(proc);
        total_reductions +|= proc.total_reductions;
        total_links += @as(u64, proc.links.items.len);
        total_watchers += @as(u64, proc.watchers.items.len);
        total_monitored += @as(u64, proc.monitored.items.len);
        const st = proc.stateName();
        if (std.mem.eql(u8, st, "runnable")) {
            runnable += 1;
        } else if (std.mem.eql(u8, st, "running")) {
            running += 1;
        } else if (std.mem.eql(u8, st, "waiting_mailbox")) {
            waiting_mailbox += 1;
        } else if (std.mem.eql(u8, st, "waiting_select")) {
            waiting_select += 1;
        } else if (std.mem.eql(u8, st, "waiting_call")) {
            waiting_call += 1;
        } else if (std.mem.eql(u8, st, "terminating")) {
            terminating += 1;
        } else if (std.mem.eql(u8, st, "suspended")) {
            suspended += 1;
        }
    }
    var states: [7]StateCount = .{
        .{ .name = "runnable", .count = runnable },
        .{ .name = "running", .count = running },
        .{ .name = "waiting_mailbox", .count = waiting_mailbox },
        .{ .name = "waiting_select", .count = waiting_select },
        .{ .name = "waiting_call", .count = waiting_call },
        .{ .name = "terminating", .count = terminating },
        .{ .name = "suspended", .count = suspended },
    };
    const states_slice = a.dupe(StateCount, &states) catch &[_]StateCount{};
    var peers: u32 = 0;
    if (n.dist.snapshot(a)) |conns| {
        peers = @intCast(conns.len);
    } else |_| {}
    var module_count: u32 = 0;
    if (hotload.whichModules(n, a)) |mods| {
        module_count = @intCast(mods.len);
    } else |_| {}
    const ss = n.stackStats();
    const ps = n.procStats();
    const cpu_raw: usize = std.Thread.getCpuCount() catch 0;
    const cpu_count_u32: u32 = @intCast(@min(cpu_raw, @as(usize, std.math.maxInt(u32))));
    c.out = .{
        .schema_version = schema_version,
        .name = a.dupe(u8, n.name) catch n.name,
        .id = n.id,
        .uptime_ms = uptimeMs(n, n.created_ns),
        .log_level = n.log.getLevel().label(),
        .max_procs = n.options.max_procs,
        .stack_bytes = n.options.stack_bytes,
        .mailbox_max = n.options.mailbox_max,
        .mailbox_overflow = @tagName(n.options.mailbox_overflow),
        .reduction_budget = n.options.reduction_budget,
        .stack_slabs = ss.slabs,
        .stack_bytes_allocated = ss.allocated_bytes,
        .stack_free = ss.free_stacks,
        .stack_acquisitions = ss.acquisitions,
        .stack_reuses = ss.reuses,
        .stack_large_acquisitions = ss.large_acquisitions,
        .proc_pool_created = ps.created,
        .proc_pool_in_use = ps.in_use,
        .proc_pool_peak = ps.peak,
        .proc_pool_chunks = ps.chunks,
        .proc_pool_max = ps.max,
        .timers_pending = @intCast(n.timers.items.len),
        .send_timers = @intCast(n.send_timers.count()),
        .named_timers = @intCast(n.named_timers.count()),
        .pending_calls = @intCast(n.pending.count()),
        .pressure = pressure,
        .mailbox_messages = mailbox_messages,
        .mailbox_payload_bytes = mailbox_payload_bytes,
        .payload_pool = n.payloadPoolStats(),
        .memory_estimate_bytes = memory_estimate_bytes,
        .total_reductions = total_reductions,
        .total_links = total_links,
        .total_watchers = total_watchers,
        .total_monitored = total_monitored,
        .os = @tagName(builtin.os.tag),
        .arch = @tagName(builtin.cpu.arch),
        .cpu_count = cpu_count_u32,
        .listen = if (n.options.listen) |l| (a.dupe(u8, l) catch l) else "",
        .procs_total = total,
        .procs_alive = alive,
        .names = @intCast(n.names.count()),
        .events_owned = @intCast(n.events.owned.count()),
        .events_subscribed = @intCast(n.events.subscribed.count()),
        .modules = module_count,
        .peers = peers,
        .metrics = n.metrics.snapshot(),
        .states = states_slice,
    };
}

pub fn nodeInfo(node: *Node, alloc: Allocator) !NodeInfo {
    var ctx = NodeCtx{ .alloc = alloc };
    node.runOnScheduler(collectNodeInfo, &ctx);
    return ctx.out;
}

// ---------------------------------------------------------------------------
// Processes
// ---------------------------------------------------------------------------

pub const ProcessSort = enum {
    pid,
    name,
    state,
    mailbox,
    reductions,
    memory,
    uptime,
    messages_in,
    messages_out,

    pub fn parse(text: []const u8) ?ProcessSort {
        if (std.mem.eql(u8, text, "pid")) return .pid;
        if (std.mem.eql(u8, text, "name")) return .name;
        if (std.mem.eql(u8, text, "state")) return .state;
        if (std.mem.eql(u8, text, "mailbox")) return .mailbox;
        if (std.mem.eql(u8, text, "reductions")) return .reductions;
        if (std.mem.eql(u8, text, "memory")) return .memory;
        if (std.mem.eql(u8, text, "uptime")) return .uptime;
        if (std.mem.eql(u8, text, "messages_in")) return .messages_in;
        if (std.mem.eql(u8, text, "messages_out")) return .messages_out;
        return null;
    }
};

pub const SortOrder = enum {
    asc,
    desc,

    pub fn parse(text: []const u8) ?SortOrder {
        if (std.mem.eql(u8, text, "asc")) return .asc;
        if (std.mem.eql(u8, text, "desc")) return .desc;
        return null;
    }
};

pub const Filter = struct {
    name: ?[]const u8 = null,
    behavior: ?[]const u8 = null,
    state: ?[]const u8 = null,
    min_mailbox: u32 = 0,
    min_reductions: u64 = 0,
    min_memory: u64 = 0,
    start_id: u64 = 0,
    sort: ProcessSort = .pid,
    order: SortOrder = .asc,
    offset: u32 = 0,
    limit: u32 = 500,
};

pub const ProcessShort = struct {
    pid: Pid,
    name: []const u8,
    behavior: []const u8,
    kind: []const u8,
    state: []const u8,
    mailbox: u32,
    mailbox_max: u32,
    mailbox_queues: [4]u32,
    priority: []const u8,
    trap_exit: bool,
    parent: Pid,
    messages_in: u64,
    messages_out: u64,
    uptime_ms: u64,
    total_reductions: u64,
    current_reductions: u32,
    stack_bytes: u32,
    arena_bytes: u64,
    arena_high_water_bytes: u64,
    mailbox_payload_bytes: u64,
    memory_bytes: u64,
    links: u32,
    watchers: u32,
    monitored: u32,
    has_timeout: bool,
    stop_requested: bool,
    suspended: bool,
    tracing: bool,
};

pub const ProcessList = struct {
    processes: []const ProcessShort,
    matched: u32,
    truncated: bool,
    offset: u32 = 0,
    sort: []const u8 = "pid",
    order: []const u8 = "asc",
};

pub const WatcherInfo = struct { pid: Pid, ref: types.Ref };

pub const ProcessInfo = struct {
    info: ProcessShort,
    links: []const Pid,
    watchers: []const WatcherInfo,
    monitored: []const WatcherInfo,
    events: []const []const u8,
    children: []const Pid,
    exit_kind: []const u8,
    exit_msg: []const u8,
    stop_kind: []const u8,
    stop_msg: []const u8,
};

fn matchesFilter(proc: *Proc, f: Filter) bool {
    if (f.name) |needle| {
        const nm = proc.name orelse return false;
        if (!containsIgnoreCase(nm, needle)) return false;
    }
    if (f.behavior) |needle| {
        if (!containsIgnoreCase(proc.behavior.name, needle)) return false;
    }
    if (f.state) |needle| {
        if (!eqlIgnoreCase(proc.stateName(), needle)) return false;
    }
    if (f.min_mailbox > 0 and proc.mb_count < f.min_mailbox) return false;
    if (f.min_reductions > 0 and proc.total_reductions < f.min_reductions) return false;
    if (f.min_memory > 0 and runtime.procMemoryEstimate(proc) < f.min_memory) return false;
    return true;
}

fn shortOf(n: *Node, proc: *Proc, a: Allocator) !ProcessShort {
    return .{
        .pid = proc.pid,
        .name = try a.dupe(u8, proc.name orelse ""),
        .behavior = try a.dupe(u8, proc.behavior.name),
        .kind = proc.behavior.kind.name(),
        .state = proc.stateName(),
        .mailbox = proc.mb_count,
        .mailbox_max = proc.mailbox_max orelse n.options.mailbox_max,
        .mailbox_queues = proc.mb_counts,
        .priority = proc.send_priority.name(),
        .trap_exit = proc.trap_exit,
        .parent = proc.parent,
        .messages_in = proc.messages_in,
        .messages_out = proc.messages_out,
        .uptime_ms = uptimeMs(n, proc.created_ns),
        .total_reductions = proc.total_reductions,
        .current_reductions = proc.reductions,
        .stack_bytes = @intCast(proc.stack.len),
        .arena_bytes = @intCast(proc.arena_state.queryCapacity()),
        .arena_high_water_bytes = proc.arena_high_water_bytes,
        .mailbox_payload_bytes = proc.mailbox_payload_bytes,
        .memory_bytes = runtime.procMemoryEstimate(proc),
        .links = @intCast(proc.links.items.len),
        .watchers = @intCast(proc.watchers.items.len),
        .monitored = @intCast(proc.monitored.items.len),
        .has_timeout = proc.timeout_timer.pending,
        .stop_requested = proc.stop_requested,
        .suspended = proc.suspended,
        .tracing = proc.trace_ring != null,
    };
}

fn cmpInt(comptime T: type, x: T, y: T) std.math.Order {
    if (x < y) return .lt;
    if (x > y) return .gt;
    return .eq;
}

const ProcSortCtx = struct {
    sort: ProcessSort,
    order: SortOrder,

    fn primary(self: ProcSortCtx, a: ProcessShort, b: ProcessShort) std.math.Order {
        return switch (self.sort) {
            .pid => cmpInt(u64, a.pid.id, b.pid.id),
            .name => std.mem.order(u8, a.name, b.name),
            .state => std.mem.order(u8, a.state, b.state),
            .mailbox => cmpInt(u32, a.mailbox, b.mailbox),
            .reductions => cmpInt(u64, a.total_reductions, b.total_reductions),
            .memory => cmpInt(u64, a.memory_bytes, b.memory_bytes),
            .uptime => cmpInt(u64, a.uptime_ms, b.uptime_ms),
            .messages_in => cmpInt(u64, a.messages_in, b.messages_in),
            .messages_out => cmpInt(u64, a.messages_out, b.messages_out),
        };
    }

    fn lessThan(self: ProcSortCtx, a: ProcessShort, b: ProcessShort) bool {
        const p = self.primary(a, b);
        if (p == .eq) return a.pid.id < b.pid.id;
        return if (self.order == .asc) p == .lt else p == .gt;
    }
};

const ListCtx = struct {
    alloc: Allocator,
    filter: Filter,
    out: ProcessList = .{ .processes = &.{}, .matched = 0, .truncated = false },
    err: ?anyerror = null,
};

fn collectProcessList(n: *Node, p: *anyopaque) void {
    const c: *ListCtx = @ptrCast(@alignCast(p));
    const a = c.alloc;
    var all: std.ArrayList(ProcessShort) = .empty;
    defer all.deinit(a);
    var it = n.procs.valueIterator();
    while (it.next()) |pp| {
        const proc = pp.*;
        if (proc.state == .finished) continue;
        if (!matchesFilter(proc, c.filter)) continue;
        if (proc.pid.id < c.filter.start_id) continue;
        const s = shortOf(n, proc, a) catch |err| {
            c.err = err;
            return;
        };
        all.append(a, s) catch |err| {
            c.err = err;
            return;
        };
    }
    const sort_ctx = ProcSortCtx{ .sort = c.filter.sort, .order = c.filter.order };
    std.mem.sort(ProcessShort, all.items, sort_ctx, ProcSortCtx.lessThan);
    const matched = all.items.len;
    const offset = @min(@as(usize, c.filter.offset), matched);
    const limit: usize = if (c.filter.limit == 0) 500 else c.filter.limit;
    const take = @min(matched - offset, limit);
    const slice = a.alloc(ProcessShort, take) catch |err| {
        c.err = err;
        return;
    };
    @memcpy(slice, all.items[offset .. offset + take]);
    c.out = .{
        .processes = slice,
        .matched = @intCast(matched),
        .truncated = offset + take < matched,
        .offset = @intCast(offset),
        .sort = @tagName(c.filter.sort),
        .order = @tagName(c.filter.order),
    };
}

pub fn processList(node: *Node, alloc: Allocator, filter: Filter) !ProcessList {
    var ctx = ListCtx{ .alloc = alloc, .filter = filter };
    node.runOnScheduler(collectProcessList, &ctx);
    if (ctx.err) |e| return e;
    return ctx.out;
}

const InfoCtx = struct {
    alloc: Allocator,
    pid: Pid,
    out: ?ProcessInfo = null,
    err: ?anyerror = null,
};

fn collectProcessInfo(n: *Node, p: *anyopaque) void {
    const c: *InfoCtx = @ptrCast(@alignCast(p));
    const a = c.alloc;
    if (c.pid.node != n.id) return;
    const proc = n.procs.get(c.pid.id) orelse return;
    if (proc.state == .finished) return;
    const short = shortOf(n, proc, a) catch |err| {
        c.err = err;
        return;
    };
    const links = a.alloc(Pid, proc.links.items.len) catch |err| {
        c.err = err;
        return;
    };
    @memcpy(links, proc.links.items);
    const watched = a.alloc(WatcherInfo, proc.watchers.items.len) catch |err| {
        c.err = err;
        return;
    };
    for (proc.watchers.items, 0..) |w, i| watched[i] = .{ .pid = w.pid, .ref = w.ref };
    const monitoring = a.alloc(WatcherInfo, proc.monitored.items.len) catch |err| {
        c.err = err;
        return;
    };
    for (proc.monitored.items, 0..) |w, i| monitoring[i] = .{ .pid = w.pid, .ref = w.ref };
    const subs = events.processSubscriptions(n, c.pid, a) catch |err| {
        c.err = err;
        return;
    };
    var child_list: std.ArrayList(Pid) = .empty;
    defer child_list.deinit(a);
    var cit = n.procs.valueIterator();
    while (cit.next()) |pp| {
        const other = pp.*;
        if (other.state == .finished) continue;
        if (other.parent.eql(c.pid)) {
            child_list.append(a, other.pid) catch |err| {
                c.err = err;
                return;
            };
        }
    }
    std.mem.sort(Pid, child_list.items, {}, struct {
        fn lt(_: void, x: Pid, y: Pid) bool {
            return x.id < y.id;
        }
    }.lt);
    const children = a.dupe(Pid, child_list.items) catch |err| {
        c.err = err;
        return;
    };
    const exit_msg = a.dupe(u8, proc.exit_reason.msg) catch |err| {
        c.err = err;
        return;
    };
    const stop_msg = a.dupe(u8, proc.stop_reason.msg) catch |err| {
        c.err = err;
        return;
    };
    c.out = .{
        .info = short,
        .links = links,
        .watchers = watched,
        .monitored = monitoring,
        .events = subs,
        .children = children,
        .exit_kind = proc.exit_reason.kind.name(),
        .exit_msg = exit_msg,
        .stop_kind = proc.stop_reason.kind.name(),
        .stop_msg = stop_msg,
    };
}

pub fn processInfo(node: *Node, alloc: Allocator, pid: Pid) !?ProcessInfo {
    var ctx = InfoCtx{ .alloc = alloc, .pid = pid };
    node.runOnScheduler(collectProcessInfo, &ctx);
    if (ctx.err) |e| return e;
    return ctx.out;
}

// ---------------------------------------------------------------------------
// Applications & supervision tree
// ---------------------------------------------------------------------------

pub const AppInfo = struct {
    name: []const u8,
    description: []const u8,
    version: []const u8,
    state: []const u8,
    start_type: []const u8,
    top: ?Pid,
    deps: []const []const u8,
    env: []const application.EnvEntry,
    effective_env: []const application.EnvEntry,
    included: []const []const u8,
    included_by: ?[]const u8,
    phases_completed: u32,
    phases_total: u32,
    members: u32,
    processes: u32,
};

fn isUnder(n: *Node, proc: *Proc, root: Pid) bool {
    if (proc.pid.eql(root)) return true;
    var cur = proc.parent;
    var guard: usize = 0;
    while (guard < 4096) : (guard += 1) {
        if (cur.eql(root)) return true;
        if (cur.id == 0) return false;
        const pp = n.procs.get(cur.id) orelse return false;
        cur = pp.parent;
    }
    return false;
}

fn countSubtree(n: *Node, root: ?Pid) u32 {
    const r = root orelse return 0;
    var count: u32 = 0;
    var it = n.procs.valueIterator();
    while (it.next()) |pp| {
        if (pp.*.state == .finished) continue;
        if (isUnder(n, pp.*, r)) count += 1;
    }
    return count;
}

fn lessApp(_: void, a: AppInfo, b: AppInfo) bool {
    return std.mem.order(u8, a.name, b.name) == .lt;
}

const AppsCtx = struct {
    alloc: Allocator,
    out: []AppInfo = &.{},
    err: ?anyerror = null,
};

fn collectApps(n: *Node, p: *anyopaque) void {
    const c: *AppsCtx = @ptrCast(@alignCast(p));
    const a = c.alloc;
    const snaps = application.snapshot(n, a) catch |err| {
        c.err = err;
        return;
    };
    var out: std.ArrayList(AppInfo) = .empty;
    for (snaps) |s| {
        out.append(a, .{
            .name = s.name,
            .description = s.description,
            .version = s.version,
            .state = @tagName(s.state),
            .start_type = @tagName(s.start_type),
            .top = s.top,
            .deps = s.deps,
            .env = s.env,
            .effective_env = s.effective_env,
            .included = s.included,
            .included_by = s.included_by,
            .phases_completed = s.phases_completed,
            .phases_total = s.phases_total,
            .members = s.members,
            .processes = countSubtree(n, s.top),
        }) catch |err| {
            c.err = err;
            return;
        };
    }
    std.mem.sort(AppInfo, out.items, {}, lessApp);
    c.out = out.toOwnedSlice(a) catch |err| {
        c.err = err;
        return;
    };
}

pub fn applications(node: *Node, alloc: Allocator) ![]AppInfo {
    var ctx = AppsCtx{ .alloc = alloc };
    node.runOnScheduler(collectApps, &ctx);
    if (ctx.err) |e| return e;
    return ctx.out;
}

pub const TreeNode = struct {
    pid: Pid,
    name: []const u8,
    behavior: []const u8,
    kind: []const u8,
    state: []const u8,
    mailbox: u32,
    parent: Pid,
    memory_bytes: u64,
    total_reductions: u64,
    links: u32,
    watchers: u32,
    monitored: u32,
    significant: bool = false,
    dynamic: bool = false,
    shutdown_ms: u64 = 0,
    auto_shutdown: []const u8 = "",
};

fn treeNodeOf(proc: *Proc, parent: ?*Proc, a: Allocator) !TreeNode {
    var significant = false;
    var dynamic = false;
    var shutdown_ms: u64 = 0;
    if (parent) |par| {
        if (supervisor.childMeta(par.behavior, proc.pid)) |meta| {
            significant = meta.significant;
            dynamic = meta.dynamic;
            shutdown_ms = meta.shutdown_ms;
        }
    }
    var auto_shutdown: []const u8 = "";
    if (supervisor.autoShutdownName(proc.behavior)) |name| auto_shutdown = try a.dupe(u8, name);
    return .{
        .pid = proc.pid,
        .name = try a.dupe(u8, proc.name orelse ""),
        .behavior = try a.dupe(u8, proc.behavior.name),
        .kind = proc.behavior.kind.name(),
        .state = proc.stateName(),
        .mailbox = proc.mb_count,
        .parent = proc.parent,
        .memory_bytes = runtime.procMemoryEstimate(proc),
        .total_reductions = proc.total_reductions,
        .links = @intCast(proc.links.items.len),
        .watchers = @intCast(proc.watchers.items.len),
        .monitored = @intCast(proc.monitored.items.len),
        .significant = significant,
        .dynamic = dynamic,
        .shutdown_ms = shutdown_ms,
        .auto_shutdown = auto_shutdown,
    };
}

pub const Tree = struct {
    root: Pid,
    nodes: []const TreeNode,
    truncated: bool,
};

const TreeCtx = struct {
    alloc: Allocator,
    root: Pid,
    limit: u32,
    out: Tree = .{ .root = Pid.zero, .nodes = &.{}, .truncated = false },
    err: ?anyerror = null,
};

fn lessTree(_: void, a: TreeNode, b: TreeNode) bool {
    return a.pid.id < b.pid.id;
}

fn collectTree(n: *Node, p: *anyopaque) void {
    const c: *TreeCtx = @ptrCast(@alignCast(p));
    const a = c.alloc;
    // Children are always spawned after their parent, so walking pids in
    // ascending order keeps the parent known before its descendants.
    var nodes: std.ArrayList(TreeNode) = .empty;
    var it = n.procs.valueIterator();
    while (it.next()) |pp| {
        const proc = pp.*;
        if (proc.state == .finished) continue;
        if (proc.pid.eql(c.root)) {
            nodes.append(a, treeNodeOf(proc, null, a) catch |err| {
                c.err = err;
                return;
            }) catch |err| {
                c.err = err;
                return;
            };
        }
    }
    std.mem.sort(TreeNode, nodes.items, {}, lessTree);
    var in_tree = std.AutoHashMapUnmanaged(u64, void){};
    defer in_tree.deinit(a);
    if (nodes.items.len > 0) in_tree.put(a, c.root.id, {}) catch {};
    // Re-scan all processes in id order and pull in descendants of collected nodes.
    var all: std.ArrayList(*Proc) = .empty;
    defer all.deinit(a);
    var it2 = n.procs.valueIterator();
    while (it2.next()) |pp| {
        if (pp.*.state == .finished) continue;
        all.append(a, pp.*) catch |err| {
            c.err = err;
            return;
        };
    }
    std.mem.sort(*Proc, all.items, {}, struct {
        fn lt(_: void, x: *Proc, y: *Proc) bool {
            return x.pid.id < y.pid.id;
        }
    }.lt);
    const limit: usize = if (c.limit == 0) 1000 else c.limit;
    var truncated = false;
    for (all.items) |proc| {
        if (proc.pid.eql(c.root)) continue;
        if (in_tree.contains(proc.parent.id)) {
            if (nodes.items.len >= limit) {
                truncated = true;
                break;
            }
            in_tree.put(a, proc.pid.id, {}) catch {};
            var par_proc: ?*Proc = null;
            if (proc.parent.id != 0) {
                if (n.procs.get(proc.parent.id)) |pp| {
                    if (pp.state != .finished) par_proc = pp;
                }
            }
            nodes.append(a, treeNodeOf(proc, par_proc, a) catch |err| {
                c.err = err;
                return;
            }) catch |err| {
                c.err = err;
                return;
            };
        }
    }
    std.mem.sort(TreeNode, nodes.items, {}, lessTree);
    c.out = .{
        .root = c.root,
        .nodes = nodes.toOwnedSlice(a) catch |err| err: {
            c.err = err;
            break :err &.{};
        },
        .truncated = truncated,
    };
}

pub fn tree(node: *Node, alloc: Allocator, root: Pid, limit: u32) !Tree {
    var ctx = TreeCtx{ .alloc = alloc, .root = root, .limit = limit };
    node.runOnScheduler(collectTree, &ctx);
    if (ctx.err) |e| return e;
    return ctx.out;
}

// ---------------------------------------------------------------------------
// Events / network / modules / metrics / logs
// ---------------------------------------------------------------------------

pub const EventList = struct {
    owned: []events.Info,
    subscribed: []events.SubscribedInfo,
};

const EventsCtx = struct {
    alloc: Allocator,
    out: EventList = .{ .owned = &.{}, .subscribed = &.{} },
    err: ?anyerror = null,
};

fn collectEvents(n: *Node, p: *anyopaque) void {
    const c: *EventsCtx = @ptrCast(@alignCast(p));
    const snap = events.snapshot(n, c.alloc) catch |err| {
        c.err = err;
        return;
    };
    c.out = .{ .owned = snap.owned, .subscribed = snap.subscribed };
}

pub fn eventList(node: *Node, alloc: Allocator) !EventList {
    var ctx = EventsCtx{ .alloc = alloc };
    node.runOnScheduler(collectEvents, &ctx);
    if (ctx.err) |e| return e;
    return ctx.out;
}

pub fn eventInfo(node: *Node, alloc: Allocator, name: []const u8) !?events.Info {
    const list = try eventList(node, alloc);
    for (list.owned) |e| {
        if (std.mem.eql(u8, e.name, name)) return e;
    }
    return null;
}

pub const NetworkInfo = struct {
    listen: []const u8,
    connections: []dist.Manager.ConnectionInfo,
    metrics: metrics_mod.Snapshot,
};

const NetCtx = struct {
    alloc: Allocator,
    out: NetworkInfo = .{ .listen = "", .connections = &.{}, .metrics = undefined },
    err: ?anyerror = null,
};

fn collectNetwork(n: *Node, p: *anyopaque) void {
    const c: *NetCtx = @ptrCast(@alignCast(p));
    const conns = n.dist.snapshot(c.alloc) catch |err| {
        c.err = err;
        return;
    };
    c.out = .{
        .listen = if (n.options.listen) |l| (c.alloc.dupe(u8, l) catch l) else "",
        .connections = conns,
        .metrics = n.metrics.snapshot(),
    };
}

pub fn networkInfo(node: *Node, alloc: Allocator) !NetworkInfo {
    var ctx = NetCtx{ .alloc = alloc };
    node.runOnScheduler(collectNetwork, &ctx);
    if (ctx.err) |e| return e;
    return ctx.out;
}

const ModulesCtx = struct {
    alloc: Allocator,
    out: []hotload.ModuleInfo = &.{},
    err: ?anyerror = null,
};

fn collectModules(n: *Node, p: *anyopaque) void {
    const c: *ModulesCtx = @ptrCast(@alignCast(p));
    c.out = hotload.whichModules(n, c.alloc) catch |err| {
        c.err = err;
        return;
    };
}

pub fn modules(node: *Node, alloc: Allocator) ![]hotload.ModuleInfo {
    var ctx = ModulesCtx{ .alloc = alloc };
    node.runOnScheduler(collectModules, &ctx);
    if (ctx.err) |e| return e;
    return ctx.out;
}

pub const MetricsInfo = struct {
    sync_call_latency: metrics_mod.Distribution,
    pressure: Pressure,
    snapshot: metrics_mod.Snapshot,
    counters: []metrics_mod.Named,
    gauges: []metrics_mod.Named,
};

pub fn metricsInfo(node: *Node, alloc: Allocator) !MetricsInfo {
    var temp = std.heap.ArenaAllocator.init(alloc);
    defer temp.deinit();
    const info = try nodeInfo(node, temp.allocator());
    return .{
        .pressure = info.pressure,
        .sync_call_latency = node.metrics.sync_call_latency.snapshot(),
        .snapshot = node.metrics.snapshot(),
        .counters = try node.metrics.listCounters(alloc),
        .gauges = try node.metrics.listGauges(alloc),
    };
}

pub fn logs(node: *Node, alloc: Allocator, min_level: log_mod.Level, limit: usize) ![]log_mod.Entry {
    return node.log.snapshot(alloc, min_level, limit);
}

// ---------------------------------------------------------------------------
// Registry tables
// ---------------------------------------------------------------------------

pub const NameEntry = struct {
    name: []const u8,
    pid: Pid,
};

pub const RegistryInfo = struct {
    schema_version: u32,
    names: []const NameEntry,
    events_owned: []const events.Info,
    modules: []const hotload.ModuleInfo,
    peers: []const dist.Manager.ConnectionInfo,
};

const RegistryCtx = struct {
    alloc: Allocator,
    out: RegistryInfo = undefined,
    err: ?anyerror = null,
};

fn collectRegistry(n: *Node, p: *anyopaque) void {
    const c: *RegistryCtx = @ptrCast(@alignCast(p));
    const a = c.alloc;
    var names: std.ArrayList(NameEntry) = .empty;
    defer names.deinit(a);
    var it = n.names.iterator();
    while (it.next()) |entry| {
        const name = a.dupe(u8, entry.key_ptr.*) catch |err| {
            c.err = err;
            return;
        };
        names.append(a, .{
            .name = name,
            .pid = .{ .node = n.id, .id = entry.value_ptr.* },
        }) catch |err| {
            c.err = err;
            return;
        };
    }
    std.mem.sort(NameEntry, names.items, {}, struct {
        fn lt(_: void, x: NameEntry, y: NameEntry) bool {
            return std.mem.order(u8, x.name, y.name) == .lt;
        }
    }.lt);
    const name_slice = names.toOwnedSlice(a) catch |err| {
        c.err = err;
        return;
    };
    const ev_snap = events.snapshot(n, a) catch |err| {
        c.err = err;
        return;
    };
    const mods = hotload.whichModules(n, a) catch |err| {
        c.err = err;
        return;
    };
    const peers = n.dist.snapshot(a) catch |err| {
        c.err = err;
        return;
    };
    c.out = .{
        .schema_version = schema_version,
        .names = name_slice,
        .events_owned = ev_snap.owned,
        .modules = mods,
        .peers = peers,
    };
}

pub fn registry(node: *Node, alloc: Allocator) !RegistryInfo {
    var ctx = RegistryCtx{ .alloc = alloc };
    node.runOnScheduler(collectRegistry, &ctx);
    if (ctx.err) |e| return e;
    return ctx.out;
}

// ---------------------------------------------------------------------------
// Management helpers
// ---------------------------------------------------------------------------

pub fn killProcess(node: *Node, pid: Pid) void {
    node.kill(pid);
}

pub fn exitProcess(node: *Node, pid: Pid, kind: ExitReason.Kind, msg: []const u8) void {
    if (kind == .killed) {
        node.kill(pid);
        return;
    }
    var reason = ExitReason{ .kind = kind, .msg = msg };
    if (kind == .crash and msg.len == 0) reason.msg = "exit";
    node.exitSignal(Pid.zero, pid, reason);
}

fn sample(w: *std.Io.Writer, comptime name: []const u8, comptime kind: []const u8, value: anytype) !void {
    try w.print("# TYPE otpz_" ++ name ++ " " ++ kind ++ "\notpz_" ++ name ++ " {d}\n", .{value});
}

/// Fixed series only: no user names, process IDs or dynamically registered keys.
pub fn prometheus(node: *Node, alloc: Allocator, w: *std.Io.Writer) !void {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const info = try nodeInfo(node, arena.allocator());
    inline for (@typeInfo(metrics_mod.Snapshot).@"struct".field_names) |name| {
        try sample(w, name ++ "_total", "counter", @field(info.metrics, name));
    }
    try sample(w, "processes_alive", "gauge", info.procs_alive);
    try sample(w, "pending_calls", "gauge", info.pending_calls);
    try sample(w, "mailbox_messages", "gauge", info.mailbox_messages);
    try sample(w, "mailbox_payload_bytes", "gauge", info.mailbox_payload_bytes);
    try sample(w, "mailboxes_full", "gauge", info.pressure.mailbox_full);
    try sample(w, "mailbox_max_depth", "gauge", info.pressure.mailbox_peak_depth);
    try sample(w, "arena_capacity_bytes", "gauge", info.pressure.arena_capacity_bytes);
    try sample(w, "scheduler_busy_seconds_total", "counter", @as(f64, @floatFromInt(info.pressure.scheduler_busy_ns)) / 1e9);
    try sample(w, "scheduler_idle_seconds_total", "counter", @as(f64, @floatFromInt(info.pressure.scheduler_idle_ns)) / 1e9);
    const hist = node.metrics.sync_call_latency.snapshot();
    const name = "otpz_sync_call_duration_seconds";
    try w.writeAll("# TYPE " ++ name ++ " histogram\n");
    for (hist.upper_us, hist.cumulative) |bound, count| {
        try w.print(name ++ "_bucket{{le=\"{d}\"}} {d}\n", .{ @as(f64, @floatFromInt(bound)) / 1e6, count });
    }
    try w.print(name ++ "_bucket{{le=\"+Inf\"}} {d}\n" ++ name ++ "_count {d}\n" ++ name ++ "_sum {d}\n", .{ hist.count, hist.count, @as(f64, @floatFromInt(hist.sum_ns)) / 1e9 });
}
