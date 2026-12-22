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
const events = @import("events.zig");
const dist = @import("dist.zig");
const hotload = @import("hotload.zig");
const log_mod = @import("log.zig");
const metrics_mod = @import("metrics.zig");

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

pub const NodeInfo = struct {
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
    var total: u32 = 0;
    var alive: u32 = 0;
    var it = n.procs.valueIterator();
    while (it.next()) |pp| {
        const proc = pp.*;
        total += 1;
        if (proc.alive.load(.acquire)) alive += 1;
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
        }
    }
    var states: [6]StateCount = .{
        .{ .name = "runnable", .count = runnable },
        .{ .name = "running", .count = running },
        .{ .name = "waiting_mailbox", .count = waiting_mailbox },
        .{ .name = "waiting_select", .count = waiting_select },
        .{ .name = "waiting_call", .count = waiting_call },
        .{ .name = "terminating", .count = terminating },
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
    c.out = .{
        .name = a.dupe(u8, n.name) catch n.name,
        .id = n.id,
        .uptime_ms = uptimeMs(n, n.created_ns),
        .log_level = n.log.getLevel().label(),
        .max_procs = n.options.max_procs,
        .stack_bytes = n.options.stack_bytes,
        .mailbox_max = n.options.mailbox_max,
        .mailbox_overflow = @tagName(n.options.mailbox_overflow),
        .reduction_budget = n.options.reduction_budget,
        .stack_slabs = n.stackStats().slabs,
        .stack_bytes_allocated = n.stackStats().allocated_bytes,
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

pub const Filter = struct {
    name: ?[]const u8 = null,
    behavior: ?[]const u8 = null,
    state: ?[]const u8 = null,
    min_mailbox: u32 = 0,
    start_id: u64 = 0,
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
};

pub const ProcessList = struct {
    processes: []const ProcessShort,
    matched: u32,
    truncated: bool,
};

pub const WatcherInfo = struct { pid: Pid, ref: types.Ref };

pub const ProcessInfo = struct {
    info: ProcessShort,
    links: []const Pid,
    watchers: []const WatcherInfo,
    monitored: []const WatcherInfo,
    events: []const []const u8,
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
        .mailbox_max = n.options.mailbox_max,
        .mailbox_queues = proc.mb_counts,
        .priority = proc.send_priority.name(),
        .trap_exit = proc.trap_exit,
        .parent = proc.parent,
        .messages_in = proc.messages_in,
        .messages_out = proc.messages_out,
        .uptime_ms = uptimeMs(n, proc.created_ns),
    };
}

fn lessProcShort(_: void, a: ProcessShort, b: ProcessShort) bool {
    return a.pid.id < b.pid.id;
}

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
    std.mem.sort(ProcessShort, all.items, {}, lessProcShort);
    const matched = all.items.len;
    const limit: usize = if (c.filter.limit == 0) 500 else c.filter.limit;
    const take = @min(matched, limit);
    const slice = a.alloc(ProcessShort, take) catch |err| {
        c.err = err;
        return;
    };
    @memcpy(slice, all.items[0..take]);
    c.out = .{
        .processes = slice,
        .matched = @intCast(matched),
        .truncated = matched > take,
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
    c.out = .{
        .info = short,
        .links = links,
        .watchers = watched,
        .monitored = monitoring,
        .events = subs,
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
};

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
            nodes.append(a, .{
                .pid = proc.pid,
                .name = a.dupe(u8, proc.name orelse "") catch "",
                .behavior = a.dupe(u8, proc.behavior.name) catch "",
                .kind = proc.behavior.kind.name(),
                .state = proc.stateName(),
                .mailbox = proc.mb_count,
                .parent = proc.parent,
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
            nodes.append(a, .{
                .pid = proc.pid,
                .name = a.dupe(u8, proc.name orelse "") catch "",
                .behavior = a.dupe(u8, proc.behavior.name) catch "",
                .kind = proc.behavior.kind.name(),
                .state = proc.stateName(),
                .mailbox = proc.mb_count,
                .parent = proc.parent,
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
    snapshot: metrics_mod.Snapshot,
    counters: []metrics_mod.Named,
    gauges: []metrics_mod.Named,
};

pub fn metricsInfo(node: *Node, alloc: Allocator) !MetricsInfo {
    return .{
        .snapshot = node.metrics.snapshot(),
        .counters = try node.metrics.listCounters(alloc),
        .gauges = try node.metrics.listGauges(alloc),
    };
}

pub fn logs(node: *Node, alloc: Allocator, min_level: log_mod.Level, limit: usize) ![]log_mod.Entry {
    return node.log.snapshot(alloc, min_level, limit);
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
