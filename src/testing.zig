//! Single-owner test fixtures using real schedulers and loopback TCP.
const std = @import("std");
const runtime = @import("runtime.zig");
const Node = runtime.Node;

pub const Cluster = struct {
    pub const max_nodes = 16;
    const Member = struct {
        node: *Node,
        address: [32]u8,
        len: usize,
    };
    alloc: std.mem.Allocator,
    io: std.Io,
    members: []Member,

    pub const Spec = struct {
        label: []const u8,
        options: runtime.NodeOptions = .{ .log_sink = .none },
    };

    /// Start isolated, disconnected nodes. Labels are scoped to this fixture;
    /// use node(i).name, not the label, when pinning a distribution identity.
    pub fn init(alloc: std.mem.Allocator, io: std.Io, labels: []const []const u8) !Cluster {
        if (runtime.inScheduler()) return error.WouldBlock;
        if (labels.len == 0 or labels.len > max_nodes) return error.InvalidClusterSize;
        var specs: [max_nodes]Spec = undefined;
        for (labels, 0..) |label, i| specs[i] = .{ .label = label };
        return initWith(alloc, io, specs[0..labels.len]);
    }

    /// Per-node options for tests of custom limits and policies. The fixture
    /// owns authentication and listener addresses; overrides are rejected.
    pub fn initWith(alloc: std.mem.Allocator, io: std.Io, specs: []const Spec) !Cluster {
        if (runtime.inScheduler()) return error.WouldBlock;
        if (specs.len == 0 or specs.len > max_nodes) return error.InvalidClusterSize;
        for (specs, 0..) |spec, i| {
            if (spec.label.len == 0 or spec.label.len > 64) return error.InvalidNodeName;
            if (spec.options.listen != null or spec.options.cookie.len != 0) return error.ManagedTransport;
            for (specs[0..i]) |other| if (std.mem.eql(u8, spec.label, other.label)) return error.DuplicateNode;
        }
        var cookie: [32]u8 = undefined;
        try io.randomSecure(&cookie);
        defer std.crypto.secureZero(u8, &cookie);
        var namespace: u64 = undefined;
        io.random(std.mem.asBytes(&namespace));
        const members = try alloc.alloc(Member, specs.len);
        errdefer alloc.free(members);
        var started: usize = 0;
        errdefer stop(members[0..started]);
        for (specs, members) |spec, *member| {
            var name_buf: [96]u8 = undefined;
            const name = try std.fmt.bufPrint(&name_buf, "test-{x}-{s}", .{ namespace, spec.label });
            if (runtime.lookupNode(runtime.nodeId(name)) != null) return error.NodeIdCollision;
            var options = spec.options;
            options.listen = "127.0.0.1:0";
            options.cookie = &cookie;
            options.test_faults = true;
            member.node = try Node.init(alloc, io, name, options);
            started += 1;
            const listener = member.node.dist.server orelse return error.NoListener;
            member.len = (try std.fmt.bufPrint(&member.address, "{f}", .{listener.socket.address})).len;
        }
        return .{ .alloc = alloc, .io = io, .members = members };
    }

    fn stop(members: []Member) void {
        var i = members.len;
        while (i != 0) {
            i -= 1;
            members[i].node.deinit();
        }
    }

    /// Finish all callers and release their request handles before teardown.
    pub fn deinit(self: *Cluster) void {
        stop(self.members);
        self.alloc.free(self.members);
        self.* = undefined;
    }

    pub fn node(self: *const Cluster, i: usize) !*Node {
        if (i >= self.members.len) return error.InvalidNodeIndex;
        return self.members[i].node;
    }

    pub fn address(self: *const Cluster, i: usize) ![]const u8 {
        if (i >= self.members.len) return error.InvalidNodeIndex;
        const member = &self.members[i];
        return member.address[0..member.len];
    }

    fn pair(self: *const Cluster, from: usize, to: usize) ![2]*Node {
        if (runtime.inScheduler()) return error.WouldBlock;
        const a = try self.node(from);
        const b = try self.node(to);
        if (a == b) return error.SelfConnection;
        return .{ a, b };
    }

    /// Check both endpoints, including when timeout_ms is zero (one probe).
    pub fn waitLink(self: *const Cluster, from: usize, to: usize, connected: bool, timeout_ms: u32) !void {
        const a, const b = try self.pair(from, to);
        const start = std.Io.Timestamp.now(self.io, .awake);
        while (true) {
            if (a.dist.connected(b.id) == connected and b.dist.connected(a.id) == connected) return;
            const elapsed = start.durationTo(std.Io.Timestamp.now(self.io, .awake));
            if (elapsed.nanoseconds >= @as(i96, timeout_ms) * std.time.ns_per_ms) return error.Timeout;
            try std.Io.sleep(self.io, .fromMilliseconds(1), .awake);
        }
    }

    pub fn connect(self: *const Cluster, from: usize, to: usize) !void {
        const a, const b = try self.pair(from, to);
        _ = try a.dist.connectNamed(b.name, try self.address(to));
        try self.waitLink(from, to, true, 2000);
    }

    pub fn disconnect(self: *const Cluster, from: usize, to: usize) !void {
        const a, const b = try self.pair(from, to);
        a.dist.disconnect(b.id);
        try self.waitLink(from, to, false, 2000);
    }

    /// Fence both directions until heal, even for explicit redials.
    pub fn partition(self: *const Cluster, from: usize, to: usize) !void {
        const a, const b = try self.pair(from, to);
        try a.dist.isolate(b.id, true);
        b.dist.isolate(a.id, true) catch |err| {
            try a.dist.isolate(b.id, false);
            return err;
        };
        try self.waitLink(from, to, false, 2000);
    }

    /// Remove the fence first. If dialing fails the link remains unfenced.
    pub fn heal(self: *const Cluster, from: usize, to: usize) !void {
        const a, const b = try self.pair(from, to);
        try a.dist.isolate(b.id, false);
        try b.dist.isolate(a.id, false);
        try self.connect(from, to);
    }

    /// Establish each unordered pair once. On failure the caller still owns
    /// the partially connected fixture and can inspect it or call deinit.
    pub fn mesh(self: *const Cluster) !void {
        for (0..self.members.len) |i| {
            for (i + 1..self.members.len) |j| try self.connect(i, j);
        }
    }
};

const Pid = @import("types.zig").Pid;

/// A single scheduler-turn observation. Timer counts and next_ms cover the
/// whole node, not just the optional mailbox. No system messages are sent.
pub const Snapshot = struct {
    now_ms: ?u64 = null,
    next_ms: ?u64 = null,
    timers: usize = 0,
    sends: usize = 0,
    pending_calls: usize = 0,
    delayed: usize = 0,
    fault_remaining: u32 = 0,
    mailbox: ?u32 = null,
    waiting_select: bool = false,
    payload_bytes: ?u64 = null,

    pub fn expectMailbox(self: Snapshot, expected: u32) !void {
        const actual = self.mailbox orelse return error.NoMailbox;
        if (actual != expected) return error.UnexpectedMailboxDepth;
    }
    pub fn expectTimers(self: Snapshot, count: usize, next_ms: ?u64) !void {
        if (self.timers != count) return error.UnexpectedTimerCount;
        if (self.next_ms != next_ms) return error.UnexpectedDeadline;
    }
};

pub fn snapshot(n: *Node, pid: ?Pid) !Snapshot {
    const Probe = struct {
        target: ?Pid,
        result: anyerror!Snapshot = error.NoProcess,
        fn run(node: *Node, raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            var view = Snapshot{ .timers = node.timers.items.len, .sends = node.send_timers.count() };
            view.pending_calls = node.pending.count();
            view.delayed = node.delayed_count;
            if (node.message_fault) |rule| view.fault_remaining = rule.remaining;
            if (self.target) |id| {
                const p = node.lookupProc(id) orelse return;
                view.mailbox = p.mb_count;
                view.waiting_select = p.state == .waiting_select;
                view.payload_bytes = p.mailbox_payload_bytes;
            }
            if (node.options.manual_clock) view.now_ms = node.manual_ms.load(.acquire);
            if (view.timers != 0) {
                const now = if (view.now_ms) |ms| @as(i96, ms) * std.time.ns_per_ms else std.Io.Timestamp.now(node.io, .awake).nanoseconds;
                const remaining = @max(node.timers.items[0].deadline_ns - now, 0);
                view.next_ms = @intCast(@divTrunc(remaining, std.time.ns_per_ms));
            }
            self.result = view;
        }
    };
    var probe = Probe{ .target = pid };
    n.runOnScheduler(Probe.run, &probe);
    return probe.result;
}

fn checkDriver(n: *Node) !void {
    if (runtime.inScheduler()) return error.WouldBlock;
    if (!n.options.test_faults) return error.FaultsDisabled;
    if (n.shutting_down.load(.acquire)) return error.ShuttingDown;
}

/// Replace the next-N rule for ordinary sends or casts. Null disarms future
/// interception without canceling messages already held by the scheduler.
pub fn inject(n: *Node, fault: ?runtime.MessageFault) !void {
    try checkDriver(n);
    if (fault) |rule| {
        if (rule.remaining == 0) return error.InvalidCount;
        if (rule.action == .delay_ms and rule.action.delay_ms == 0) return error.InvalidDelay;
    }
    const Set = struct {
        rule: ?runtime.MessageFault,
        result: anyerror!void = {},
        fn run(node: *Node, raw: *anyopaque) void {
            const req: *@This() = @ptrCast(@alignCast(raw));
            if (req.rule) |rule| {
                if (node.lookupProc(rule.target) == null) {
                    req.result = error.NoProcess;
                    return;
                }
            }
            if (node.message_fault) |old| {
                if (node.lookupProc(old.target)) |p| p.fault_armed = false;
            }
            if (req.rule) |rule| node.lookupProc(rule.target).?.fault_armed = true;
            node.message_fault = req.rule;
        }
    };
    var req = Set{ .rule = fault };
    n.runOnScheduler(Set.run, &req);
    return req.result;
}

/// Inject an abnormal kill, not a native panic. The actor must cooperate.
pub fn crash(n: *Node, pid: Pid, timeout_ms: u32) !void {
    try checkDriver(n);
    if (pid.node != n.id or !n.isAlive(pid)) return error.NoProcess;
    n.kill(pid);
    if (!runtime.waitDead(n, pid, timeout_ms)) return error.Timeout;
}

/// Crash the specified child and observe the supervisor's actual replacement.
/// Does not override restart policy or manufacture a replacement on timeout.
pub fn restart(n: *Node, sup: Pid, child: Pid, timeout_ms: u32) !Pid {
    try checkDriver(n);
    if (timeout_ms == 0) return error.Timeout;
    const supervisor = @import("supervisor.zig");
    const Probe = struct {
        parent: Pid,
        old: Pid,
        id: ?[]u8 = null,
        result: anyerror!?Pid = null,
        fn run(node: *Node, raw: *anyopaque) void {
            const req: *@This() = @ptrCast(@alignCast(raw));
            const p = node.lookupProc(req.parent) orelse {
                req.result = error.NoProcess;
                return;
            };
            if (req.id) |id| {
                req.result = supervisor.childById(p.behavior, id);
                return;
            }
            const meta = supervisor.childMeta(p.behavior, req.old) orelse {
                req.result = error.NotChild;
                return;
            };
            _ = supervisor.childById(p.behavior, meta.id) catch |err| {
                req.result = err;
                return;
            };
            req.id = node.alloc.dupe(u8, meta.id) catch |err| {
                req.result = err;
                return;
            };
            node.kill(req.old);
        }
    };
    const start = std.Io.Timestamp.now(n.io, .awake);
    var probe = Probe{ .parent = sup, .old = child };
    defer if (probe.id) |id| n.alloc.free(id);
    while (true) {
        n.runOnScheduler(Probe.run, &probe);
        if (try probe.result) |pid| {
            if (!pid.eql(child) and n.isAlive(pid)) return pid;
        }
        if (start.durationTo(std.Io.Timestamp.now(n.io, .awake)).nanoseconds >= @as(i96, timeout_ms) * std.time.ns_per_ms) return error.Timeout;
        try std.Io.sleep(n.io, .fromMilliseconds(1), .awake);
    }
}
