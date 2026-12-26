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

    /// Establish each unordered pair once. On failure the caller still owns
    /// the partially connected fixture and can inspect it or call deinit.
    pub fn mesh(self: *const Cluster) !void {
        for (0..self.members.len) |i| {
            for (i + 1..self.members.len) |j| try self.connect(i, j);
        }
    }
};
