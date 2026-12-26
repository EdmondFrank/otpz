//! Distribution: TCP wire protocol between otpz nodes.
//!
//! Frame = [u32 LE body_len][u8 ftype][body].  Frame types:
//!   1 hello    : versioned nonce and identity (dist_auth.zig)
//!   2 deliver  : u8 kind, u32 from.node, u64 from.id, u64 ref,
//!                u8 target_type (0=name: u16 len+bytes | 1=pid: u32 node, u64 id),
//!                u8 err, u8 reason.kind, u16 reason_len, reason bytes,
//!                u32 payload_len, payload bytes (EDF)
//!   3 bye
//!
//! Frame 8 carries a role-specific proof over both hellos; a
//! mismatch closes the connection. Replies travel back as `deliver` frames of
//! kind `reply` and complete the caller's pending call by ref.
const std = @import("std");
const types = @import("types.zig");
const edf = @import("edf.zig");
const runtime = @import("runtime.zig");
const Allocator = std.mem.Allocator;

pub const Node = runtime.Node;
pub const Pid = types.Pid;
pub const Ref = types.Ref;
pub const Envelope = types.Envelope;
pub const Payload = types.Payload;
pub const MsgKind = types.MsgKind;
pub const ExitReason = types.ExitReason;

const net = std.Io.net;

pub const remote = @import("remote.zig");
pub const auth = @import("dist_auth.zig");
pub const tls_enabled = @import("otpz_options").tls;
/// Borrowed, NUL-terminated PEM data (not filenames) and an exact DNS SAN.
/// Keep these buffers alive and immutable until Node.deinit returns.
pub const Tls = struct {
    ca: [:0]const u8,
    certificate: [:0]const u8,
    private_key: [:0]const u8,
    peer_dns: [:0]const u8,
};
pub const Options = struct {
    max_frame: u32 = 16 * 1024 * 1024,
    max_group_memberships: usize = 65536,
    max_peers: usize = 256,
    max_queued_bytes: usize = 32 * 1024 * 1024,
    connect_ms: u32 = 5000,
    handshake_ms: u32 = 5000,
    tls: ?Tls = null,
    remote: remote.Policy = .{},
    heartbeat_ms: u32 = 5000,
    peer_timeout_ms: u32 = 15000,
    reconnect: bool = false,
    retry_min_ms: u32 = 100,
    retry_max_ms: u32 = 10000,
};
const Session = opaque {};
extern fn otpz_tls_open(fd: c_int, client: c_int, ca: [*:0]const u8, cert: [*:0]const u8, key: [*:0]const u8, dns: [*:0]const u8) ?*Session;
extern fn otpz_tls_free(session: *Session) void;
extern fn otpz_tls_transfer(session: *Session, writing: c_int, buf: [*]const u8, len: usize) c_int;
const ftype_deliver: u8 = 2;
const ftype_bye: u8 = 3;
const ping = 9;
const pong = 10;
const relation_frame = 11;
const operation_frame = 12;
const result_frame = 13;
const group_frame = 14;
const ControlRequest = struct { ref: Ref, op: remote.Operation };
const Reply = struct { ref: Ref, result: remote.Result };

pub const NodeEvent = struct {
    kind: enum { nodeup, nodedown },
    node_id: u32,
    incarnation: u64,
    connection: u64,
};

fn millis(node: *Node) i64 {
    return @intCast(@divTrunc(std.Io.Timestamp.now(node.io, .awake).nanoseconds, std.time.ns_per_ms));
}

// Pin the full peer identity across retries without retaining borrowed names.
fn identity(name: []const u8) [32]u8 {
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(name, &digest, .{});
    return digest;
}

const Retry = struct {
    identity_hash: [32]u8,
    address: net.IpAddress,
    due: i64,
    delay: u32,
    dialing: bool = false,
};
const ftype_event_sub: u8 = 4;
const ftype_event_unsub: u8 = 5;
const ftype_event_send: u8 = 6;
const ftype_event_sub_ack: u8 = 7;

const thread_stack_bytes = runtime.thread_stack_bytes;

const Peer = struct {
    mgr: *Manager,
    node_id: u32,
    name: []const u8 = "", // owned
    limit: u32,
    incarnation: u64 = 0,
    connection: u64 = 0,
    last_rx: std.atomic.Value(i64) = .init(0),
    last_ping: i64 = 0,
    address: ?net.IpAddress = null,
    retrying: bool = false,
    groups: bool = false,
    memberships: usize = 0,
    expected_identity: ?[32]u8 = null,

    tls: ?*Session = null,
    queued: std.atomic.Value(usize) = .init(0),
    refs: std.atomic.Value(usize) = .init(1),
    stream: net.Stream,
    reader: net.Stream.Reader = undefined,
    rbuf: []u8 = &.{},
    wmu: std.Io.Mutex = .init,
    alive: std.atomic.Value(bool) = .init(true),

    fn event(self: *Peer, up: bool) NodeEvent {
        return .{ .kind = if (up) .nodeup else .nodedown, .node_id = self.node_id, .incarnation = self.incarnation, .connection = self.connection };
    }

    fn release(self: *Peer) void {
        if (self.refs.fetchSub(1, .acq_rel) != 1) return;
        const mgr = self.mgr;
        const node = mgr.node;
        if (tls_enabled) if (self.tls) |session| otpz_tls_free(session);
        self.stream.close(node.io);
        node.alloc.free(self.rbuf);
        node.alloc.free(self.name);
        node.alloc.destroy(self);
        mgr.unreserve();
    }

    fn read(self: *Peer, buf: []u8) !void {
        if (tls_enabled) if (self.tls) |session| {
            if (otpz_tls_transfer(session, 0, buf.ptr, buf.len) != 1) return error.ReadFailed;
            return;
        };
        try self.reader.interface.readSliceAll(buf);
    }
};

const Target = union(enum) { name: []const u8, pid: Pid };

pub const Manager = struct {
    node: *Node,
    enabled: bool = false,
    server: ?net.Server = null,
    accept_thread: ?std.Thread = null,
    accept_running: std.atomic.Value(bool) = .init(false),
    mu: std.Io.Mutex = .init, // guards peer publication, admission and shutdown
    peers: std.AutoHashMapUnmanaged(u32, *Peer) = .empty,
    isolated: std.AutoHashMapUnmanaged(u32, void) = .empty,
    // Subscriptions live on the scheduler. The maintenance thread owns no
    // peer pointers across unlocks without taking a reference first.
    subscribers: std.AutoHashMapUnmanaged(u64, void) = .empty,
    retries: std.AutoHashMapUnmanaged(u32, Retry) = .empty,
    maintenance: ?std.Thread = null,
    halt: std.Io.Event = .unset,
    workers: usize = 0,
    active: usize = 0,
    stopping: bool = false,
    idle: std.Io.Condition = .init,

    fn reserve(self: *Manager) !void {
        self.mu.lockUncancelable(self.node.io);
        defer self.mu.unlock(self.node.io);
        if (self.stopping or self.node.shutting_down.load(.acquire)) return error.ShuttingDown;
        if (self.node.cookie.len == 0) return error.EmptyCookie;
        if (self.active >= self.node.options.distribution.max_peers) return error.PeerLimit;
        self.active += 1;
    }

    fn unreserve(self: *Manager) void {
        const io = self.node.io;
        self.mu.lockUncancelable(io);
        defer self.mu.unlock(io);
        self.active -= 1;
        if (self.active == 0) self.idle.signal(io);
    }

    pub fn init(self: *Manager, node: *Node, listen: ?[]const u8) !void {
        self.* = .{ .node = node };
        const opts = node.options.distribution;
        if (opts.heartbeat_ms == 0 or opts.peer_timeout_ms <= opts.heartbeat_ms or opts.retry_min_ms == 0 or opts.retry_max_ms < opts.retry_min_ms) return error.InvalidDistributionLimits;
        if (opts.tls != null and !tls_enabled) return error.TlsUnavailable;
        if (opts.max_frame == 0 or opts.handshake_ms == 0 or opts.connect_ms == 0) return error.InvalidDistributionLimits;
        if (opts.tls) |cfg| {
            if (cfg.peer_dns.len == 0 or cfg.peer_dns[0] == '.' or std.mem.indexOfAny(u8, cfg.peer_dns, "\x00*") != null) return error.InvalidPeerDns;
        }
        const text = listen orelse return;
        if (node.cookie.len == 0) return error.EmptyCookie;
        const addr = try net.IpAddress.parseLiteral(text);
        self.server = try addr.listen(node.io, .{ .reuse_address = true });
        errdefer self.server.?.deinit(node.io);
        self.enabled = true;
        self.accept_running.store(true, .release);
        self.accept_thread = try std.Thread.spawn(.{ .allocator = node.alloc, .stack_size = thread_stack_bytes }, acceptLoop, .{self});
    }

    // Wake blocked writers and indefinite remote calls before waiting for
    // local fibers to terminate. Reader withdrawal still needs the scheduler.
    pub fn beginShutdown(self: *Manager) void {
        const io = self.node.io;
        self.mu.lockUncancelable(io);
        self.stopping = true;
        self.halt.set(io);
        var live = self.peers.valueIterator();
        while (live.next()) |p| self.closeLocked(p.*);
        self.mu.unlock(io);
    }

    pub fn deinit(self: *Manager) void {
        const node = self.node;
        const io = node.io;
        self.beginShutdown();
        if (self.maintenance) |t| t.join();
        self.accept_running.store(false, .release);
        // On Linux, closing a listening socket does not unblock a thread stuck
        // in accept(), so wake the accept loop with a throwaway connection.
        var wake: ?net.Stream = null;
        if (self.server) |*srv| {
            const addr = wakeAddress(srv.socket.address);
            wake = addr.connect(io, .{ .mode = .stream }) catch null;
        }
        if (self.accept_thread) |t| {
            t.join();
            self.accept_thread = null;
        }
        if (wake) |s| s.close(io);
        if (self.server) |*srv| {
            srv.deinit(io);
            self.server = null;
        }
        self.mu.lockUncancelable(io);
        defer self.mu.unlock(io);

        while (self.active != 0 or self.workers != 0) self.idle.waitUncancelable(io, &self.mu);
        self.peers.deinit(node.alloc);
        self.subscribers.deinit(node.alloc);
        self.retries.deinit(node.alloc);
        self.isolated.deinit(node.alloc);
    }

    fn findPeer(self: *Manager, node_id: u32) ?*Peer {
        self.mu.lockUncancelable(self.node.io);
        defer self.mu.unlock(self.node.io);
        const p = self.peers.get(node_id) orelse return null;
        if (!p.alive.load(.acquire)) return null;
        _ = p.refs.fetchAdd(1, .monotonic);
        return p;
    }

    /// Whether a live connection to `remote_node` is currently registered.
    pub fn connected(self: *Manager, remote_node: u32) bool {
        const p = self.findPeer(remote_node) orelse return false;
        p.release();
        return true;
    }

    pub fn session(self: *Manager, id: u32) ?NodeEvent {
        const p = self.findPeer(id) orelse return null;
        defer p.release();
        return p.event(true);
    }

    pub fn subscribe(self: *Manager, watcher: Pid) !void {
        const Request = struct {
            pid: Pid,
            result: anyerror!void = {},
            fn run(node: *Node, raw: *anyopaque) void {
                const req: *@This() = @ptrCast(@alignCast(raw));
                if (!node.isAlive(req.pid)) {
                    req.result = error.NoProcess;
                    return;
                }
                req.result = node.dist.subscribers.put(node.alloc, req.pid.id, {});
            }
        };
        var request = Request{ .pid = watcher };
        self.node.runOnScheduler(Request.run, &request);
        try request.result;
    }

    pub fn unsubscribe(self: *Manager, watcher: Pid) void {
        if (watcher.node != self.node.id) return;
        const Request = struct {
            fn run(node: *Node, raw: *anyopaque) void {
                const pid: *Pid = @ptrCast(@alignCast(raw));
                _ = node.dist.subscribers.remove(pid.id);
            }
        };
        var pid = watcher;
        self.node.runOnScheduler(Request.run, &pid);
    }

    pub fn notify(self: *Manager, change: NodeEvent) void {
        const node = self.node;
        var it = self.subscribers.keyIterator();
        while (it.next()) |id| {
            const to = Pid{ .node = node.id, .id = id.* };
            const bytes = edf.encode(node.alloc, change) catch continue;
            _ = node.enqueueLocal(to, .{ .kind = .send, .from = .{ .node = change.node_id }, .to = to, .payload = .{ .bytes = bytes } });
        }
        if (change.kind == .nodeup) {
            var subs = node.events.subscribed.keyIterator();
            while (subs.next()) |key| {
                if (key.node == change.node_id) _ = self.sendEventSub(key.node, key.name);
            }
        } else {
            var owned = node.events.owned.keyIterator();
            while (owned.next()) |name| node.events.remoteUnsub(node, change.node_id, name.*);
        }
    }

    pub const ConnectionInfo = struct { node_id: u32, name: []const u8 };

    /// Snapshot of live peer connections (names copied into `alloc`).
    pub fn snapshot(self: *Manager, alloc: Allocator) ![]ConnectionInfo {
        self.mu.lockUncancelable(self.node.io);
        defer self.mu.unlock(self.node.io);
        var out: std.ArrayList(ConnectionInfo) = .empty;
        errdefer {
            for (out.items) |entry| alloc.free(entry.name);
            out.deinit(alloc);
        }
        try out.ensureTotalCapacity(alloc, self.peers.count());
        var it = self.peers.valueIterator();
        while (it.next()) |pp| {
            const peer = pp.*;
            if (!peer.alive.load(.acquire)) continue;
            try out.append(alloc, .{ .node_id = peer.node_id, .name = try alloc.dupe(u8, peer.name) });
        }
        return out.toOwnedSlice(alloc);
    }

    // Publication and withdrawal are serialized with calls on the scheduler.
    // Never post to the scheduler while holding the peer table lock.
    fn registerPeer(self: *Manager, peer: *Peer) !void {
        const Request = struct {
            peer: *Peer,
            result: anyerror!void = {},
            fn run(n: *Node, raw: *anyopaque) void {
                const req: *@This() = @ptrCast(@alignCast(raw));
                req.result = n.dist.publish(req.peer);
            }
        };
        var request = Request{ .peer = peer };
        self.node.runOnScheduler(Request.run, &request);
        try request.result;
    }

    fn publish(self: *Manager, peer: *Peer) !void {
        const node = self.node;
        const previous = blk: {
            self.mu.lockUncancelable(node.io);
            defer self.mu.unlock(node.io);
            if (self.stopping or node.shutting_down.load(.acquire)) return error.ShuttingDown;
            if (self.maintenance == null) self.maintenance = try std.Thread.spawn(.{ .allocator = node.alloc, .stack_size = thread_stack_bytes }, maintain, .{self});
            if (self.isolated.contains(peer.node_id)) return error.Partitioned;
            const old = self.peers.get(peer.node_id);
            if (peer.retrying and (old != null or !self.retries.contains(peer.node_id))) return error.RetryCancelled;
            if (old) |p| if (!std.mem.eql(u8, p.name, peer.name)) return error.NodeIdCollision;
            try self.peers.ensureUnusedCapacity(node.alloc, 1);
            const opts = node.options.distribution;
            if (opts.reconnect) if (peer.address) |address| {
                if (!self.retries.contains(peer.node_id) and self.retries.count() >= opts.max_peers) return error.PeerLimit;
                try self.retries.put(node.alloc, peer.node_id, .{ .identity_hash = identity(peer.name), .address = address, .due = 0, .delay = opts.retry_min_ms });
            };
            peer.connection = node.newRef();
            peer.last_ping = millis(node);
            peer.last_rx.store(peer.last_ping, .release);
            if (old) |p| self.closeLocked(p);
            self.peers.putAssumeCapacity(peer.node_id, peer);
            break :blk old;
        };
        if (previous) |p| node.peerChange(p.event(false));
        node.peerChange(peer.event(true));
    }

    fn withdraw(node: *Node, raw: *anyopaque) void {
        const peer: *Peer = @ptrCast(@alignCast(raw));
        const self = &node.dist;
        {
            self.mu.lockUncancelable(node.io);
            defer self.mu.unlock(node.io);
            self.closeLocked(peer);
            if (self.peers.get(peer.node_id) != peer) return;
            _ = self.peers.remove(peer.node_id);
            if (self.retries.getPtr(peer.node_id)) |retry| schedule(node, retry);
        }
        node.peerChange(peer.event(false));
    }

    /// Test-only admission fence. Publication is serialized with this update,
    /// so an in-flight handshake cannot restore a partitioned link.
    pub fn isolate(self: *Manager, id: u32, blocked: bool) !void {
        if (!self.node.options.test_faults) return error.FaultsDisabled;
        self.mu.lockUncancelable(self.node.io);
        defer self.mu.unlock(self.node.io);
        if (!blocked) {
            _ = self.isolated.remove(id);
            return;
        }
        if (self.isolated.contains(id)) return;
        if (self.isolated.count() >= self.node.options.distribution.max_peers) return error.PeerLimit;
        try self.isolated.put(self.node.alloc, id, {});
        _ = self.retries.remove(id);
        if (self.peers.get(id)) |peer| self.closeLocked(peer);
    }

    /// Stop automatic retries and close the current session, if present.
    pub fn disconnect(self: *Manager, id: u32) void {
        self.mu.lockUncancelable(self.node.io);
        defer self.mu.unlock(self.node.io);
        _ = self.retries.remove(id);
        if (self.peers.get(id)) |peer| self.closeLocked(peer);
    }

    fn closeLocked(self: *Manager, peer: *Peer) void {
        if (peer.alive.swap(false, .acq_rel)) peer.stream.shutdown(self.node.io, .both) catch {};
    }

    fn peerClosed(self: *Manager, peer: *Peer) void {
        self.mu.lockUncancelable(self.node.io);
        defer self.mu.unlock(self.node.io);
        self.closeLocked(peer);
    }

    /// Authenticate before publishing. A reservation includes the TCP dial,
    /// handshake and all outstanding writers, not just live readers.
    pub fn connect(self: *Manager, addr_text: []const u8) !u32 {
        return self.dialNamed(try net.IpAddress.parseLiteral(addr_text), null, null);
    }

    /// Discovery checks the full name before sending a proof or publishing.
    pub fn connectNamed(self: *Manager, name: []const u8, address: []const u8) !u32 {
        const id = runtime.nodeId(name);
        if (name.len == 0 or name.len > 1024) return error.InvalidNodeName;
        if (id == self.node.id) return error.SelfConnection;
        if (self.node.options.test_faults) {
            self.mu.lockUncancelable(self.node.io);
            defer self.mu.unlock(self.node.io);
            if (self.isolated.contains(id)) return error.Partitioned;
        }
        if (self.findPeer(id)) |existing| {
            defer existing.release();
            if (!std.mem.eql(u8, existing.name, name)) return error.NodeIdCollision;
            return id;
        }
        return self.dialNamed(try net.IpAddress.parseLiteral(address), null, identity(name));
    }

    fn dialNamed(self: *Manager, addr: net.IpAddress, expected: ?u32, expected_identity: ?[32]u8) !u32 {
        const node = self.node;
        const peer = blk: {
            try self.reserve();
            errdefer self.unreserve();
            const stream = try dial(node.io, addr, node.options.distribution.connect_ms);
            errdefer stream.close(node.io);
            break :blk try makePeer(self, stream);
        };
        errdefer peer.release();
        peer.expected_identity = expected_identity;
        try handshake(peer, true);
        const id = peer.node_id;
        if (expected) |wanted| {
            if (id != wanted) return error.WrongNode;
            peer.retrying = true;
        }
        peer.address = addr;
        try self.registerPeer(peer);
        errdefer node.runOnScheduler(withdraw, peer);
        const t = try std.Thread.spawn(.{ .allocator = node.alloc, .stack_size = thread_stack_bytes }, peerReaderLoop, .{peer});
        t.detach();
        return id;
    }

    /// Scheduler-only: publication and withdrawal cannot race iteration.
    /// A lost delta invalidates the view, so retire the session on failure.
    pub fn announceGroup(self: *Manager, only: ?u32, name: []const u8, pid: u64, count: u32) void {
        var buf: [140]u8 = undefined;
        std.mem.writeInt(u64, buf[0..8], pid, .little);
        std.mem.writeInt(u32, buf[8..12], count, .little);
        @memcpy(buf[12..][0..name.len], name);
        var it = self.peers.valueIterator();
        while (it.next()) |entry| {
            const peer = entry.*;
            if (!peer.groups or (only != null and only.? != peer.node_id)) continue;
            writeFrame(peer, group_frame, buf[0 .. 12 + name.len]) catch self.peerClosed(peer);
        }
    }

    pub fn abortPeer(self: *Manager, id: u32) void {
        const peer = self.findPeer(id) orelse return;
        defer peer.release();
        self.peerClosed(peer);
    }

    pub fn signal(self: *Manager, sig: remote.Signal) bool {
        const peer = self.findPeer(sig.to.node) orelse return false;
        defer peer.release();
        const bytes = edf.encode(self.node.alloc, sig) catch return false;
        defer self.node.alloc.free(bytes);
        writeFrame(peer, relation_frame, bytes) catch return false;
        return true;
    }

    fn operation(self: *Manager, id: u32, op: remote.Operation, timeout_ms: u32) !remote.SpawnResult {
        const n = self.node;
        const bytes = try edf.encode(n.alloc, op);
        var answer = try n.controlCall(id, bytes, timeout_ms);
        defer answer.deinit(n.alloc);
        const reply = try edf.decode(Reply, n.alloc, answer.bytes);
        return switch (reply.result.status) {
            .ok => .{ .pid = reply.result.pid, .ref = reply.ref },
            .denied => error.Unauthorized,
            .missing => error.NoProcess,
            .failed => error.SpawnFailed,
        };
    }

    fn spawnWith(self: *Manager, id: u32, owner: Pid, name: []const u8, args: anytype, mode: remote.SpawnMode, timeout_ms: u32) !remote.SpawnResult {
        const encoded = try edf.encode(self.node.alloc, args);
        defer self.node.alloc.free(encoded);
        return self.operation(id, .{ .spawn = .{ .name = name, .owner = owner, .args = encoded, .mode = mode } }, timeout_ms);
    }

    pub fn spawn(self: *Manager, id: u32, name: []const u8, args: anytype, timeout_ms: u32) !Pid {
        return (try self.spawnWith(id, runtime.currentPid(self.node), name, args, .plain, timeout_ms)).pid;
    }
    pub fn spawnLink(self: *Manager, id: u32, owner: Pid, name: []const u8, args: anytype, timeout_ms: u32) !Pid {
        return (try self.spawnWith(id, owner, name, args, .link, timeout_ms)).pid;
    }
    pub fn spawnMonitor(self: *Manager, id: u32, owner: Pid, name: []const u8, args: anytype, timeout_ms: u32) !remote.SpawnResult {
        return self.spawnWith(id, owner, name, args, .monitor, timeout_ms);
    }
    pub fn stop(self: *Manager, target: Pid, brutal: bool, timeout_ms: u32) !void {
        _ = try self.operation(target.node, .{ .stop = .{ .pid = target, .brutal = brutal } }, timeout_ms);
    }

    fn control(self: *Manager, peer: *Peer, kind: u8, body: []const u8) !void {
        const node = self.node;
        var arena = std.heap.ArenaAllocator.init(node.alloc);
        defer arena.deinit();
        const alloc = arena.allocator();
        switch (kind) {
            relation_frame => remote.receive(node, peer.node_id, try edf.decodeBorrowed(remote.Signal, alloc, body)),
            operation_frame => {
                const req = try edf.decodeBorrowed(ControlRequest, alloc, body);
                if (req.ref == 0) return error.BadFrame;
                const result = remote.execute(node, peer.node_id, peer.name, req.ref, req.op);
                const bytes = try edf.encode(alloc, Reply{ .ref = req.ref, .result = result });
                try writeFrame(peer, result_frame, bytes);
            },
            result_frame => {
                const reply = try edf.decode(Reply, alloc, body);
                node.controlReply(peer.node_id, peer.connection, reply.ref, reply.result);
            },
            else => unreachable,
        }
    }

    /// Pin the pending call to the very session used for its write.
    pub fn sendCall(self: *Manager, slot: *runtime.PendingCall, from: Pid, ref: Ref, kind: MsgKind, bytes: []u8, target: Target) bool {
        defer self.node.alloc.free(bytes);
        const peer = self.findPeer(slot.target.node) orelse return false;
        defer peer.release();
        slot.connection = peer.connection;
        if (kind == .system) {
            if (slot.target.id != 0) return false;
            const op = edf.decodeBorrowed(remote.Operation, self.node.alloc, bytes) catch return false;
            defer edf.deinitBorrowed(remote.Operation, self.node.alloc, op);
            slot.control = switch (op) {
                .spawn => |req| blk: {
                    if (req.mode != .plain and !self.node.isAlive(req.owner)) return false;
                    break :blk .{ .owner = req.owner, .mode = req.mode };
                },
                .stop => .{ .owner = from, .mode = .plain },
            };
            const request = edf.encode(self.node.alloc, ControlRequest{ .ref = ref, .op = op }) catch return false;
            defer self.node.alloc.free(request);
            writeFrame(peer, operation_frame, request) catch return false;
            return true;
        }
        if (bytes.len > peer.limit) return false;
        const body = buildDeliver(self.node.alloc, kind, from, ref, target, 0, .{}, bytes) catch return false;
        defer self.node.alloc.free(body);
        writeFrame(peer, ftype_deliver, body) catch return false;
        return true;
    }

    /// Send an envelope to a remote pid. Always consumes `env`.
    pub fn sendEnvelope(self: *Manager, to: Pid, env: Envelope) bool {
        var e = env;
        defer e.deinit(self.node.alloc);
        const peer = self.findPeer(to.node) orelse return false;
        defer peer.release();
        const payload: []const u8 = switch (e.payload) {
            .none => "",
            .bytes => |b| b,
        };
        if (payload.len > peer.limit) return false;
        const body = buildDeliver(self.node.alloc, e.kind, e.from, e.ref, .{ .pid = to }, e.err, e.reason, payload) catch return false;
        defer self.node.alloc.free(body);
        writeFrame(peer, ftype_deliver, body) catch return false;
        return true;
    }

    /// Send a reply for a pending call on a remote node. Takes ownership of
    /// the EDF-encoded `payload` bytes.
    pub fn sendReply(self: *Manager, to: Pid, ref: Ref, payload: []u8) bool {
        defer self.node.alloc.free(payload);
        const peer = self.findPeer(to.node) orelse return false;
        defer peer.release();
        if (payload.len > peer.limit) return false;
        const body = buildDeliver(self.node.alloc, .reply, runtime.currentPid(self.node), ref, .{ .pid = to }, 0, .{}, payload) catch return false;
        defer self.node.alloc.free(body);
        writeFrame(peer, ftype_deliver, body) catch return false;
        return true;
    }

    /// Send a message addressed to a registered name on a remote node.
    pub fn sendNameEnvelope(self: *Manager, remote_node: u32, name: []const u8, kind: MsgKind, from: Pid, ref: Ref, payload: Payload) bool {
        var pl = payload;
        defer pl.deinit(self.node.alloc);
        const peer = self.findPeer(remote_node) orelse return false;
        defer peer.release();
        const bytes: []const u8 = switch (pl) {
            .none => "",
            .bytes => |b| b,
        };
        if (bytes.len > peer.limit) return false;
        const body = buildDeliver(self.node.alloc, kind, from, ref, .{ .name = name }, 0, .{}, bytes) catch return false;
        defer self.node.alloc.free(body);
        writeFrame(peer, ftype_deliver, body) catch return false;
        return true;
    }

    /// send/cast to a registered name on a remote node.
    pub fn sendByName(self: *Manager, remote_node: u32, name: []const u8, kind: MsgKind, value: anytype) bool {
        const node = self.node;
        const bytes = edf.encode(node.alloc, value) catch return false;
        return self.sendNameEnvelope(remote_node, name, kind, runtime.currentPid(node), 0, .{ .bytes = bytes });
    }

    /// Synchronous call to a registered name on a remote node.
    pub fn callByName(self: *Manager, remote_node: u32, name: []const u8, req: anytype, comptime ReplyT: type, timeout_ms: u32, alloc: Allocator) !ReplyT {
        const node = self.node;
        const bytes = try edf.encode(node.alloc, req);
        var reply_payload = try node.callPayloadTo(runtime.currentPid(node), .{ .name = .{ .node = remote_node, .name = name } }, .{ .bytes = bytes }, timeout_ms);
        defer reply_payload.deinit(node.alloc);
        switch (reply_payload) {
            .none => return error.NoProcess,
            .bytes => |b| return try edf.decode(ReplyT, alloc, b),
        }
    }

    // ---- events -----------------------------------------------------------

    /// Consumer node -> owner node: first local subscriber for a remote event.
    pub fn sendEventSub(self: *Manager, owner_node: u32, name: []const u8) bool {
        const peer = self.findPeer(owner_node) orelse return false;
        defer peer.release();
        if (name.len > std.math.maxInt(u16)) return false;
        const alloc = self.node.alloc;
        var b: std.ArrayList(u8) = .empty;
        defer b.deinit(alloc);
        putU16(alloc, &b, @intCast(name.len)) catch return false;
        b.appendSlice(alloc, name) catch return false;
        writeFrame(peer, ftype_event_sub, b.items) catch return false;
        return true;
    }

    pub fn sendEventUnsub(self: *Manager, owner_node: u32, name: []const u8) bool {
        const peer = self.findPeer(owner_node) orelse return false;
        defer peer.release();
        if (name.len > std.math.maxInt(u16)) return false;
        const alloc = self.node.alloc;
        var b: std.ArrayList(u8) = .empty;
        defer b.deinit(alloc);
        putU16(alloc, &b, @intCast(name.len)) catch return false;
        b.appendSlice(alloc, name) catch return false;
        writeFrame(peer, ftype_event_unsub, b.items) catch return false;
        return true;
    }

    /// Owner node -> consumer node: one frame per subscribed consumer node.
    pub fn sendEventDelivery(self: *Manager, consumer_node: u32, name: []const u8, from: Pid, payload: []const u8) bool {
        if (name.len > std.math.maxInt(u16)) return false;
        const peer = self.findPeer(consumer_node) orelse return false;
        defer peer.release();
        const alloc = self.node.alloc;
        var b: std.ArrayList(u8) = .empty;
        defer b.deinit(alloc);
        if (payload.len > peer.limit) return false;
        putU32(alloc, &b, from.node) catch return false;
        putU64(alloc, &b, from.id) catch return false;
        putU16(alloc, &b, @intCast(name.len)) catch return false;
        b.appendSlice(alloc, name) catch return false;
        putU32(alloc, &b, @intCast(payload.len)) catch return false;
        b.appendSlice(alloc, payload) catch return false;
        writeFrame(peer, ftype_event_send, b.items) catch return false;
        return true;
    }

    fn handleEventSub(self: *Manager, peer: *Peer, body: []const u8) void {
        var r = Rd{ .b = body };
        const n = r.get16() catch return;
        const name = r.take(n) catch return;
        self.node.eventRemoteSub(peer.node_id, name);
        // Acknowledge so the consumer knows the owner registered this node.
        const alloc = self.node.alloc;
        var b: std.ArrayList(u8) = .empty;
        defer b.deinit(alloc);
        putU16(alloc, &b, @intCast(name.len)) catch return;
        b.appendSlice(alloc, name) catch return;
        writeFrame(peer, ftype_event_sub_ack, b.items) catch {};
    }

    fn handleEventSubAck(self: *Manager, peer: *Peer, body: []const u8) void {
        _ = peer;
        var r = Rd{ .b = body };
        const n = r.get16() catch return;
        const name = r.take(n) catch return;
        self.node.eventRemoteSubAck(name);
    }

    fn handleEventUnsub(self: *Manager, peer: *Peer, body: []const u8) void {
        var r = Rd{ .b = body };
        const n = r.get16() catch return;
        const name = r.take(n) catch return;
        self.node.eventRemoteUnsub(peer.node_id, name);
    }

    fn handleEventSend(self: *Manager, peer: *Peer, body: []const u8) void {
        var r = Rd{ .b = body };
        const from = Pid{ .node = r.get32() catch return, .id = r.get64() catch return };
        const n = r.get16() catch return;
        const name = r.take(n) catch return;
        const plen = r.get32() catch return;
        const payload = r.take(plen) catch return;
        self.node.eventRemoteSend(peer.node_id, from, name, payload);
    }

    /// Report callback failure without exposing the remote exception text.
    pub fn handlerFailed(self: *Manager, to: Pid, ref: Ref) void {
        const peer = self.findPeer(to.node) orelse return;
        defer peer.release();
        self.sendFailure(peer, to, ref, 2);
    }

    fn sendFailure(self: *Manager, peer: *Peer, to: Pid, ref: Ref, code: u8) void {
        const body = buildDeliver(self.node.alloc, .reply, runtime.currentPid(self.node), ref, .{ .pid = to }, code, .{}, "") catch return;
        defer self.node.alloc.free(body);
        writeFrame(peer, ftype_deliver, body) catch {};
    }

    fn handleDeliver(self: *Manager, peer: *Peer, body: []const u8) void {
        const node = self.node;
        var r = Rd{ .b = body };
        const kind_b = r.get8() catch return;
        if (kind_b > @backingInt(MsgKind.reply)) return;
        const kind: MsgKind = @fromBackingInt(@intCast(kind_b));
        const from = Pid{ .node = r.get32() catch return, .id = r.get64() catch return };
        if (from.node != peer.node_id) return;
        const ref = r.get64() catch return;
        const ttype = r.get8() catch return;
        if (ttype > 1) return;
        var tname: ?[]const u8 = null;
        var tpid: Pid = Pid.zero;
        if (ttype == 0) {
            const n = r.get16() catch return;
            tname = r.take(n) catch return;
        } else {
            tpid = .{ .node = r.get32() catch return, .id = r.get64() catch return };
        }
        if (kind == .reply and (ttype != 1 or tpid.node != node.id)) return;
        const err = r.get8() catch return;
        const rkind_b = r.get8() catch return;
        if (rkind_b > @backingInt(ExitReason.Kind.killed)) return;
        const rlen = r.get16() catch return;
        const rmsg = r.take(rlen) catch return;
        const plen = r.get32() catch return;
        const pslice = r.take(plen) catch return;
        if (r.p != body.len) return;

        var reason = ExitReason{ .kind = @fromBackingInt(@intCast(rkind_b)) };
        if (rmsg.len > 0) {
            const dup = node.alloc.dupe(u8, rmsg) catch return;
            reason.msg = dup;
            reason.owned = true;
        }
        const payload_dup = node.alloc.dupe(u8, pslice) catch {
            reason.deinit(node.alloc);
            return;
        };
        var env = Envelope{ .kind = kind, .from = from, .ref = ref, .err = err, .payload = .{ .bytes = payload_dup }, .reason = reason };

        if (kind == .reply) {
            node.deliverOnConnection(env, peer.connection);
            return;
        }
        var to: Pid = tpid;
        if (tname) |name| {
            to = node.whereis(name) orelse {
                if (kind == .call) self.sendFailure(peer, from, ref, 1);
                env.deinit(node.alloc);
                return;
            };
        } else {
            if (to.node != node.id or !node.isAlive(to)) {
                if (kind == .call) self.sendFailure(peer, from, ref, 1);
                env.deinit(node.alloc);
                return;
            }
        }
        env.to = to;
        if (!node.enqueueLocal(to, env)) {
            if (kind == .call) self.sendFailure(peer, from, ref, 1);
        }
    }
};

/// Replace a wildcard bind address (0.0.0.0 / ::) with loopback so the
/// manager can connect to its own listener to wake the accept loop.
fn wakeAddress(addr: net.IpAddress) net.IpAddress {
    return switch (addr) {
        .ip4 => |a| if (std.mem.allEqual(u8, &a.bytes, 0))
            .{ .ip4 = net.Ip4Address.loopback(a.port) }
        else
            addr,
        .ip6 => |a| if (std.mem.allEqual(u8, &a.bytes, 0))
            .{ .ip6 = net.Ip6Address.loopback(a.port) }
        else
            addr,
    };
}

fn schedule(node: *Node, retry: *Retry) void {
    var noise: [4]u8 = undefined;
    node.io.random(&noise);
    const half = retry.delay / 2;
    retry.due = millis(node) + retry.delay - half + std.mem.readInt(u32, &noise, .little) % (half + 1);
    retry.delay = @min(retry.delay *| 2, node.options.distribution.retry_max_ms);
}

fn retryDial(mgr: *Manager, id: u32, addr: net.IpAddress, identity_hash: [32]u8) void {
    defer {
        const io = mgr.node.io;
        mgr.mu.lockUncancelable(io);
        mgr.workers -= 1;
        mgr.idle.signal(io);
        mgr.mu.unlock(io);
    }
    _ = mgr.dialNamed(addr, id, identity_hash) catch {
        const node = mgr.node;
        mgr.mu.lockUncancelable(node.io);
        defer mgr.mu.unlock(node.io);
        if (mgr.retries.getPtr(id)) |r| {
            r.dialing = false;
            schedule(node, r);
        }
        return;
    };
}

fn maintain(mgr: *Manager) void {
    const node = mgr.node;
    const opts = node.options.distribution;
    const tick = @max(1, @min(opts.heartbeat_ms / 2, opts.retry_min_ms, (opts.peer_timeout_ms - opts.heartbeat_ms) / 2, 250));
    var due: std.ArrayList(*Peer) = .empty;
    defer due.deinit(node.alloc);
    while (true) {
        mgr.halt.waitTimeout(node.io, timeout(tick)) catch |err| switch (err) {
            error.Timeout => {},
            else => return,
        };
        mgr.mu.lockUncancelable(node.io);
        if (mgr.stopping) {
            mgr.mu.unlock(node.io);
            return;
        }
        const now = millis(node);
        var peers = mgr.peers.valueIterator();
        while (peers.next()) |ptr| {
            const p = ptr.*;
            if (!p.alive.load(.acquire)) continue;
            if (now - p.last_rx.load(.acquire) >= opts.peer_timeout_ms) {
                mgr.closeLocked(p);
            } else if (now - p.last_ping >= opts.heartbeat_ms) {
                due.append(node.alloc, p) catch continue;
                _ = p.refs.fetchAdd(1, .monotonic);
                p.last_ping = now;
            }
        }
        var retries = mgr.retries.iterator();
        while (retries.next()) |entry| {
            const r = entry.value_ptr;
            if (r.dialing or r.due > now or mgr.peers.contains(entry.key_ptr.*)) continue;
            r.dialing = true;
            mgr.workers += 1;
            const t = std.Thread.spawn(.{ .allocator = node.alloc, .stack_size = thread_stack_bytes }, retryDial, .{ mgr, entry.key_ptr.*, r.address, r.identity_hash }) catch {
                mgr.workers -= 1;
                r.dialing = false;
                schedule(node, r);
                continue;
            };
            t.detach();
        }
        mgr.mu.unlock(node.io);
        for (due.items) |peer| {
            // Never wait for a writer on the liveness thread. A failed
            // tryLock means ordinary data is already being sent.
            if (peer.wmu.tryLock()) {
                if (peer.alive.load(.acquire)) writeFrameRaw(peer, ping, "") catch mgr.peerClosed(peer);
                peer.wmu.unlock(node.io);
            }
            peer.release();
        }
        due.clearRetainingCapacity();
    }
}

fn acceptLoop(self: *Manager) void {
    const io = self.node.io;
    while (self.accept_running.load(.acquire)) {
        const stream = blk: {
            if (self.server) |*srv| {
                break :blk srv.accept(io) catch {
                    if (!self.accept_running.load(.acquire)) break;
                    std.Io.sleep(io, .fromMilliseconds(5), .awake) catch {};
                    continue;
                };
            }
            break;
        };
        if (!self.accept_running.load(.acquire)) {
            stream.close(io);
            break;
        }
        self.reserve() catch {
            stream.close(io);
            continue;
        };
        const peer = makePeer(self, stream) catch {
            stream.close(io);
            self.unreserve();
            continue;
        };
        const t = std.Thread.spawn(.{ .allocator = self.node.alloc, .stack_size = thread_stack_bytes }, incomingThread, .{peer}) catch {
            peer.release();
            continue;
        };
        t.detach();
    }
}

fn makePeer(mgr: *Manager, stream: net.Stream) !*Peer {
    const node = mgr.node;
    const p = try node.alloc.create(Peer);
    errdefer node.alloc.destroy(p);
    const buf = try node.alloc.alloc(u8, 8192);
    p.* = .{ .mgr = mgr, .stream = stream, .node_id = 0, .limit = node.options.distribution.max_frame, .rbuf = buf, .reader = net.Stream.Reader.init(stream, node.io, buf) };
    return p;
}

fn incomingThread(peer: *Peer) void {
    handshake(peer, false) catch return peer.release();
    peer.mgr.registerPeer(peer) catch return peer.release();
    peerReaderLoop(peer);
}

fn timeout(ms: u32) std.Io.Timeout {
    return .{ .duration = .{ .clock = .awake, .raw = .fromMilliseconds(ms) } };
}

// Zig 0.17 Threaded panics for ConnectOptions.timeout. Cancel the I/O task
// instead and close any successful result that raced the deadline.
fn dialTask(io: std.Io, addr: net.IpAddress, done: *std.Io.Event) anyerror!net.Stream {
    defer done.set(io);
    return addr.connect(io, .{ .mode = .stream });
}
fn dial(io: std.Io, addr: net.IpAddress, ms: u32) !net.Stream {
    var done: std.Io.Event = .unset;
    var f = try io.concurrent(dialTask, .{ io, addr, &done });
    done.waitTimeout(io, timeout(ms)) catch |err| {
        if (f.cancel(io)) |s| s.close(io) else |_| {}
        return err;
    };
    return f.await(io);
}

fn expire(io: std.Io, stream: net.Stream, ms: u32) bool {
    std.Io.sleep(io, .fromMilliseconds(ms), .awake) catch return false;
    stream.shutdown(io, .both) catch {};
    return true;
}
fn handshake(peer: *Peer, client: bool) !void {
    const node = peer.mgr.node;
    var timer = try node.io.concurrent(expire, .{ node.io, peer.stream, node.options.distribution.handshake_ms });
    const result = exchange(peer, client);
    if (timer.cancel(node.io)) return error.HandshakeFailed;
    result catch return error.HandshakeFailed;
}
fn exchange(peer: *Peer, client: bool) !void {
    const node = peer.mgr.node;
    if (tls_enabled) if (node.options.distribution.tls) |cfg| {
        peer.tls = otpz_tls_open(peer.stream.socket.handle, @intFromBool(client), cfg.ca.ptr, cfg.certificate.ptr, cfg.private_key.ptr, cfg.peer_dns.ptr) orelse return error.TlsFailed;
    };
    const local = try auth.hello(node.alloc, node.io, node.name, peer.limit, node.incarnation);
    defer node.alloc.free(local);
    if (client) try writeFrameRaw(peer, auth.hello_type, local);
    const received = try readFrame(peer, auth.max_hello);
    defer node.alloc.free(received.body);
    if (received.ftype != auth.hello_type) return error.BadHello;
    const hello = try auth.parse(received.body);
    if (peer.expected_identity) |expected| {
        if (!std.mem.eql(u8, &expected, &identity(hello.name))) return error.WrongNode;
    }
    peer.groups = hello.groups;
    peer.incarnation = hello.incarnation;
    peer.node_id = runtime.nodeId(hello.name);
    if (peer.node_id == node.id) return error.SelfConnection;
    if (!client) try writeFrameRaw(peer, auth.hello_type, local);
    const first = if (client) local else received.body;
    const second = if (client) received.body else local;
    const mine = auth.proof(node.cookie, client, first, second);
    if (client) try writeFrameRaw(peer, auth.proof_type, &mine);
    const reply = try readFrame(peer, 32);
    defer node.alloc.free(reply.body);
    const expected = auth.proof(node.cookie, !client, first, second);
    if (reply.ftype != auth.proof_type or reply.body.len != 32 or !std.crypto.timing_safe.eql([32]u8, expected, reply.body[0..32].*)) return error.BadProof;
    peer.name = try node.alloc.dupe(u8, hello.name);
    peer.limit = @min(peer.limit, hello.frame_limit);
    if (!client) try writeFrameRaw(peer, auth.proof_type, &mine);
}

// Keep validation and delivery in the same scheduler turn as peer replacement.
// The reader owns frame memory until runOnScheduler returns.
const Incoming = struct {
    peer: *Peer,
    kind: u8,
    body: []const u8,
    fn deliver(node: *Node, raw: *anyopaque) void {
        const frame: *@This() = @ptrCast(@alignCast(raw));
        const p = frame.peer;
        if (!p.alive.load(.acquire)) return;
        const mgr = &node.dist;
        switch (frame.kind) {
            group_frame => {
                if (!p.groups) return mgr.peerClosed(p);
                node.pg.receive(node, p.node_id, frame.body, &p.memberships) catch mgr.peerClosed(p);
            },
            relation_frame, operation_frame, result_frame => mgr.control(p, frame.kind, frame.body) catch mgr.peerClosed(p),
            ftype_deliver => mgr.handleDeliver(p, frame.body),
            ftype_event_sub => mgr.handleEventSub(p, frame.body),
            ftype_event_unsub => mgr.handleEventUnsub(p, frame.body),
            ftype_event_send => mgr.handleEventSend(p, frame.body),
            ftype_event_sub_ack => mgr.handleEventSubAck(p, frame.body),
            else => unreachable,
        }
    }
};

fn peerReaderLoop(peer: *Peer) void {
    const node = peer.mgr.node;
    while (peer.alive.load(.acquire)) {
        const frame = readFrame(peer, peer.limit) catch break;
        defer node.alloc.free(frame.body);
        if (!peer.alive.load(.acquire)) break;
        peer.last_rx.store(millis(node), .release);
        switch (frame.ftype) {
            ping => if (frame.body.len != 0) break else writeFrame(peer, pong, "") catch break,
            pong => if (frame.body.len != 0) break,
            group_frame, relation_frame, operation_frame, result_frame, ftype_deliver, ftype_event_sub, ftype_event_unsub, ftype_event_send, ftype_event_sub_ack => {
                var incoming = Incoming{ .peer = peer, .body = frame.body, .kind = frame.ftype };
                node.runOnScheduler(Incoming.deliver, &incoming);
            },
            else => break,
        }
    }
    node.runOnScheduler(Manager.withdraw, peer);
    peer.release();
}

// ---------------------------------------------------------------------------
// Frame encoding helpers
// ---------------------------------------------------------------------------

fn readFrame(peer: *Peer, limit: u32) !struct { ftype: u8, body: []u8 } {
    var hdr: [5]u8 = undefined;
    const alloc = peer.mgr.node.alloc;
    try peer.read(&hdr);
    const len = std.mem.readInt(u32, hdr[0..4], .little);
    if (len > limit) return error.FrameTooLarge;
    const body = try alloc.alloc(u8, len);
    errdefer alloc.free(body);
    try peer.read(body);
    return .{ .ftype = hdr[4], .body = body };
}

fn writeFrameRaw(peer: *Peer, ftype: u8, body: []const u8) !void {
    const stream = peer.stream;
    const io = peer.mgr.node.io;
    var hdr: [5]u8 = undefined;
    std.mem.writeInt(u32, hdr[0..4], @intCast(body.len), .little);
    hdr[4] = ftype;
    // Keep the writer scratch small: this path can run on fiber stacks
    // configured as small as 4 KiB (e.g. the pub/sub benchmark).
    var wbuf: [512]u8 = undefined;
    var w = stream.writer(io, &wbuf);
    const wr = &w.interface;
    if (tls_enabled) if (peer.tls) |session| {
        if (otpz_tls_transfer(session, 1, &hdr, hdr.len) != 1 or otpz_tls_transfer(session, 1, body.ptr, body.len) != 1) return error.WriteFailed;
        return;
    };
    try wr.writeAll(&hdr);
    try wr.writeAll(body);
    try wr.flush();
}

fn writeFrame(peer: *Peer, ftype: u8, body: []const u8) !void {
    const node = peer.mgr.node;
    if (body.len > peer.limit) return error.FrameTooLarge;
    const size = body.len + 5;
    const pending = peer.queued.fetchAdd(size, .monotonic);
    defer _ = peer.queued.fetchSub(size, .monotonic);
    if (size > node.options.distribution.max_queued_bytes -| pending) return error.QueueFull;
    peer.wmu.lockUncancelable(node.io);
    defer peer.wmu.unlock(node.io);
    if (!peer.alive.load(.acquire)) return error.Closed;
    writeFrameRaw(peer, ftype, body) catch |err| {
        peer.mgr.peerClosed(peer);
        return err;
    };
}

fn putU16(alloc: Allocator, b: *std.ArrayList(u8), v: u16) !void {
    var t: [2]u8 = undefined;
    std.mem.writeInt(u16, &t, v, .little);
    try b.appendSlice(alloc, &t);
}
fn putU32(alloc: Allocator, b: *std.ArrayList(u8), v: u32) !void {
    var t: [4]u8 = undefined;
    std.mem.writeInt(u32, &t, v, .little);
    try b.appendSlice(alloc, &t);
}
fn putU64(alloc: Allocator, b: *std.ArrayList(u8), v: u64) !void {
    var t: [8]u8 = undefined;
    std.mem.writeInt(u64, &t, v, .little);
    try b.appendSlice(alloc, &t);
}

const Rd = struct {
    b: []const u8,
    p: usize = 0,

    fn get8(self: *Rd) !u8 {
        if (self.p + 1 > self.b.len) return error.BadFrame;
        const v = self.b[self.p];
        self.p += 1;
        return v;
    }
    fn get16(self: *Rd) !u16 {
        if (self.p + 2 > self.b.len) return error.BadFrame;
        const v = std.mem.readInt(u16, self.b[self.p..][0..2], .little);
        self.p += 2;
        return v;
    }
    fn get32(self: *Rd) !u32 {
        if (self.p + 4 > self.b.len) return error.BadFrame;
        const v = std.mem.readInt(u32, self.b[self.p..][0..4], .little);
        self.p += 4;
        return v;
    }
    fn get64(self: *Rd) !u64 {
        if (self.p + 8 > self.b.len) return error.BadFrame;
        const v = std.mem.readInt(u64, self.b[self.p..][0..8], .little);
        self.p += 8;
        return v;
    }
    fn take(self: *Rd, n: usize) ![]const u8 {
        if (self.p + n > self.b.len) return error.BadFrame;
        const s = self.b[self.p .. self.p + n];
        self.p += n;
        return s;
    }
};

fn buildDeliver(alloc: Allocator, kind: MsgKind, from: Pid, ref: Ref, target: Target, err: u8, reason: ExitReason, payload: []const u8) ![]u8 {
    var b: std.ArrayList(u8) = .empty;
    errdefer b.deinit(alloc);
    if (reason.msg.len > std.math.maxInt(u16) or payload.len > std.math.maxInt(u32)) return error.FrameTooLarge;
    try b.append(alloc, @backingInt(kind));
    try putU32(alloc, &b, from.node);
    try putU64(alloc, &b, from.id);
    try putU64(alloc, &b, ref);
    switch (target) {
        .name => |n| {
            if (n.len > std.math.maxInt(u16)) return error.FrameTooLarge;
            try b.append(alloc, 0);
            try putU16(alloc, &b, @intCast(n.len));
            try b.appendSlice(alloc, n);
        },
        .pid => |p| {
            try b.append(alloc, 1);
            try putU32(alloc, &b, p.node);
            try putU64(alloc, &b, p.id);
        },
    }
    try b.append(alloc, err);
    try b.append(alloc, @backingInt(reason.kind));
    try putU16(alloc, &b, @intCast(reason.msg.len));
    try b.appendSlice(alloc, reason.msg);
    try putU32(alloc, &b, @intCast(payload.len));
    try b.appendSlice(alloc, payload);
    return b.toOwnedSlice(alloc);
}
