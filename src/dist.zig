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
    max_peers: usize = 256,
    max_queued_bytes: usize = 32 * 1024 * 1024,
    connect_ms: u32 = 5000,
    handshake_ms: u32 = 5000,
    tls: ?Tls = null,
};
const Session = opaque {};
extern fn otpz_tls_open(fd: c_int, client: c_int, ca: [*:0]const u8, cert: [*:0]const u8, key: [*:0]const u8, dns: [*:0]const u8) ?*Session;
extern fn otpz_tls_free(session: *Session) void;
extern fn otpz_tls_transfer(session: *Session, writing: c_int, buf: [*]const u8, len: usize) c_int;
const ftype_deliver: u8 = 2;
const ftype_bye: u8 = 3;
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
    tls: ?*Session = null,
    queued: std.atomic.Value(usize) = .init(0),
    refs: std.atomic.Value(usize) = .init(1),
    stream: net.Stream,
    reader: net.Stream.Reader = undefined,
    rbuf: []u8 = &.{},
    wmu: std.Io.Mutex = .init,
    alive: std.atomic.Value(bool) = .init(true),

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
    active: usize = 0,
    stopping: bool = false,
    idle: std.Io.Condition = .init,

    fn reserve(self: *Manager) !void {
        self.mu.lockUncancelable(self.node.io);
        defer self.mu.unlock(self.node.io);
        if (self.stopping) return error.ShuttingDown;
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

    pub fn deinit(self: *Manager) void {
        const node = self.node;
        const io = node.io;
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
        self.stopping = true;
        var it = self.peers.valueIterator();
        while (it.next()) |p| self.closeLocked(p.*);
        while (self.active != 0) self.idle.waitUncancelable(io, &self.mu);
        self.peers.deinit(node.alloc);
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

    fn registerPeer(self: *Manager, peer: *Peer) !void {
        const node = self.node;
        self.mu.lockUncancelable(node.io);
        defer self.mu.unlock(node.io);
        if (self.stopping) return error.ShuttingDown;
        const entry = try self.peers.getOrPut(node.alloc, peer.node_id);
        if (entry.found_existing) self.closeLocked(entry.value_ptr.*);
        entry.value_ptr.* = peer;
    }

    fn closeLocked(self: *Manager, peer: *Peer) void {
        if (peer.alive.swap(false, .acq_rel)) peer.stream.shutdown(self.node.io, .both) catch {};
    }

    fn peerClosed(self: *Manager, peer: *Peer) void {
        self.mu.lockUncancelable(self.node.io);
        defer self.mu.unlock(self.node.io);
        self.closeLocked(peer);
        if (self.peers.get(peer.node_id) == peer) _ = self.peers.remove(peer.node_id);
    }

    /// Authenticate before publishing. A reservation includes the TCP dial,
    /// handshake and all outstanding writers, not just live readers.
    pub fn connect(self: *Manager, addr_text: []const u8) !u32 {
        const node = self.node;
        const addr = try net.IpAddress.parseLiteral(addr_text);
        const peer = blk: {
            try self.reserve();
            errdefer self.unreserve();
            const stream = try dial(node.io, addr, node.options.distribution.connect_ms);
            errdefer stream.close(node.io);
            break :blk try makePeer(self, stream);
        };
        errdefer peer.release();
        try handshake(peer, true);
        const id = peer.node_id;
        try self.registerPeer(peer);
        errdefer self.peerClosed(peer);
        const t = try std.Thread.spawn(.{ .allocator = node.alloc, .stack_size = thread_stack_bytes }, peerReaderLoop, .{peer});
        t.detach();
        return id;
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

    fn sendErrorReply(self: *Manager, to: Pid, ref: Ref) void {
        const peer = self.findPeer(to.node) orelse return;
        defer peer.release();
        const body = buildDeliver(self.node.alloc, .reply, runtime.currentPid(self.node), ref, .{ .pid = to }, 1, .{}, "") catch return;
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
            node.deliverIncoming(env);
            return;
        }
        var to: Pid = tpid;
        if (tname) |name| {
            to = node.whereis(name) orelse {
                if (kind == .call) self.sendErrorReply(from, ref);
                env.deinit(node.alloc);
                return;
            };
        } else {
            if (to.node != node.id or !node.isAlive(to)) {
                if (kind == .call) self.sendErrorReply(from, ref);
                env.deinit(node.alloc);
                return;
            }
        }
        env.to = to;
        if (!node.enqueueLocal(to, env)) {
            if (kind == .call) self.sendErrorReply(from, ref);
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
    const local = try auth.hello(node.alloc, node.io, node.name, peer.limit);
    defer node.alloc.free(local);
    if (client) try writeFrameRaw(peer, auth.hello_type, local);
    const remote = try readFrame(peer, auth.max_hello);
    defer node.alloc.free(remote.body);
    if (remote.ftype != auth.hello_type) return error.BadHello;
    const hello = try auth.parse(remote.body);
    peer.node_id = runtime.nodeId(hello.name);
    if (peer.node_id == node.id) return error.SelfConnection;
    if (!client) try writeFrameRaw(peer, auth.hello_type, local);
    const first = if (client) local else remote.body;
    const second = if (client) remote.body else local;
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

fn peerReaderLoop(peer: *Peer) void {
    const mgr = peer.mgr;
    const node = mgr.node;
    while (peer.alive.load(.acquire)) {
        const frame = readFrame(peer, peer.limit) catch break;
        defer node.alloc.free(frame.body);
        switch (frame.ftype) {
            ftype_deliver => mgr.handleDeliver(peer, frame.body),
            ftype_bye => break,
            ftype_event_sub => mgr.handleEventSub(peer, frame.body),
            ftype_event_unsub => mgr.handleEventUnsub(peer, frame.body),
            ftype_event_send => mgr.handleEventSend(peer, frame.body),
            ftype_event_sub_ack => mgr.handleEventSubAck(peer, frame.body),
            else => break,
        }
    }
    mgr.peerClosed(peer);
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
