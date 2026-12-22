//! Distribution: TCP wire protocol between otpz nodes.
//!
//! Frame = [u32 LE body_len][u8 ftype][body].  Frame types:
//!   1 hello    : u16 name_len, name, u16 cookie_len, cookie
//!   2 deliver  : u8 kind, u32 from.node, u64 from.id, u64 ref,
//!                u8 target_type (0=name: u16 len+bytes | 1=pid: u32 node, u64 id),
//!                u8 err, u8 reason.kind, u16 reason_len, reason bytes,
//!                u32 payload_len, payload bytes (EDF)
//!   3 bye
//!
//! The connection handshake exchanges node names and a shared cookie; a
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

const ftype_hello: u8 = 1;
const ftype_deliver: u8 = 2;
const ftype_bye: u8 = 3;
const ftype_event_sub: u8 = 4;
const ftype_event_unsub: u8 = 5;
const ftype_event_send: u8 = 6;
const ftype_event_sub_ack: u8 = 7;
const max_frame: u32 = 16 * 1024 * 1024;
const thread_stack_bytes = runtime.thread_stack_bytes;

const Peer = struct {
    mgr: *Manager,
    node_id: u32,
    name: []const u8, // owned
    stream: net.Stream,
    reader: net.Stream.Reader = undefined,
    rbuf: []u8 = &.{},
    wmu: std.Io.Mutex = .init,
    alive: std.atomic.Value(bool) = .init(true),
};

const ConnCtx = struct { mgr: *Manager, stream: net.Stream };

const Target = union(enum) { name: []const u8, pid: Pid };

pub const Manager = struct {
    node: *Node,
    enabled: bool = false,
    server: ?net.Server = null,
    accept_thread: ?std.Thread = null,
    accept_running: std.atomic.Value(bool) = .init(false),
    mu: std.Io.Mutex = .init, // guards peers / threads / peer_list
    peers: std.AutoHashMapUnmanaged(u32, *Peer) = .empty,
    threads: std.ArrayList(std.Thread) = .empty,
    peer_list: std.ArrayList(*Peer) = .empty,

    pub fn init(self: *Manager, node: *Node, listen: ?[]const u8) !void {
        self.* = .{ .node = node };
        const text = listen orelse return;
        const addr = try net.IpAddress.parseLiteral(text);
        self.server = try addr.listen(node.io, .{ .reuse_address = true });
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
        const plist = node.alloc.dupe(*Peer, self.peer_list.items) catch &[_]*Peer{};
        for (plist) |peer| self.peerClosed(peer);
        node.alloc.free(plist);
        // Reader threads may still call trackThread? No: only accept/connect do.
        for (self.threads.items) |t| t.join();
        self.threads.deinit(node.alloc);
        for (self.peer_list.items) |peer| {
            node.alloc.free(peer.name);
            if (peer.rbuf.len > 0) node.alloc.free(peer.rbuf);
            node.alloc.destroy(peer);
        }
        self.peer_list.deinit(node.alloc);
        self.peers.deinit(node.alloc);
    }

    fn trackThread(self: *Manager, t: std.Thread) void {
        self.mu.lockUncancelable(self.node.io);
        self.threads.append(self.node.alloc, t) catch {};
        self.mu.unlock(self.node.io);
    }

    fn findPeer(self: *Manager, node_id: u32) ?*Peer {
        self.mu.lockUncancelable(self.node.io);
        defer self.mu.unlock(self.node.io);
        const p = self.peers.get(node_id) orelse return null;
        if (!p.alive.load(.acquire)) return null;
        return p;
    }

    /// Whether a live connection to `remote_node` is currently registered.
    pub fn connected(self: *Manager, remote_node: u32) bool {
        return self.findPeer(remote_node) != null;
    }

    pub const ConnectionInfo = struct { node_id: u32, name: []const u8 };

    /// Snapshot of live peer connections (names copied into `alloc`).
    pub fn snapshot(self: *Manager, alloc: Allocator) ![]ConnectionInfo {
        self.mu.lockUncancelable(self.node.io);
        defer self.mu.unlock(self.node.io);
        var out: std.ArrayList(ConnectionInfo) = .empty;
        errdefer out.deinit(alloc);
        for (self.peer_list.items) |peer| {
            if (!peer.alive.load(.acquire)) continue;
            try out.append(alloc, .{ .node_id = peer.node_id, .name = try alloc.dupe(u8, peer.name) });
        }
        return out.toOwnedSlice(alloc);
    }

    fn registerPeer(self: *Manager, peer: *Peer) ?*Peer {
        const node = self.node;
        self.mu.lockUncancelable(node.io);
        const replaced = self.peers.get(peer.node_id);
        self.peers.put(node.alloc, peer.node_id, peer) catch {};
        self.peer_list.append(node.alloc, peer) catch {};
        self.mu.unlock(node.io);
        return replaced;
    }

    fn peerClosed(self: *Manager, peer: *Peer) void {
        const node = self.node;
        if (peer.alive.swap(false, .acq_rel)) {
            // Wake the reader thread; it owns closing the descriptor.
            peer.stream.shutdown(node.io, .both) catch {};
        }
        self.mu.lockUncancelable(node.io);
        if (self.peers.get(peer.node_id)) |cur| {
            if (cur == peer) _ = self.peers.remove(peer.node_id);
        }
        self.mu.unlock(node.io);
    }

    /// Dial a remote node at "host:port"; performs the cookie handshake and
    /// returns the remote node id.
    pub fn connect(self: *Manager, addr_text: []const u8) !u32 {
        const node = self.node;
        const io = node.io;
        const addr = try net.IpAddress.parseLiteral(addr_text);
        const stream = try addr.connect(io, .{ .mode = .stream });
        const hello_out = buildHello(node.alloc, node.name, node.cookie) catch |err| {
            stream.close(io);
            return err;
        };
        defer node.alloc.free(hello_out);
        writeFrameRaw(stream, io, null, ftype_hello, hello_out) catch |err| {
            stream.close(io);
            return err;
        };
        const rbuf = try node.alloc.alloc(u8, 8192);
        errdefer node.alloc.free(rbuf);
        var reader = net.Stream.Reader.init(stream, io, rbuf);
        const frame = readFrame(node.alloc, &reader.interface) catch {
            stream.close(io);
            return error.HandshakeFailed;
        };
        defer node.alloc.free(frame.body);
        if (frame.ftype != ftype_hello) {
            stream.close(io);
            return error.HandshakeFailed;
        }
        const hello = parseHello(frame.body) catch {
            stream.close(io);
            return error.HandshakeFailed;
        };
        if (!std.mem.eql(u8, hello.cookie, node.cookie)) {
            stream.close(io);
            return error.BadCookie;
        }
        const peer = try node.alloc.create(Peer);
        const peer_mgr = self;
        errdefer node.alloc.destroy(peer);
        peer.* = .{
            .mgr = peer_mgr,
            .node_id = runtime.nodeId(hello.name),
            .name = try node.alloc.dupe(u8, hello.name),
            .stream = stream,
            .reader = reader,
            .rbuf = rbuf,
        };
        if (self.registerPeer(peer)) |old| {
            if (old != peer) self.peerClosed(old);
        }
        const t = std.Thread.spawn(.{ .allocator = node.alloc, .stack_size = thread_stack_bytes }, peerReaderThread, .{peer}) catch |err| {
            self.peerClosed(peer);
            return err;
        };
        self.trackThread(t);
        self.node.log.info("dist: connected to {s} (id {d})", .{ hello.name, peer.node_id });
        return peer.node_id;
    }

    /// Send an envelope to a remote pid. Always consumes `env`.
    pub fn sendEnvelope(self: *Manager, to: Pid, env: Envelope) bool {
        var e = env;
        defer e.deinit(self.node.alloc);
        const peer = self.findPeer(to.node) orelse return false;
        const payload: []const u8 = switch (e.payload) {
            .none => "",
            .bytes => |b| b,
        };
        const body = buildDeliver(self.node.alloc, e.kind, e.from, e.ref, .{ .pid = to }, e.err, e.reason, payload) catch return false;
        defer self.node.alloc.free(body);
        writeFrame(peer, ftype_deliver, body) catch {
            self.peerClosed(peer);
            return false;
        };
        return true;
    }

    /// Send a reply for a pending call on a remote node. Takes ownership of
    /// the EDF-encoded `payload` bytes.
    pub fn sendReply(self: *Manager, to: Pid, ref: Ref, payload: []u8) bool {
        defer self.node.alloc.free(payload);
        const peer = self.findPeer(to.node) orelse return false;
        const body = buildDeliver(self.node.alloc, .reply, runtime.currentPid(self.node), ref, .{ .pid = to }, 0, .{}, payload) catch return false;
        defer self.node.alloc.free(body);
        writeFrame(peer, ftype_deliver, body) catch {
            self.peerClosed(peer);
            return false;
        };
        return true;
    }

    /// Send a message addressed to a registered name on a remote node.
    pub fn sendNameEnvelope(self: *Manager, remote_node: u32, name: []const u8, kind: MsgKind, from: Pid, ref: Ref, payload: Payload) bool {
        var pl = payload;
        defer pl.deinit(self.node.alloc);
        const peer = self.findPeer(remote_node) orelse return false;
        const bytes: []const u8 = switch (pl) {
            .none => "",
            .bytes => |b| b,
        };
        const body = buildDeliver(self.node.alloc, kind, from, ref, .{ .name = name }, 0, .{}, bytes) catch return false;
        defer self.node.alloc.free(body);
        writeFrame(peer, ftype_deliver, body) catch {
            self.peerClosed(peer);
            return false;
        };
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
        const alloc = self.node.alloc;
        var b: std.ArrayList(u8) = .empty;
        defer b.deinit(alloc);
        putU16(alloc, &b, @intCast(name.len)) catch return false;
        b.appendSlice(alloc, name) catch return false;
        writeFrame(peer, ftype_event_sub, b.items) catch {
            self.peerClosed(peer);
            return false;
        };
        return true;
    }

    pub fn sendEventUnsub(self: *Manager, owner_node: u32, name: []const u8) bool {
        const peer = self.findPeer(owner_node) orelse return false;
        const alloc = self.node.alloc;
        var b: std.ArrayList(u8) = .empty;
        defer b.deinit(alloc);
        putU16(alloc, &b, @intCast(name.len)) catch return false;
        b.appendSlice(alloc, name) catch return false;
        writeFrame(peer, ftype_event_unsub, b.items) catch {
            self.peerClosed(peer);
            return false;
        };
        return true;
    }

    /// Owner node -> consumer node: one frame per subscribed consumer node.
    pub fn sendEventDelivery(self: *Manager, consumer_node: u32, name: []const u8, from: Pid, payload: []const u8) bool {
        const peer = self.findPeer(consumer_node) orelse return false;
        const alloc = self.node.alloc;
        var b: std.ArrayList(u8) = .empty;
        defer b.deinit(alloc);
        putU32(alloc, &b, from.node) catch return false;
        putU64(alloc, &b, from.id) catch return false;
        putU16(alloc, &b, @intCast(name.len)) catch return false;
        b.appendSlice(alloc, name) catch return false;
        putU32(alloc, &b, @intCast(payload.len)) catch return false;
        b.appendSlice(alloc, payload) catch return false;
        writeFrame(peer, ftype_event_send, b.items) catch {
            self.peerClosed(peer);
            return false;
        };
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
        const body = buildDeliver(self.node.alloc, .reply, runtime.currentPid(self.node), ref, .{ .pid = to }, 1, .{}, "") catch return;
        defer self.node.alloc.free(body);
        writeFrame(peer, ftype_deliver, body) catch self.peerClosed(peer);
    }

    fn handleDeliver(self: *Manager, body: []const u8) void {
        const node = self.node;
        var r = Rd{ .b = body };
        const kind_b = r.get8() catch return;
        if (kind_b > @backingInt(MsgKind.system)) return;
        const kind: MsgKind = @fromBackingInt(@intCast(kind_b));
        const from = Pid{ .node = r.get32() catch return, .id = r.get64() catch return };
        const ref = r.get64() catch return;
        const ttype = r.get8() catch return;
        var tname: ?[]const u8 = null;
        var tpid: Pid = Pid.zero;
        if (ttype == 0) {
            const n = r.get16() catch return;
            tname = r.take(n) catch return;
        } else {
            tpid = .{ .node = r.get32() catch return, .id = r.get64() catch return };
        }
        const err = r.get8() catch return;
        const rkind_b = r.get8() catch return;
        if (rkind_b > @backingInt(ExitReason.Kind.killed)) return;
        const rlen = r.get16() catch return;
        const rmsg = r.take(rlen) catch return;
        const plen = r.get32() catch return;
        const pslice = r.take(plen) catch return;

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
        const cc = self.node.alloc.create(ConnCtx) catch {
            stream.close(io);
            continue;
        };
        cc.* = .{ .mgr = self, .stream = stream };
        const t = std.Thread.spawn(.{ .allocator = self.node.alloc, .stack_size = thread_stack_bytes }, incomingThread, .{cc}) catch {
            stream.close(io);
            self.node.alloc.destroy(cc);
            continue;
        };
        self.trackThread(t);
    }
}

fn incomingThread(cc: *ConnCtx) void {
    const self = cc.mgr;
    const node = self.node;
    const io = node.io;
    const stream = cc.stream;
    node.alloc.destroy(cc);

    const rbuf = node.alloc.alloc(u8, 8192) catch {
        stream.close(io);
        return;
    };
    var reader = net.Stream.Reader.init(stream, io, rbuf);
    const frame = readFrame(node.alloc, &reader.interface) catch {
        node.alloc.free(rbuf);
        stream.close(io);
        return;
    };
    defer node.alloc.free(frame.body);
    if (frame.ftype != ftype_hello) {
        node.alloc.free(rbuf);
        stream.close(io);
        return;
    }
    const hello = parseHello(frame.body) catch {
        node.alloc.free(rbuf);
        stream.close(io);
        return;
    };
    if (!std.mem.eql(u8, hello.cookie, node.cookie)) {
        node.log.warn("dist: rejecting connection with bad cookie", .{});
        node.alloc.free(rbuf);
        stream.close(io);
        return;
    }
    const peer = node.alloc.create(Peer) catch {
        node.alloc.free(rbuf);
        stream.close(io);
        return;
    };
    const peer_name = node.alloc.dupe(u8, hello.name) catch {
        node.alloc.free(rbuf);
        node.alloc.destroy(peer);
        stream.close(io);
        return;
    };
    peer.* = .{ .mgr = self, .node_id = runtime.nodeId(hello.name), .name = peer_name, .stream = stream, .reader = reader, .rbuf = rbuf };

    const reply_body = buildHello(node.alloc, node.name, node.cookie) catch {
        node.alloc.free(peer_name);
        node.alloc.destroy(peer);
        stream.close(io);
        return;
    };
    defer node.alloc.free(reply_body);
    writeFrame(peer, ftype_hello, reply_body) catch {
        node.alloc.free(peer_name);
        node.alloc.destroy(peer);
        stream.close(io);
        return;
    };
    if (self.registerPeer(peer)) |old| {
        if (old != peer) self.peerClosed(old);
    }
    peerReaderLoop(peer);
}

fn peerReaderThread(peer: *Peer) void {
    peerReaderLoop(peer);
}

fn peerReaderLoop(peer: *Peer) void {
    const mgr = peer.mgr;
    const node = mgr.node;
    while (peer.alive.load(.acquire)) {
        const frame = readFrame(node.alloc, &peer.reader.interface) catch break;
        defer node.alloc.free(frame.body);
        switch (frame.ftype) {
            ftype_deliver => mgr.handleDeliver(frame.body),
            ftype_hello => {},
            ftype_bye => break,
            ftype_event_sub => mgr.handleEventSub(peer, frame.body),
            ftype_event_unsub => mgr.handleEventUnsub(peer, frame.body),
            ftype_event_send => mgr.handleEventSend(peer, frame.body),
            ftype_event_sub_ack => mgr.handleEventSubAck(peer, frame.body),
            else => {},
        }
    }
    mgr.peerClosed(peer);
    peer.stream.close(node.io);
}

// ---------------------------------------------------------------------------
// Frame encoding helpers
// ---------------------------------------------------------------------------

fn readFrame(alloc: Allocator, rd: *std.Io.Reader) !struct { ftype: u8, body: []u8 } {
    var hdr: [5]u8 = undefined;
    try rd.readSliceAll(&hdr);
    const len = std.mem.readInt(u32, hdr[0..4], .little);
    if (len > max_frame) return error.FrameTooLarge;
    const body = try alloc.alloc(u8, len);
    errdefer alloc.free(body);
    try rd.readSliceAll(body);
    return .{ .ftype = hdr[4], .body = body };
}

fn writeFrameRaw(stream: net.Stream, io: std.Io, mu: ?*std.Io.Mutex, ftype: u8, body: []const u8) !void {
    var hdr: [5]u8 = undefined;
    std.mem.writeInt(u32, hdr[0..4], @intCast(body.len), .little);
    hdr[4] = ftype;
    // Keep the writer scratch small: this path can run on fiber stacks
    // configured as small as 4 KiB (e.g. the pub/sub benchmark).
    var wbuf: [512]u8 = undefined;
    var w = stream.writer(io, &wbuf);
    const wr = &w.interface;
    if (mu) |m| m.lockUncancelable(io);
    defer if (mu) |m| m.unlock(io);
    try wr.writeAll(&hdr);
    try wr.writeAll(body);
    try wr.flush();
}

fn writeFrame(peer: *Peer, ftype: u8, body: []const u8) !void {
    return writeFrameRaw(peer.stream, peer.mgr.node.io, &peer.wmu, ftype, body);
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

fn buildHello(alloc: Allocator, name: []const u8, cookie: []const u8) ![]u8 {
    var b: std.ArrayList(u8) = .empty;
    errdefer b.deinit(alloc);
    try putU16(alloc, &b, @intCast(name.len));
    try b.appendSlice(alloc, name);
    try putU16(alloc, &b, @intCast(cookie.len));
    try b.appendSlice(alloc, cookie);
    return b.toOwnedSlice(alloc);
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

fn parseHello(body: []const u8) !struct { name: []const u8, cookie: []const u8 } {
    var r = Rd{ .b = body };
    const nlen = try r.get16();
    const name = try r.take(nlen);
    const clen = try r.get16();
    const cookie = try r.take(clen);
    return .{ .name = name, .cookie = cookie };
}

fn buildDeliver(alloc: Allocator, kind: MsgKind, from: Pid, ref: Ref, target: Target, err: u8, reason: ExitReason, payload: []const u8) ![]u8 {
    var b: std.ArrayList(u8) = .empty;
    errdefer b.deinit(alloc);
    try b.append(alloc, @backingInt(kind));
    try putU32(alloc, &b, from.node);
    try putU64(alloc, &b, from.id);
    try putU64(alloc, &b, ref);
    switch (target) {
        .name => |n| {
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
