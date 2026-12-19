//! otpz distribution example: two nodes, cookie handshake, remote calls.
//!
//! Node A (127.0.0.1:49300) connects to node B (127.0.0.1:49301):
//!   - `dist.callByName`     sync call to a registered server on B
//!   - `dist.sendByName`     async cast / send (handle_cast / handle_info)
//!   - remote pid routing: a reply carrying B's pid is called/cast directly
//!   - wrong cookie is rejected
const std = @import("std");
const otp = @import("otpz");
const gen_server = otp.gen_server;
const runtime = otp.runtime;
const Node = otp.Node;
const Pid = otp.Pid;

const Counter = struct {
    pub const State = struct { n: i64 = 0 };
    pub const Args = struct { start: i64 = 0 };
    pub const Request = union(enum) { add: i64, get };
    pub const Msg = union(enum) { add_async: i64, reset };
    pub const Reply = i64;

    pub fn init(alloc: std.mem.Allocator, args: Args) !State {
        _ = alloc;
        return .{ .n = args.start };
    }

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        _ = ctx;
        _ = from;
        _ = ref;
        switch (req) {
            .add => |d| {
                state.n += d;
                return .{ .reply = state.n };
            },
            .get => return .{ .reply = state.n },
        }
    }

    pub fn handle_cast(state: *State, ctx: *gen_server.Context, msg: Msg) !gen_server.CastAction {
        _ = ctx;
        switch (msg) {
            .add_async => |d| state.n += d,
            .reset => {},
        }
        return .ok;
    }

    pub fn handle_info(state: *State, ctx: *gen_server.Context, from: Pid, msg: Msg) !gen_server.CastAction {
        _ = ctx;
        _ = from;
        switch (msg) {
            .reset => state.n = 0,
            .add_async => {},
        }
        return .ok;
    }
};
const CounterSrv = gen_server.Server(Counter);

const Echo = struct {
    pub const State = struct { pings: u32 = 0, extra: i64 = 0 };
    pub const Stats = struct { pings: u32, extra: i64 };
    pub const Request = union(enum) { ping: i64, who, stats };
    pub const Msg = union(enum) { add_extra: i64 };
    pub const Reply = union(enum) { pong: i64, pid: Pid, stats: Stats };

    pub fn init(alloc: std.mem.Allocator, args: void) !State {
        _ = alloc;
        _ = args;
        return .{};
    }

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        _ = from;
        _ = ref;
        switch (req) {
            .ping => |v| {
                state.pings += 1;
                return .{ .reply = .{ .pong = v + state.extra } };
            },
            .who => return .{ .reply = .{ .pid = ctx.selfPid() } },
            .stats => return .{ .reply = .{ .stats = .{ .pings = state.pings, .extra = state.extra } } },
        }
    }

    pub fn handle_cast(state: *State, ctx: *gen_server.Context, msg: Msg) !gen_server.CastAction {
        _ = ctx;
        switch (msg) {
            .add_extra => |d| state.extra += d,
        }
        return .ok;
    }
};
const EchoSrv = gen_server.Server(Echo);

fn sleepMs(io: std.Io, ms: u64) void {
    std.Io.sleep(io, .fromMilliseconds(@intCast(ms)), .awake) catch {};
}

fn waitRemoteValue(
    node_a: *Node,
    rid: u32,
    alloc: std.mem.Allocator,
    want: i64,
) !i64 {
    var i: usize = 0;
    var v: i64 = 0;
    while (i < 1000) : (i += 1) {
        const get_req: Counter.Request = .get;
        v = try node_a.dist.callByName(rid, "remote_counter", get_req, i64, 2000, alloc);
        if (v == want) break;
        sleepMs(node_a.io, 1);
    }
    return v;
}

pub fn main(init: std.process.Init) !void {
    var gpa_state: std.heap.SafeAllocator = .init(init.gpa, .{});
    defer {
        _ = gpa_state.deinit();
    }
    const alloc = gpa_state.allocator();
    const io = init.io;
    const cookie = "otpz-demo-cookie";

    // Node B: the server side.
    const node_b = try Node.init(alloc, io, "b@127.0.0.1:49301", .{
        .cookie = cookie,
        .listen = "127.0.0.1:49301",
        .log_sink = .none,
    });
    defer node_b.deinit();

    // Node A: the client side.
    const node_a = try Node.init(alloc, io, "a@127.0.0.1:49300", .{
        .cookie = cookie,
        .listen = "127.0.0.1:49300",
        .log_sink = .none,
    });
    defer node_a.deinit();

    // Servers on node B.
    const counter_args = Counter.Args{ .start = 10 };
    _ = try CounterSrv.start(node_b, counter_args, .{ .name = "remote_counter" });
    _ = try EchoSrv.start(node_b, {}, .{ .name = "echo" });

    // ---- handshake --------------------------------------------------------
    const rid = try node_a.dist.connect("127.0.0.1:49301");
    std.debug.print("connected: node_a id={d} -> node_b id={d}\n", .{ runtime.nodeId(node_a.name), rid });

    // ---- remote call by name ---------------------------------------------
    const add_req: Counter.Request = .{ .add = 5 };
    const v1 = try node_a.dist.callByName(rid, "remote_counter", add_req, i64, 2000, alloc);
    std.debug.print("callByName add 5 -> {d}\n", .{v1});

    // ---- remote cast by name (handle_cast) -------------------------------
    const cast_msg: Counter.Msg = .{ .add_async = 3 };
    if (!node_a.dist.sendByName(rid, "remote_counter", .cast, cast_msg)) return error.SendFailed;
    std.debug.print("castByName add_async 3 -> {d}\n", .{try waitRemoteValue(node_a, rid, alloc, 18)});

    // ---- remote send by name (handle_info) -------------------------------
    const send_msg: Counter.Msg = .reset;
    if (!node_a.dist.sendByName(rid, "remote_counter", .send, send_msg)) return error.SendFailed;
    std.debug.print("sendByName reset -> {d}\n", .{try waitRemoteValue(node_a, rid, alloc, 0)});

    // ---- remote pid returned in a reply ----------------------------------
    const who_req: Echo.Request = .who;
    const who_reply = try node_a.dist.callByName(rid, "echo", who_req, Echo.Reply, 2000, alloc);
    defer otp.edf.deinit(Echo.Reply, alloc, who_reply);
    const remote_pid: Pid = switch (who_reply) {
        .pid => |p| p,
        else => return error.UnexpectedReply,
    };
    std.debug.print("echo pid received: {} (local={})\n", .{ remote_pid, remote_pid.node == node_a.id });

    // Cast to the remote pid (routes by Pid.node through the dist manager).
    const extra_msg: Echo.Msg = .{ .add_extra = 100 };
    if (!runtime.cast(remote_pid, extra_msg)) return error.CastFailed;

    // Call the remote pid synchronously.
    const ping_req: Echo.Request = .{ .ping = 1 };
    const ping_reply = try runtime.call(remote_pid, ping_req, Echo.Reply, 2000, alloc);
    defer otp.edf.deinit(Echo.Reply, alloc, ping_reply);
    const pong = switch (ping_reply) {
        .pong => |v| v,
        else => return error.UnexpectedReply,
    };
    std.debug.print("remote pid ping 1 + extra 100 -> {d}\n", .{pong});

    const stats_req: Echo.Request = .stats;
    const stats_reply = try node_a.dist.callByName(rid, "echo", stats_req, Echo.Reply, 2000, alloc);
    defer otp.edf.deinit(Echo.Reply, alloc, stats_reply);
    switch (stats_reply) {
        .stats => |s| std.debug.print("echo stats: pings={d} extra={d}\n", .{ s.pings, s.extra }),
        else => return error.UnexpectedReply,
    }

    // ---- wrong cookie is rejected ----------------------------------------
    const node_c = try Node.init(alloc, io, "c@127.0.0.1:49302", .{
        .cookie = "wrong-cookie",
        .listen = "127.0.0.1:49302",
        .log_sink = .none,
    });
    defer node_c.deinit();
    const rejected = if (node_c.dist.connect("127.0.0.1:49301")) |_| false else |err| err == error.HandshakeFailed;
    std.debug.print("wrong cookie rejected: {}\n", .{rejected});

    // ---- metrics ----------------------------------------------------------
    const sa = node_a.snapshot();
    const sb = node_b.snapshot();
    std.debug.print("metrics: a.calls={d} a.remote_received={d} b.spawned={d} b.messages_received={d}\n", .{
        sa.calls, sa.remote_received, sb.spawned, sb.messages_received,
    });
}
