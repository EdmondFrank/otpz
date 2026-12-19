//! otpz ping-pong example: two gen_servers exchanging messages.
//!
//! Demonstrates:
//!   - synchronous `ctx.call` from inside a handler (Pinger -> Ponger loop),
//!   - asynchronous `runtime.send` delivered to `handle_info`,
//!   - `node.monitor` + `handle_down` observing a crash.
const std = @import("std");
const otp = @import("otpz");
const gen_server = otp.gen_server;
const Node = otp.Node;
const Pid = otp.Pid;
const ExitReason = otp.ExitReason;

const Ponger = struct {
    pub const State = struct { pings: u32 = 0 };
    pub const Request = union(enum) { ping: u32, count };
    pub const Reply = struct { echo: u32, count: u32 };

    pub fn init(alloc: std.mem.Allocator, args: void) !State {
        _ = alloc;
        _ = args;
        return .{};
    }

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        _ = ctx;
        _ = from;
        _ = ref;
        switch (req) {
            .ping => |seq| {
                state.pings += 1;
                return .{ .reply = .{ .echo = seq * 2, .count = state.pings } };
            },
            .count => return .{ .reply = .{ .echo = 0, .count = state.pings } },
        }
    }
};
const PongerSrv = gen_server.Server(Ponger);

const Pinger = struct {
    pub const State = struct {
        rounds: u32 = 0,
        sum: u64 = 0,
        notes: u32 = 0,
        downs: u32 = 0,
        last_down: ExitReason.Kind = .normal,
    };
    pub const Request = union(enum) { run: u32, stats };
    pub const Msg = union(enum) { note: []const u8 };
    pub const Reply = struct {
        rounds: u32,
        sum: u64,
        notes: u32,
        downs: u32,
        last_down: ExitReason.Kind,
    };

    pub fn init(alloc: std.mem.Allocator, args: void) !State {
        _ = alloc;
        _ = args;
        return .{};
    }

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        _ = from;
        _ = ref;
        switch (req) {
            .run => |rounds| {
                const pong = ctx.whereis("ponger") orelse return .{ .reply = Pinger.reply(state) };
                var seq: u32 = 0;
                while (seq < rounds) : (seq += 1) {
                    const ping: Ponger.Request = .{ .ping = seq };
                    const rep = ctx.call(pong, ping, Ponger.Reply, 1000) catch break;
                    state.rounds += 1;
                    state.sum += rep.echo;
                }
                return .{ .reply = Pinger.reply(state) };
            },
            .stats => return .{ .reply = Pinger.reply(state) },
        }
    }

    pub fn handle_info(state: *State, ctx: *gen_server.Context, from: Pid, msg: Msg) !gen_server.CastAction {
        _ = ctx;
        _ = from;
        switch (msg) {
            .note => |text| {
                _ = text;
                state.notes += 1;
            },
        }
        return .ok;
    }

    pub fn handle_down(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, reason: ExitReason) !gen_server.CastAction {
        _ = ctx;
        _ = from;
        _ = ref;
        state.downs += 1;
        state.last_down = reason.kind;
        return .ok;
    }

    fn reply(state: *const State) Reply {
        return .{
            .rounds = state.rounds,
            .sum = state.sum,
            .notes = state.notes,
            .downs = state.downs,
            .last_down = state.last_down,
        };
    }
};
const PingerSrv = gen_server.Server(Pinger);

fn sleepMs(io: std.Io, ms: u64) void {
    std.Io.sleep(io, .fromMilliseconds(@intCast(ms)), .awake) catch {};
}

fn waitDead(node: *Node, pid: Pid) void {
    var i: usize = 0;
    while (node.isAlive(pid) and i < 2000) : (i += 1) sleepMs(node.io, 1);
}

pub fn main(init: std.process.Init) !void {
    var gpa_state: std.heap.SafeAllocator = .init(init.gpa, .{});
    defer {
        _ = gpa_state.deinit();
    }
    const alloc = gpa_state.allocator();
    const io = init.io;

    const node = try Node.init(alloc, io, "pingpong@127.0.0.1", .{ .log_sink = .none });
    defer node.deinit();

    const ponger = try PongerSrv.start(node, {}, .{ .name = "ponger" });
    const pinger = try PingerSrv.start(node, {}, .{ .name = "pinger" });

    // Synchronous calls from inside a handler: Pinger loops over Ponger.
    const run_req: Pinger.Request = .{ .run = 5 };
    const run_rep = try PingerSrv.call(node, pinger, run_req, 2000);
    defer otp.edf.deinit(@TypeOf(run_rep), alloc, run_rep);
    std.debug.print("ping-pong: rounds={d} sum={d}\n", .{ run_rep.rounds, run_rep.sum });

    // Raw send -> Pinger.handle_info.
    const note: Pinger.Msg = .{ .note = "hello from handle_info" };
    if (!otp.runtime.send(pinger, note)) return error.SendFailed;

    // Monitor Ponger: stopping it with a crash reason delivers DOWN.
    _ = node.monitor(pinger, ponger);
    node.stop(ponger, ExitReason.crash("simulated ponger crash"));
    waitDead(node, ponger);

    var reps: u32 = 0;
    var stats: Pinger.Reply = undefined;
    while (reps < 500) : (reps += 1) {
        const stats_req: Pinger.Request = .stats;
        stats = try PingerSrv.call(node, pinger, stats_req, 2000);
        if (stats.notes > 0 and stats.downs > 0) break;
        sleepMs(io, 2);
    }
    defer otp.edf.deinit(@TypeOf(stats), alloc, stats);
    std.debug.print("pinger: notes={d} downs={d} last_down={s}\n", .{
        stats.notes, stats.downs, stats.last_down.name(),
    });

    // Calling the dead ponger directly fails cleanly with NoProcess.
    const ping: Ponger.Request = .{ .ping = 1 };
    const dead_err = if (PongerSrv.call(node, ponger, ping, 1000)) |_| false else |err| err == error.NoProcess;
    std.debug.print("call to dead ponger -> NoProcess: {}\n", .{dead_err});

    node.stop(pinger, ExitReason.shutdown);
    waitDead(node, pinger);
}
