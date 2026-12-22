//! Tour 08 — sys debug protocol.
//!
//! The `sys` module inspects and controls any running process over `.system`
//! envelopes: status, get/replace state, suspend/resume, and a bounded trace
//! ring. State hooks are typed for `gen_server` (EDF state) and `gen_statem`
//! (state name + data snapshot); supervisors and the application controller
//! expose read-only snapshots.
const std = @import("std");
const otp = @import("otpz");
const gen_server = otp.gen_server;
const gen_statem = otp.gen_statem;
const runtime = otp.runtime;
const sys = otp.sys;
const Node = otp.Node;
const Pid = otp.Pid;
const ExitReason = otp.ExitReason;

const Counter = struct {
    pub const State = struct { n: i64 = 0 };
    pub const Args = struct { start: i64 = 0 };
    pub const Request = union(enum) { add: i64, get };
    pub const Msg = union(enum) { bump: i64 };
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

    pub fn handle_info(state: *State, ctx: *gen_server.Context, from: Pid, msg: Msg) !gen_server.CastAction {
        _ = ctx;
        _ = from;
        switch (msg) {
            .bump => |d| state.n += d,
        }
        return .ok;
    }
};
const CounterSrv = gen_server.Server(Counter);

const Door = struct {
    pub const StateName = enum { closed, open };
    pub const State = struct { pushes: u32 = 0, ticks: u32 = 0 };
    pub const Args = void;
    pub const Request = union(enum) { push, status };
    pub const Msg = union(enum) { nudge: u32 };
    pub const Reply = struct { state: StateName, pushes: u32, ticks: u32 };
    pub const initial_state: StateName = .closed;

    pub fn init(alloc: std.mem.Allocator, args: Args) !State {
        _ = alloc;
        _ = args;
        return .{};
    }

    pub fn handle_event(state: StateName, data: *State, ctx: *gen_statem.Context, event: gen_statem.Event(@This())) !gen_statem.Action(StateName, Reply) {
        _ = ctx;
        switch (event) {
            .call => |c| switch (c.request) {
                .push => {
                    const next: StateName = if (state == .closed) .open else .closed;
                    if (next == .open) data.pushes += 1;
                    return .{ .state = next, .reply = .{ .state = next, .pushes = data.pushes, .ticks = data.ticks } };
                },
                .status => return .{ .reply = .{ .state = state, .pushes = data.pushes, .ticks = data.ticks } },
            },
            .cast => |m| switch (m) {
                .nudge => |n| data.ticks += n,
            },
            .info => return .{},
            .down => return .{},
            .exit => return .{},
            .state_timeout => return .{},
            .event_timeout => return .{},
            .continue_ => return .{},
        }
        return .{};
    }
};
const DoorMachine = gen_statem.Machine(Door);

fn sleepMs(io: std.Io, ms: u64) void {
    std.Io.sleep(io, .fromMilliseconds(@intCast(ms)), .awake) catch {};
}

pub fn main(init: std.process.Init) !void {
    var gpa_state: std.heap.SafeAllocator = .init(init.gpa, .{});
    defer {
        _ = gpa_state.deinit();
    }
    const alloc = gpa_state.allocator();
    const io = init.io;

    const node = try Node.init(alloc, io, "tour08@127.0.0.1:49508", .{
        .log_level = .info,
        .log_sink = .stderr,
    });
    defer node.deinit();

    // Decoded sys replies may hold slice data; an arena keeps the example tidy.
    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const counter = try CounterSrv.start(node, .{ .start = 10 }, .{ .name = "counter" });
    const door = try DoorMachine.start(node, {}, .{ .name = "door" });

    // ---- get_status -------------------------------------------------------
    const status = try sys.getStatus(node, counter, 1000, arena);
    node.log.info("status: pid={f} name={s} behavior={s} kind={s} state={s} mailbox={d} reductions={d} tracing={}", .{
        status.pid,         status.name,       status.behavior, status.kind, status.state,
        status.mailbox_len, status.reductions, status.tracing,
    });

    // ---- get_state / replace_state on gen_server (EDF state) --------------
    const s0 = try sys.getState(node, counter, Counter.State, 1000, arena);
    node.log.info("counter get_state: n={d}", .{s0.n});
    try sys.replaceState(node, counter, Counter.State{ .n = 100 }, 1000);
    const get_req: Counter.Request = .get;
    const n1 = try CounterSrv.call(node, counter, get_req, 1000);
    node.log.info("counter replace_state: {d} -> {d}", .{ s0.n, n1 });

    // ---- get_state / replace_state on gen_statem (state + data) -----------
    const push_req: Door.Request = .push;
    const pushed = try DoorMachine.call(node, door, push_req, 1000);
    node.log.info("door push: state={s} pushes={d}", .{ @tagName(pushed.state), pushed.pushes });
    const snap = try sys.getState(node, door, sys.StateSnapshot(Door.State), 1000, arena);
    node.log.info("door get_state: state={s} pushes={d} ticks={d}", .{
        snap.state, snap.data.pushes, snap.data.ticks,
    });

    try sys.replaceState(node, door, sys.StateSnapshot(Door.State){
        .state = "closed",
        .data = .{ .pushes = 7, .ticks = 9 },
    }, 1000);
    const status_req: Door.Request = .status;
    const after_replace = try DoorMachine.call(node, door, status_req, 1000);
    node.log.info("door replace_state: state={s} pushes={d} ticks={d}", .{
        @tagName(after_replace.state), after_replace.pushes, after_replace.ticks,
    });
    if (sys.replaceState(node, door, sys.StateSnapshot(Door.State){
        .state = "bogus",
        .data = .{},
    }, 1000)) |_| {
        return error.InvalidStateAccepted;
    } else |err| {
        node.log.info("door replace_state rejected: {s}", .{@errorName(err)});
    }

    // ---- trace: call/cast/state transitions -------------------------------
    try sys.trace(node, door, true, 1000);
    const push2: Door.Request = .push;
    const reply2 = try DoorMachine.call(node, door, push2, 1000);
    node.log.info("traced push: state={s}", .{@tagName(reply2.state)});
    if (!DoorMachine.cast(node, door, Door.Msg{ .nudge = 3 })) return error.CastFailed;
    // A call acts as a mailbox barrier for the earlier cast.
    const after_cast = try DoorMachine.call(node, door, status_req, 1000);
    node.log.info("traced nudge: state={s} ticks={d}", .{ @tagName(after_cast.state), after_cast.ticks });

    const events = try sys.getLog(node, door, 1000, arena);
    node.log.info("door trace: {d} entries", .{events.len});
    for (events) |e| {
        node.log.info("  #{d} {s} from={f} ref={d} detail={s}", .{ e.seq, e.kind, e.from, e.ref, e.detail });
    }
    try sys.trace(node, door, false, 1000);
    const after_off = try sys.getStatus(node, door, 1000, arena);
    const empty_log = try sys.getLog(node, door, 1000, arena);
    node.log.info("trace disabled: tracing={} entries={d}", .{ after_off.tracing, empty_log.len });

    // ---- suspend / resume: control works, normal mailbox queues -----------
    try sys.@"suspend"(node, counter, 1000);
    const sus_status = try sys.getStatus(node, counter, 1000, arena);
    node.log.info("counter suspended={} state={s}", .{ sus_status.suspended, sus_status.state });
    const bump: Counter.Msg = .{ .bump = 5 };
    if (!runtime.send(counter, bump)) return error.SendFailed;
    sleepMs(io, 20);
    const queued = try sys.getStatus(node, counter, 1000, arena);
    const frozen = try sys.getState(node, counter, Counter.State, 1000, arena);
    node.log.info("while suspended: get_state still works (n={d}), mailbox_len={d}", .{
        frozen.n, queued.mailbox_len,
    });
    try sys.@"resume"(node, counter, 1000);
    var n = frozen.n;
    var tries: usize = 0;
    while (n == frozen.n and tries < 500) : (tries += 1) {
        sleepMs(io, 1);
        const cur = try sys.getState(node, counter, Counter.State, 1000, arena);
        n = cur.n;
    }
    node.log.info("after resume: queued cast applied, n={d}", .{n});
    const resumed = try sys.getStatus(node, counter, 1000, arena);
    node.log.info("counter resumed={} mailbox_len={d}", .{ !resumed.suspended, resumed.mailbox_len });

    node.stop(counter, ExitReason.shutdown);
    _ = runtime.waitDead(node, counter, 1000);
    node.stop(door, ExitReason.shutdown);
    _ = runtime.waitDead(node, door, 1000);
    node.log.info("tour 08 done", .{});
}
