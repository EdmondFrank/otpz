const std = @import("std");
const otp = @import("otpz");

const runtime = otp.runtime;
const gen_server = otp.gen_server;
const gen_statem = otp.gen_statem;
const Node = runtime.Node;
const Pid = otp.Pid;
const ExitReason = otp.ExitReason;

// ---------------------------------------------------------------------------
// Shared test server: a counter
// ---------------------------------------------------------------------------

const Counter = struct {
    pub const State = struct { n: i64 = 0 };
    pub const Args = struct { start: i64 = 0 };
    pub const Request = union(enum) { add: i64, get, crash };
    pub const Msg = union(enum) { reset, add_async: i64 };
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
            .crash => return error.Boom,
        }
    }

    pub fn handle_cast(state: *State, ctx: *gen_server.Context, msg: Msg) !gen_server.CastAction {
        _ = ctx;
        switch (msg) {
            .reset => state.n = 0,
            .add_async => |d| state.n += d,
        }
        return .ok;
    }

    pub fn terminate(state: *State, reason: ExitReason) void {
        _ = state;
        _ = reason;
    }
};

const CounterSrv = gen_server.Server(Counter);

fn makeTestNode(alloc: std.mem.Allocator, name: []const u8) !*Node {
    return Node.init(alloc, std.testing.io, name, .{ .log_sink = .none, .log_level = .debug });
}

fn sleepMs(ms: u64) void {
    std.Io.sleep(std.testing.io, .fromMilliseconds(@intCast(ms)), .awake) catch {};
}

fn waitDead(node: *Node, pid: Pid) void {
    var i: usize = 0;
    while (node.isAlive(pid) and i < 2000) : (i += 1) sleepMs(1);
}

test "gen_server: start, call, cast, stop, name release" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-call");
    defer node.deinit();

    const pid = try CounterSrv.start(node, .{ .start = 10 }, .{ .name = "counter" });
    try std.testing.expect(node.whereis("counter") != null);

    try std.testing.expectEqual(@as(i64, 15), try CounterSrv.call(node, pid, .{ .add = 5 }, 1000));
    try std.testing.expect(CounterSrv.cast(node, pid, .{ .add_async = 5 }));
    try std.testing.expectEqual(@as(i64, 20), try CounterSrv.call(node, pid, .get, 1000));

    // Duplicate names are rejected.
    try std.testing.expectError(error.NameTaken, CounterSrv.start(node, .{}, .{ .name = "counter" }));

    node.stop(pid, ExitReason.shutdown);
    waitDead(node, pid);
    try std.testing.expect(!node.isAlive(pid));
    try std.testing.expect(node.whereis("counter") == null);

    // A call to a dead pid reports NoProcess.
    try std.testing.expectError(error.NoProcess, CounterSrv.call(node, pid, .get, 1000));

    const s = node.snapshot();
    try std.testing.expect(s.spawned >= 1);
    try std.testing.expect(s.exited >= 1);
    try std.testing.expect(s.messages_sent >= 3);
}

const Watcher = struct {
    pub const State = struct {
        downs: u32 = 0,
        last_from: Pid = Pid.zero,
        last_kind: ExitReason.Kind = .normal,
        last_msg: []const u8 = "",
    };
    pub const Request = union(enum) { report };
    pub const Reply = struct { downs: u32, from: Pid, kind: ExitReason.Kind, msg: []const u8 };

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
            .report => return .{ .reply = .{ .downs = state.downs, .from = state.last_from, .kind = state.last_kind, .msg = state.last_msg } },
        }
    }
    pub fn handle_down(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, reason: ExitReason) !gen_server.CastAction {
        _ = ref;
        state.downs += 1;
        state.last_from = from;
        state.last_kind = reason.kind;
        // Duplicate into the long-lived allocator; previous copy is leaked in
        // tests unless freed; keep static reason names where possible.
        if (reason.msg.len > 0) {
            const copy = ctx.alloc().dupe(u8, reason.msg) catch "";
            state.last_msg = copy;
        }
        return .ok;
    }
    pub fn deinit(state: *State, alloc: std.mem.Allocator) void {
        if (state.last_msg.len > 0) alloc.free(state.last_msg);
    }
};

test "runtime: monitors deliver DOWN with pid, ref and reason" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-monitor");
    defer node.deinit();

    const WatcherSrv = gen_server.Server(Watcher);
    const w_pid = try WatcherSrv.start(node, {}, .{ .name = "watcher" });
    const target_pid = try CounterSrv.start(node, .{ .start = 1 }, .{ .name = "target" });

    const ref = node.monitor(w_pid, target_pid);
    try std.testing.expect(ref != 0);
    node.stop(target_pid, ExitReason.crash("boom"));
    waitDead(node, target_pid);

    // Poll the watcher state until the DOWN has been processed.
    var downs: u32 = 0;
    var i: usize = 0;
    while (i < 2000) : (i += 1) {
        const rep = try WatcherSrv.call(node, w_pid, .report, 1000);
        defer otp.edf.deinit(@TypeOf(rep), ta, rep);
        downs = rep.downs;
        if (downs > 0) {
            try std.testing.expectEqual(target_pid, rep.from);
            try std.testing.expectEqual(ExitReason.Kind.crash, rep.kind);
            try std.testing.expectEqualStrings("boom", rep.msg);
            break;
        }
        sleepMs(1);
    }
    try std.testing.expectEqual(@as(u32, 1), downs);
}

test "runtime: call timeout" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-timeout");
    defer node.deinit();

    const Slow = struct {
        pub const State = struct {};
        pub fn init(alloc: std.mem.Allocator, args: void) !State {
            _ = alloc;
            _ = args;
            return .{};
        }
        pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: void) !gen_server.CallAction(void) {
            _ = state;
            _ = ctx;
            _ = from;
            _ = ref;
            _ = req;
            // Never reply: under the cooperative scheduler a handler that
            // blocks the scheduler thread would starve the timeout itself.
            return .noreply;
        }
    };
    const SlowSrv = gen_server.Server(Slow);
    const pid = try SlowSrv.start(node, {}, .{});
    try std.testing.expectError(error.Timeout, SlowSrv.call(node, pid, {}, 20));
    node.stop(pid, ExitReason.shutdown);
    waitDead(node, pid);
    try std.testing.expect(node.snapshot().call_timeouts >= 1);
}

test "runtime: links propagate abnormal exits through trap_exit" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-link");
    defer node.deinit();

    const T = struct {
        pub const State = struct { exits: u32 = 0, last_kind: ExitReason.Kind = .normal };
        pub const Request = union(enum) { report, link: Pid };
        pub const Reply = struct { exits: u32, kind: ExitReason.Kind };
        pub fn init(alloc: std.mem.Allocator, args: void) !State {
            _ = alloc;
            _ = args;
            return .{};
        }
        pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
            _ = from;
            _ = ref;
            switch (req) {
                .report => return .{ .reply = .{ .exits = state.exits, .kind = state.last_kind } },
                .link => |other| {
                    ctx.link(other);
                    return .{ .reply = .{ .exits = state.exits, .kind = state.last_kind } };
                },
            }
        }
        pub fn handle_exit(state: *State, ctx: *gen_server.Context, from: Pid, reason: ExitReason) !gen_server.CastAction {
            _ = ctx;
            _ = from;
            state.exits += 1;
            state.last_kind = reason.kind;
            return .ok;
        }
    };
    const TrapSrv = gen_server.Server(T);
    const trap_pid = try TrapSrv.start(node, {}, .{ .trap_exit = true, .name = "trapper" });
    const target = try CounterSrv.start(node, .{ .start = 0 }, .{ .name = "linked" });

    _ = try TrapSrv.call(node, trap_pid, .{ .link = target }, 1000);
    node.stop(target, ExitReason.crash("kaboom"));
    waitDead(node, target);

    // Give the exit a moment, then read state.
    var i: usize = 0;
    while (i < 2000) : (i += 1) {
        const rep = try TrapSrv.call(node, trap_pid, .report, 1000);
        if (rep.exits > 0) {
            try std.testing.expectEqual(ExitReason.Kind.crash, rep.kind);
            break;
        }
        sleepMs(1);
        if (i == 1999) return error.TestUnexpectedResult;
    }
}

// ---------------------------------------------------------------------------
// Supervisor tests
// ---------------------------------------------------------------------------

const supervisor = otp.supervisor;

fn findChild(infos: []const supervisor.ChildInfo, id: []const u8) ?supervisor.ChildInfo {
    for (infos) |c| {
        if (std.mem.eql(u8, c.id, id)) return c;
    }
    return null;
}

fn waitChildPid(node: *Node, sup: Pid, id: []const u8, not_pid: ?Pid) ?Pid {
    _ = node;
    var i: usize = 0;
    while (i < 3000) : (i += 1) {
        const infos = supervisor.whichChildren(sup, std.heap.page_allocator, 1000) catch {
            sleepMs(1);
            continue;
        };
        defer std.heap.page_allocator.free(infos);
        // Only the struct list is allocated (ids are decoded copies); free properly:
        if (findChild(infos, id)) |c| {
            if (c.pid) |p| {
                if (not_pid == null or !p.eql(not_pid.?)) {
                    // free id copies
                    for (infos) |inf| std.heap.page_allocator.free(inf.id);
                    return p;
                }
            }
        }
        for (infos) |inf| std.heap.page_allocator.free(inf.id);
        sleepMs(1);
    }
    return null;
}

fn childInfos(sup: Pid) ![]supervisor.ChildInfo {
    const list = try supervisor.whichChildren(sup, std.heap.page_allocator, 1000);
    return list;
}

fn freeChildInfos(list: []supervisor.ChildInfo) void {
    for (list) |c| std.heap.page_allocator.free(c.id);
    std.heap.page_allocator.free(list);
}

fn childPidNow(sup: Pid, id: []const u8) ?Pid {
    const infos = childInfos(sup) catch return null;
    defer freeChildInfos(infos);
    if (findChild(infos, id)) |c| return c.pid;
    return null;
}

const SlowWorker = struct {
    pub const Shared = struct {
        started: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    };
    pub const Args = struct { shared: *Shared };
    pub const State = struct { shared: *Shared };
    pub const Request = union(enum) { ping };
    pub const Reply = void;
    pub const Msg = struct { work_ms: u64 };

    pub fn init(alloc: std.mem.Allocator, args: Args) !State {
        _ = alloc;
        return .{ .shared = args.shared };
    }

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        _ = .{ state, ctx, from, ref, req };
        return .{ .reply = {} };
    }

    pub fn handle_cast(state: *State, ctx: *gen_server.Context, msg: Msg) !gen_server.CastAction {
        if (msg.work_ms > 0) {
            state.shared.started.store(true, .release);
            const deadline = std.Io.Timestamp.now(ctx.node.io, .awake).nanoseconds + @as(i96, @intCast(msg.work_ms)) * std.time.ns_per_ms;
            while (std.Io.Timestamp.now(ctx.node.io, .awake).nanoseconds < deadline) {
                runtime.yield(ctx.node);
            }
        }
        return .ok;
    }
};
const SlowWorkerSrv = gen_server.Server(SlowWorker);

test "supervisor: one_for_one restarts only the crashed child" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-sup-ofo");
    defer node.deinit();

    const a1 = Counter.Args{ .start = 1 };
    const a2 = Counter.Args{ .start = 2 };
    var c1 = supervisor.ChildSpec.worker(Counter, &a1);
    c1.id = "c1";
    var c2 = supervisor.ChildSpec.worker(Counter, &a2);
    c2.id = "c2";
    const children = [_]supervisor.ChildSpec{ c1, c2 };
    const spec = supervisor.Spec{ .strategy = .one_for_one, .children = &children };
    const sup = try supervisor.Sup.start(node, spec, .{ .name = "sup" });

    const infos = try childInfos(sup);
    defer freeChildInfos(infos);
    const p1 = findChild(infos, "c1").?.pid.?;
    const p2 = findChild(infos, "c2").?.pid.?;

    // Crash c1 via a synchronous call (the handler errors).
    _ = CounterSrv.call(node, p1, .crash, 1000) catch {};
    waitDead(node, p1);
    const p1_new = waitChildPid(node, sup, "c1", p1) orelse return error.TestUnexpectedResult;
    try std.testing.expect(!p1_new.eql(p1));

    // c2 was not touched.
    const infos2 = try childInfos(sup);
    defer freeChildInfos(infos2);
    try std.testing.expect(findChild(infos2, "c2").?.pid.?.eql(p2));
    try std.testing.expectEqual(@as(i64, 2), try CounterSrv.call(node, p2, .get, 1000));
    // The restarted c1 starts fresh from its args.
    try std.testing.expectEqual(@as(i64, 1), try CounterSrv.call(node, p1_new, .get, 1000));

    node.stop(sup, ExitReason.shutdown);
    waitDead(node, sup);
    waitDead(node, p1_new);
    waitDead(node, p2);
}

test "supervisor: one_for_all restarts every child" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-sup-afo");
    defer node.deinit();

    const a1 = Counter.Args{ .start = 1 };
    const a2 = Counter.Args{ .start = 2 };
    var c1 = supervisor.ChildSpec.worker(Counter, &a1);
    c1.id = "c1";
    var c2 = supervisor.ChildSpec.worker(Counter, &a2);
    c2.id = "c2";
    const children = [_]supervisor.ChildSpec{ c1, c2 };
    const spec = supervisor.Spec{ .strategy = .one_for_all, .children = &children };
    const sup = try supervisor.Sup.start(node, spec, .{});

    const infos = try childInfos(sup);
    defer freeChildInfos(infos);
    const p1 = findChild(infos, "c1").?.pid.?;
    const p2 = findChild(infos, "c2").?.pid.?;

    _ = CounterSrv.call(node, p1, .crash, 1000) catch {};
    waitDead(node, p1);
    waitDead(node, p2);

    const p1_new = waitChildPid(node, sup, "c1", p1) orelse return error.TestUnexpectedResult;
    const p2_new = waitChildPid(node, sup, "c2", p2) orelse return error.TestUnexpectedResult;
    try std.testing.expect(!p1_new.eql(p1));
    try std.testing.expect(!p2_new.eql(p2));

    node.stop(sup, ExitReason.shutdown);
    waitDead(node, sup);
    waitDead(node, p1_new);
    waitDead(node, p2_new);
}

test "supervisor: rest_for_one restarts the failed child and those after it" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-sup-rfo");
    defer node.deinit();

    const a1 = Counter.Args{ .start = 1 };
    const a2 = Counter.Args{ .start = 2 };
    const a3 = Counter.Args{ .start = 3 };
    var c1 = supervisor.ChildSpec.worker(Counter, &a1);
    c1.id = "c1";
    var c2 = supervisor.ChildSpec.worker(Counter, &a2);
    c2.id = "c2";
    var c3 = supervisor.ChildSpec.worker(Counter, &a3);
    c3.id = "c3";
    const children = [_]supervisor.ChildSpec{ c1, c2, c3 };
    const spec = supervisor.Spec{ .strategy = .rest_for_one, .children = &children };
    const sup = try supervisor.Sup.start(node, spec, .{ .name = "sup" });

    const infos = try childInfos(sup);
    defer freeChildInfos(infos);
    const p1 = findChild(infos, "c1").?.pid.?;
    const p2 = findChild(infos, "c2").?.pid.?;
    const p3 = findChild(infos, "c3").?.pid.?;

    // Crash the middle child: c1 survives, c2 and c3 restart.
    _ = CounterSrv.call(node, p2, .crash, 1000) catch {};
    waitDead(node, p2);
    waitDead(node, p3);

    const p2_new = waitChildPid(node, sup, "c2", p2) orelse return error.TestUnexpectedResult;
    const p3_new = waitChildPid(node, sup, "c3", p3) orelse return error.TestUnexpectedResult;
    try std.testing.expect(node.isAlive(p1));
    try std.testing.expect(!p2_new.eql(p2));
    try std.testing.expect(!p3_new.eql(p3));
    try std.testing.expectEqual(@as(i64, 1), try CounterSrv.call(node, p1, .get, 1000));

    node.stop(sup, ExitReason.shutdown);
    waitDead(node, sup);
    waitDead(node, p1);
    waitDead(node, p2_new);
    waitDead(node, p3_new);
}

test "supervisor: restart intensity exceeded stops supervisor and children" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-sup-intensity");
    defer node.deinit();

    const a1 = Counter.Args{ .start = 1 };
    var c1 = supervisor.ChildSpec.worker(Counter, &a1);
    c1.id = "c1";
    const children = [_]supervisor.ChildSpec{c1};
    const spec = supervisor.Spec{ .strategy = .one_for_one, .max_restarts = 2, .max_seconds = 5, .children = &children };
    const sup = try supervisor.Sup.start(node, spec, .{});

    var cur = (try childInfos(sup))[0].pid.?;
    var round: usize = 0;
    while (round < 3) : (round += 1) {
        _ = CounterSrv.call(node, cur, .crash, 1000) catch {};
        waitDead(node, cur);
        if (round < 2) {
            cur = waitChildPid(node, sup, "c1", cur) orelse return error.TestUnexpectedResult;
        }
    }
    // Third failure in the window exceeds max_restarts=2 -> supervisor escalates.
    waitDead(node, sup);
    try std.testing.expect(!node.isAlive(sup));
    try std.testing.expect(!node.isAlive(cur));
}

test "supervisor: temporary is not restarted, transient restarts on crash only" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-sup-restart-types");
    defer node.deinit();

    const a1 = Counter.Args{ .start = 1 };
    var temp = supervisor.ChildSpec.worker(Counter, &a1);
    temp.id = "temp";
    temp.restart = .temporary;
    var trans = supervisor.ChildSpec.worker(Counter, &a1);
    trans.id = "trans";
    trans.restart = .transient;
    const children = [_]supervisor.ChildSpec{ temp, trans };
    const spec = supervisor.Spec{ .strategy = .one_for_one, .children = &children };
    const sup = try supervisor.Sup.start(node, spec, .{});

    const infos = try childInfos(sup);
    defer freeChildInfos(infos);
    const p_temp = findChild(infos, "temp").?.pid.?;
    const p_trans = findChild(infos, "trans").?.pid.?;

    // Temporary child crashes -> stays dead.
    _ = CounterSrv.call(node, p_temp, .crash, 1000) catch {};
    waitDead(node, p_temp);
    sleepMs(30);
    const infos2 = try childInfos(sup);
    defer freeChildInfos(infos2);
    try std.testing.expect(findChild(infos2, "temp").?.pid == null);

    // Normal shutdown of a transient child -> not restarted.
    node.stop(p_trans, ExitReason.shutdown);
    waitDead(node, p_trans);
    sleepMs(30);
    try std.testing.expect(!node.isAlive(p_trans));

    node.stop(sup, ExitReason.shutdown);
    waitDead(node, sup);
}

test "supervisor: temporary stays, transient crashes restart, simple_one_for_one dynamics" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-sup-sofo");
    defer node.deinit();

    // transient restarts on crash
    {
        const a1 = Counter.Args{ .start = 7 };
        var trans = supervisor.ChildSpec.worker(Counter, &a1);
        trans.id = "trans";
        trans.restart = .transient;
        const children = [_]supervisor.ChildSpec{trans};
        const spec = supervisor.Spec{ .strategy = .one_for_one, .children = &children };
        const sup = try supervisor.Sup.start(node, spec, .{ .name = "sup_trans" });
        const p0 = findChild(try childInfos(sup), "trans").?.pid.?;
        _ = CounterSrv.call(node, p0, .crash, 1000) catch {};
        waitDead(node, p0);
        const p1 = waitChildPid(node, sup, "trans", p0) orelse return error.TestUnexpectedResult;
        try std.testing.expect(!p1.eql(p0));
        node.stop(sup, ExitReason.shutdown);
        waitDead(node, sup);
        waitDead(node, p1);
    }

    // simple_one_for_one
    {
        const a1 = Counter.Args{ .start = 0 };
        var tpl = supervisor.ChildSpec.worker(Counter, &a1);
        tpl.id = "dynamic";
        const children = [_]supervisor.ChildSpec{tpl};
        const spec = supervisor.Spec{ .strategy = .simple_one_for_one, .children = &children };
        const sup = try supervisor.Sup.start(node, spec, .{});
        const d1 = try supervisor.startChild(node, sup, 1000);
        const d2 = try supervisor.startChild(node, sup, 1000);
        try std.testing.expect(!d1.eql(d2));
        try std.testing.expectEqual(@as(i64, 0), try CounterSrv.call(node, d1, .get, 1000));

        const counts = try supervisor.countChildren(sup, 1000);
        try std.testing.expectEqual(@as(u32, 2), counts.specs);
        try std.testing.expectEqual(@as(u32, 2), counts.active);

        // Crash d1 -> replaced by a new instance.
        _ = CounterSrv.call(node, d1, .crash, 1000) catch {};
        waitDead(node, d1);
        const d1_new = waitChildPid(node, sup, "dynamic", d1) orelse return error.TestUnexpectedResult;
        try std.testing.expect(!d1_new.eql(d1));

        try supervisor.terminateChild(sup, d2, 1000);
        waitDead(node, d2);
        const counts2 = try supervisor.countChildren(sup, 1000);
        try std.testing.expectEqual(@as(u32, 1), counts2.active);

        node.stop(sup, ExitReason.shutdown);
        waitDead(node, sup);
        waitDead(node, d1_new);
    }
}

test "supervisor: dynamic child add/terminate/restart/delete (one_for_one)" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-sup-dynamic");
    defer node.deinit();

    var static_args = Counter.Args{ .start = 1 };
    var c1 = supervisor.ChildSpec.worker(Counter, &static_args);
    c1.id = "static";
    const children = [_]supervisor.ChildSpec{c1};
    const spec = supervisor.Spec{ .strategy = .one_for_one, .children = &children };
    const sup = try supervisor.Sup.start(node, spec, .{ .name = "sup_dyn" });

    var dyn_args = Counter.Args{ .start = 5 };
    var dyn_spec = supervisor.ChildSpec.worker(Counter, &dyn_args);
    dyn_spec.id = "dyn";
    dyn_spec.shutdown_ms = 50;

    const d1 = try supervisor.startDynamicChild(node, sup, dyn_spec, 1000);
    try std.testing.expectEqual(@as(i64, 5), try CounterSrv.call(node, d1, .get, 1000));

    const infos = try childInfos(sup);
    defer freeChildInfos(infos);
    const dinfo = findChild(infos, "dyn").?;
    try std.testing.expect(dinfo.dynamic);
    try std.testing.expect(!dinfo.significant);
    try std.testing.expectEqual(@as(u64, 50), dinfo.shutdown_ms);
    try std.testing.expectEqual(d1, dinfo.pid.?);

    const counts = try supervisor.countChildren(sup, 1000);
    try std.testing.expectEqual(@as(u32, 2), counts.specs);
    try std.testing.expectEqual(@as(u32, 2), counts.active);

    // Duplicate ids (dynamic or static) are rejected.
    try std.testing.expectError(error.AlreadyPresent, supervisor.startDynamicChild(node, sup, dyn_spec, 1000));
    var dup_args = Counter.Args{ .start = 9 };
    var dup_spec = supervisor.ChildSpec.worker(Counter, &dup_args);
    dup_spec.id = "static";
    try std.testing.expectError(error.AlreadyPresent, supervisor.startDynamicChild(node, sup, dup_spec, 1000));

    // Synchronous terminate: child is dead before the call returns.
    try supervisor.terminateChildById(node, sup, "dyn", 1000);
    try std.testing.expect(!node.isAlive(d1));
    const infos2 = try childInfos(sup);
    defer freeChildInfos(infos2);
    const dinfo2 = findChild(infos2, "dyn").?;
    try std.testing.expect(dinfo2.pid == null);
    try std.testing.expect(!dinfo2.active);
    try std.testing.expectError(error.NotFound, supervisor.terminateChildById(node, sup, "dyn", 1000));

    const d2 = try supervisor.restartChild(node, sup, "dyn", 1000);
    try std.testing.expect(!d2.eql(d1));
    try std.testing.expectEqual(@as(i64, 5), try CounterSrv.call(node, d2, .get, 1000));
    try std.testing.expectError(error.Running, supervisor.restartChild(node, sup, "dyn", 1000));
    try std.testing.expectError(error.Running, supervisor.deleteChild(node, sup, "dyn", 1000));

    try supervisor.terminateChildById(node, sup, "dyn", 1000);
    try std.testing.expect(!node.isAlive(d2));
    try supervisor.deleteChild(node, sup, "dyn", 1000);
    try std.testing.expectError(error.NotFound, supervisor.deleteChild(node, sup, "dyn", 1000));
    try std.testing.expectError(error.NotFound, supervisor.restartChild(node, sup, "dyn", 1000));

    // Static specs can also be terminated and deleted.
    try supervisor.terminateChildById(node, sup, "static", 1000);
    try supervisor.deleteChild(node, sup, "static", 1000);
    const counts2 = try supervisor.countChildren(sup, 1000);
    try std.testing.expectEqual(@as(u32, 0), counts2.specs);
    try std.testing.expectEqual(@as(u32, 0), counts2.active);

    node.stop(sup, ExitReason.shutdown);
    waitDead(node, sup);
}

test "supervisor: dynamic by-id API rejects simple_one_for_one" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-sup-dyn-sofo");
    defer node.deinit();

    var a = Counter.Args{ .start = 0 };
    var tpl = supervisor.ChildSpec.worker(Counter, &a);
    tpl.id = "tpl";
    const children = [_]supervisor.ChildSpec{tpl};
    const spec = supervisor.Spec{ .strategy = .simple_one_for_one, .children = &children };
    const sup = try supervisor.Sup.start(node, spec, .{});

    var da = Counter.Args{ .start = 3 };
    var ds = supervisor.ChildSpec.worker(Counter, &da);
    ds.id = "dyn";
    try std.testing.expectError(error.NotSupported, supervisor.startDynamicChild(node, sup, ds, 1000));
    const d = try supervisor.startChild(node, sup, 1000);
    try std.testing.expectError(error.NotSupported, supervisor.terminateChildById(node, sup, "tpl", 1000));
    try std.testing.expectError(error.NotSupported, supervisor.restartChild(node, sup, "tpl", 1000));
    try std.testing.expectError(error.NotSupported, supervisor.deleteChild(node, sup, "tpl", 1000));
    try supervisor.terminateChild(sup, d, 1000);
    try std.testing.expect(!node.isAlive(d));

    node.stop(sup, ExitReason.shutdown);
    waitDead(node, sup);
}

test "supervisor: dynamic children respect one_for_all and rest_for_one" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-sup-dyn-strategies");
    defer node.deinit();

    // one_for_all: static + dynamic; crashing dynamic restarts both.
    {
        var a1 = Counter.Args{ .start = 1 };
        var c1 = supervisor.ChildSpec.worker(Counter, &a1);
        c1.id = "s1";
        const children = [_]supervisor.ChildSpec{c1};
        const spec = supervisor.Spec{ .strategy = .one_for_all, .children = &children };
        const sup = try supervisor.Sup.start(node, spec, .{ .name = "sup_afa" });

        var a2 = Counter.Args{ .start = 2 };
        var dspec = supervisor.ChildSpec.worker(Counter, &a2);
        dspec.id = "d1";
        const d1 = try supervisor.startDynamicChild(node, sup, dspec, 1000);
        const s1 = childPidNow(sup, "s1").?;

        _ = CounterSrv.call(node, d1, .crash, 1000) catch {};
        waitDead(node, d1);
        const d1_new = waitChildPid(node, sup, "d1", d1) orelse return error.TestUnexpectedResult;
        const s1_new = waitChildPid(node, sup, "s1", s1) orelse return error.TestUnexpectedResult;
        try std.testing.expect(!d1_new.eql(d1));
        try std.testing.expect(!s1_new.eql(s1));

        // A paused dynamic child is not restarted when a sibling fails.
        try supervisor.terminateChildById(node, sup, "d1", 1000);
        _ = CounterSrv.call(node, s1_new, .crash, 1000) catch {};
        waitDead(node, s1_new);
        const s1_new2 = waitChildPid(node, sup, "s1", s1_new) orelse return error.TestUnexpectedResult;
        try std.testing.expect(!s1_new2.eql(s1_new));
        sleepMs(20);
        try std.testing.expect(childPidNow(sup, "d1") == null);

        node.stop(sup, ExitReason.shutdown);
        waitDead(node, sup);
        waitDead(node, s1_new2);
    }

    // rest_for_one: dynamic child is last, so crashing it restarts only it;
    // crashing the first static child restarts everything after it.
    {
        var a1 = Counter.Args{ .start = 1 };
        var c1 = supervisor.ChildSpec.worker(Counter, &a1);
        c1.id = "s1";
        var a2 = Counter.Args{ .start = 2 };
        var c2 = supervisor.ChildSpec.worker(Counter, &a2);
        c2.id = "s2";
        const children = [_]supervisor.ChildSpec{ c1, c2 };
        const spec = supervisor.Spec{ .strategy = .rest_for_one, .children = &children };
        const sup = try supervisor.Sup.start(node, spec, .{ .name = "sup_rfo" });

        var a3 = Counter.Args{ .start = 3 };
        var dspec = supervisor.ChildSpec.worker(Counter, &a3);
        dspec.id = "d1";
        const d1 = try supervisor.startDynamicChild(node, sup, dspec, 1000);
        const s1 = childPidNow(sup, "s1").?;
        const s2 = childPidNow(sup, "s2").?;

        _ = CounterSrv.call(node, d1, .crash, 1000) catch {};
        waitDead(node, d1);
        const d1_new = waitChildPid(node, sup, "d1", d1) orelse return error.TestUnexpectedResult;
        try std.testing.expect(!d1_new.eql(d1));
        try std.testing.expect(node.isAlive(s1));
        try std.testing.expect(node.isAlive(s2));

        _ = CounterSrv.call(node, s1, .crash, 1000) catch {};
        waitDead(node, s1);
        const s1_new = waitChildPid(node, sup, "s1", s1) orelse return error.TestUnexpectedResult;
        const s2_new = waitChildPid(node, sup, "s2", s2) orelse return error.TestUnexpectedResult;
        const d1_new2 = waitChildPid(node, sup, "d1", d1_new) orelse return error.TestUnexpectedResult;
        try std.testing.expect(!s1_new.eql(s1));
        try std.testing.expect(!s2_new.eql(s2));
        try std.testing.expect(!d1_new2.eql(d1_new));

        node.stop(sup, ExitReason.shutdown);
        waitDead(node, sup);
        waitDead(node, s1_new);
        waitDead(node, s2_new);
        waitDead(node, d1_new2);
    }
}

test "supervisor: enforced shutdown waits shutdown_ms then kills unresponsive child" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-sup-shutdown-kill");
    defer node.deinit();

    var shared = SlowWorker.Shared{};
    var args = SlowWorker.Args{ .shared = &shared };
    var c = supervisor.ChildSpec.worker(SlowWorker, &args);
    c.id = "slow";
    c.shutdown_ms = 5;
    const children = [_]supervisor.ChildSpec{c};
    const spec = supervisor.Spec{ .strategy = .one_for_one, .children = &children };
    const sup = try supervisor.Sup.start(node, spec, .{ .name = "sup_kill" });
    const p = childPidNow(sup, "slow").?;

    try std.testing.expect(SlowWorkerSrv.cast(node, p, .{ .work_ms = 80 }));
    var spins: usize = 0;
    while (!shared.started.load(.acquire) and spins < 2000) : (spins += 1) sleepMs(1);
    try std.testing.expect(shared.started.load(.acquire));

    const t0 = std.Io.Timestamp.now(node.io, .awake).nanoseconds;
    try supervisor.terminateChildById(node, sup, "slow", 3000);
    const elapsed_ms: i64 = @intCast(@divTrunc(std.Io.Timestamp.now(node.io, .awake).nanoseconds - t0, 1_000_000));
    // The worker was inside a cooperative callback longer than shutdown_ms,
    // so the supervisor waited the timeout and then killed it.
    try std.testing.expect(!node.isAlive(p));
    try std.testing.expect(elapsed_ms >= 5);
    try std.testing.expect(elapsed_ms < 2000);

    node.stop(sup, ExitReason.shutdown);
    waitDead(node, sup);
}

fn waitWatchKind(node: *Node, watcher_pid: Pid, target: Pid, expected_downs: u32) !?ExitReason.Kind {
    const WatcherSrv = gen_server.Server(Watcher);
    var i: usize = 0;
    while (i < 2000) : (i += 1) {
        const rep = WatcherSrv.call(node, watcher_pid, .report, 1000) catch {
            sleepMs(1);
            continue;
        };
        defer otp.edf.deinit(Watcher.Reply, std.testing.allocator, rep);
        if (rep.downs >= expected_downs) {
            if (!rep.from.eql(target)) return null;
            return rep.kind;
        }
        sleepMs(1);
    }
    return null;
}

test "supervisor: auto_shutdown any_significant and all_significant" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-sup-autoshutdown");
    defer node.deinit();
    const WatcherSrv = gen_server.Server(Watcher);

    // any_significant: restarted significant child keeps supervisor alive;
    // terminating it stops the supervisor with reason shutdown.
    {
        const watcher = try WatcherSrv.start(node, {}, .{});
        var a1 = Counter.Args{ .start = 1 };
        var sig = supervisor.ChildSpec.worker(Counter, &a1);
        sig.id = "sig";
        sig.significant = true;
        var a2 = Counter.Args{ .start = 2 };
        var other = supervisor.ChildSpec.worker(Counter, &a2);
        other.id = "other";
        const children = [_]supervisor.ChildSpec{ sig, other };
        const spec = supervisor.Spec{
            .strategy = .one_for_one,
            .auto_shutdown = .any_significant,
            .children = &children,
        };
        const sup = try supervisor.Sup.start(node, spec, .{ .name = "sup_any" });
        _ = node.monitor(watcher, sup);
        const sig_pid = childPidNow(sup, "sig").?;
        const other_pid = childPidNow(sup, "other").?;

        _ = CounterSrv.call(node, sig_pid, .crash, 1000) catch {};
        waitDead(node, sig_pid);
        const sig_new = waitChildPid(node, sup, "sig", sig_pid) orelse return error.TestUnexpectedResult;
        sleepMs(20);
        try std.testing.expect(node.isAlive(sup));
        try std.testing.expect(node.isAlive(sig_new));

        try supervisor.terminateChildById(node, sup, "sig", 1000);
        waitDead(node, sup);
        try std.testing.expect(!node.isAlive(sup));
        try std.testing.expect(!node.isAlive(other_pid));
        try std.testing.expectEqual(ExitReason.Kind.shutdown, (try waitWatchKind(node, watcher, sup, 1)) orelse return error.TestUnexpectedResult);
        node.stop(watcher, ExitReason.shutdown);
        waitDead(node, watcher);
    }

    // all_significant: shutdown only after the last live significant child
    // terminates without being restarted.
    {
        const watcher = try WatcherSrv.start(node, {}, .{});
        var a1 = Counter.Args{ .start = 1 };
        var sig1 = supervisor.ChildSpec.worker(Counter, &a1);
        sig1.id = "sig1";
        sig1.significant = true;
        var a2 = Counter.Args{ .start = 2 };
        var sig2 = supervisor.ChildSpec.worker(Counter, &a2);
        sig2.id = "sig2";
        sig2.significant = true;
        var a3 = Counter.Args{ .start = 3 };
        var other = supervisor.ChildSpec.worker(Counter, &a3);
        other.id = "other";
        const children = [_]supervisor.ChildSpec{ sig1, sig2, other };
        const spec = supervisor.Spec{
            .strategy = .one_for_one,
            .auto_shutdown = .all_significant,
            .children = &children,
        };
        const sup = try supervisor.Sup.start(node, spec, .{ .name = "sup_all" });
        _ = node.monitor(watcher, sup);
        const sig1_pid = childPidNow(sup, "sig1").?;
        const sig2_pid = childPidNow(sup, "sig2").?;
        const other_pid = childPidNow(sup, "other").?;

        // Restarted significant child does not shut down the supervisor.
        _ = CounterSrv.call(node, sig1_pid, .crash, 1000) catch {};
        waitDead(node, sig1_pid);
        _ = waitChildPid(node, sup, "sig1", sig1_pid) orelse return error.TestUnexpectedResult;
        sleepMs(20);
        try std.testing.expect(node.isAlive(sup));

        // Terminating one significant child leaves the other alive.
        try supervisor.terminateChildById(node, sup, "sig1", 1000);
        sleepMs(20);
        try std.testing.expect(node.isAlive(sup));
        try std.testing.expect(node.isAlive(sig2_pid));

        // Terminating the last live significant child shuts the supervisor down.
        try supervisor.terminateChildById(node, sup, "sig2", 1000);
        waitDead(node, sup);
        try std.testing.expect(!node.isAlive(sup));
        try std.testing.expect(!node.isAlive(other_pid));
        try std.testing.expectEqual(ExitReason.Kind.shutdown, (try waitWatchKind(node, watcher, sup, 1)) orelse return error.TestUnexpectedResult);
        node.stop(watcher, ExitReason.shutdown);
        waitDead(node, watcher);
    }

    // A significant child that crashes and is not restarted triggers shutdown
    // with reason `shutdown` (not restart-intensity).
    {
        const watcher = try WatcherSrv.start(node, {}, .{});
        var a1 = Counter.Args{ .start = 1 };
        var sig = supervisor.ChildSpec.worker(Counter, &a1);
        sig.id = "sig_tmp";
        sig.significant = true;
        sig.restart = .temporary;
        var a2 = Counter.Args{ .start = 2 };
        var other = supervisor.ChildSpec.worker(Counter, &a2);
        other.id = "other_tmp";
        const children = [_]supervisor.ChildSpec{ sig, other };
        const spec = supervisor.Spec{
            .strategy = .one_for_one,
            .auto_shutdown = .any_significant,
            .children = &children,
        };
        const sup = try supervisor.Sup.start(node, spec, .{ .name = "sup_crash" });
        _ = node.monitor(watcher, sup);
        const sig_pid = childPidNow(sup, "sig_tmp").?;
        const other_pid = childPidNow(sup, "other_tmp").?;

        _ = CounterSrv.call(node, sig_pid, .crash, 1000) catch {};
        waitDead(node, sig_pid);
        waitDead(node, sup);
        try std.testing.expect(!node.isAlive(sup));
        try std.testing.expect(!node.isAlive(other_pid));
        try std.testing.expectEqual(ExitReason.Kind.shutdown, (try waitWatchKind(node, watcher, sup, 1)) orelse return error.TestUnexpectedResult);
        node.stop(watcher, ExitReason.shutdown);
        waitDead(node, watcher);
    }
}

// ---------------------------------------------------------------------------
// Application tests
// ---------------------------------------------------------------------------

const application = otp.application;

fn freeAppInfos(alloc: std.mem.Allocator, apps: []application.AppInfo) void {
    for (apps) |ai| {
        alloc.free(ai.name);
        alloc.free(ai.description);
        alloc.free(ai.version);
        for (ai.included) |s| alloc.free(s);
        if (ai.included.len > 0) alloc.free(ai.included);
        if (ai.included_by) |s| alloc.free(s);
        for (ai.effective_env) |e| {
            alloc.free(e.key);
            alloc.free(e.value);
        }
        if (ai.effective_env.len > 0) alloc.free(ai.effective_env);
    }
    alloc.free(apps);
}

fn findEnv(entries: []const application.EnvEntry, key: []const u8) ?[]const u8 {
    for (entries) |e| {
        if (std.mem.eql(u8, e.key, key)) return e.value;
    }
    return null;
}

fn expectEvents(log: *const AppLog, expected: []const []const u8) !void {
    const got = log.items();
    try std.testing.expectEqual(expected.len, got.len);
    for (expected, 0..) |e, i| {
        try std.testing.expectEqualStrings(e, got[i]);
    }
}

const AppLog = struct {
    events: [64][]const u8 = undefined,
    len: usize = 0,
    top: ?Pid = null,
    top_alive_in_prep: bool = false,
    top_dead_in_stop: bool = false,
    state_value: i64 = 0,

    fn push(self: *AppLog, ev: []const u8) void {
        if (self.len < self.events.len) {
            self.events[self.len] = ev;
            self.len += 1;
        }
    }
    fn items(self: *const AppLog) []const []const u8 {
        return self.events[0..self.len];
    }
};

const PhaseArgs = struct {
    log: *AppLog,
    label: []const u8,
    fail: bool = false,
};

fn probePhaseRun(node: *Node, app: *const application.App, args: ?*const anyopaque) anyerror!void {
    _ = node;
    _ = app;
    const pa: *const PhaseArgs = @ptrCast(@alignCast(args.?));
    pa.log.push(pa.label);
    if (pa.fail) return error.PhaseFailed;
}

fn probeHookStart(node: *Node, app: *const application.App, ctx: ?*anyopaque) anyerror!application.StartResult {
    _ = app;
    const log: *AppLog = @ptrCast(@alignCast(ctx.?));
    log.push("start");
    const top = try CounterSrv.start(node, .{ .start = 7 }, .{});
    log.top = top;
    log.state_value = 7;
    return .{ .top = top, .state = @ptrCast(&log.state_value) };
}

fn probeHookPrepStop(node: *Node, app: *const application.App, state: ?*anyopaque, ctx: ?*anyopaque) anyerror!void {
    _ = app;
    const log: *AppLog = @ptrCast(@alignCast(ctx.?));
    log.push("prep_stop");
    if (state) |s| {
        const v: *i64 = @ptrCast(@alignCast(s));
        log.state_value = v.*;
    }
    if (log.top) |t| log.top_alive_in_prep = node.isAlive(t);
}

fn probeHookStop(node: *Node, app: *const application.App, state: ?*anyopaque, ctx: ?*anyopaque) anyerror!void {
    _ = app;
    const log: *AppLog = @ptrCast(@alignCast(ctx.?));
    log.push("stop");
    if (state) |s| {
        const v: *i64 = @ptrCast(@alignCast(s));
        log.state_value = v.*;
    }
    if (log.top) |t| log.top_dead_in_stop = !node.isAlive(t);
}

fn hookPrepStopName(node: *Node, app: *const application.App, state: ?*anyopaque, ctx: ?*anyopaque) anyerror!void {
    _ = node;
    _ = state;
    const log: *AppLog = @ptrCast(@alignCast(ctx.?));
    log.push(app.name);
}

const ShutdownCtx = struct {
    prep: AppLog = .{},
    stop: AppLog = .{},
};

fn shutdownPrep(node: *Node, app: *const application.App, state: ?*anyopaque, ctx: ?*anyopaque) anyerror!void {
    _ = node;
    _ = state;
    const c: *ShutdownCtx = @ptrCast(@alignCast(ctx.?));
    c.prep.push(app.name);
}

fn shutdownStop(node: *Node, app: *const application.App, state: ?*anyopaque, ctx: ?*anyopaque) anyerror!void {
    _ = node;
    _ = state;
    const c: *ShutdownCtx = @ptrCast(@alignCast(ctx.?));
    c.stop.push(app.name);
}

test "application: ensure_all_started, deps, env, stop" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-app");
    defer node.deinit();

    const a1 = Counter.Args{ .start = 100 };
    var child1 = supervisor.ChildSpec.worker(Counter, &a1);
    child1.id = "worker_c";
    const worker_children = [_]supervisor.ChildSpec{child1};
    const worker_app = application.App{
        .name = "worker_app",
        .description = "background worker",
        .version = "1.0.0",
        .start_type = .permanent,
        .env = &.{.{ .key = "WORKER_MODE", .value = "fast" }},
        .spec = .{ .strategy = .one_for_one, .children = &worker_children },
    };

    const a2 = Counter.Args{ .start = 200 };
    var child2 = supervisor.ChildSpec.worker(Counter, &a2);
    child2.id = "api_c";
    const api_children = [_]supervisor.ChildSpec{child2};
    const api_app = application.App{
        .name = "api_app",
        .version = "2.0.0",
        .start_type = .temporary,
        .deps = &.{"worker_app"},
        .spec = .{ .strategy = .one_for_one, .children = &api_children },
    };

    // api_app cannot start before its dependency exists.
    try std.testing.expectError(error.DependencyNotRunning, application.start(node, api_app));

    try application.ensureAllStarted(node, &.{ worker_app, api_app });
    try std.testing.expect(application.isRunning(node, "worker_app"));
    try std.testing.expect(application.isRunning(node, "api_app"));

    // Environment.
    const mode = application.getEnv(node, "WORKER_MODE", ta).?;
    defer ta.free(mode);
    try std.testing.expectEqualStrings("fast", mode);
    application.putEnv(node, "API_KEY", "xyz") catch return error.TestUnexpectedResult;
    const v = application.getEnv(node, "API_KEY", ta) orelse return error.TestUnexpectedResult;
    defer ta.free(v);
    try std.testing.expectEqualStrings("xyz", v);

    // which_applications
    const apps = try application.whichApplications(node, ta);
    defer freeAppInfos(ta, apps);
    try std.testing.expectEqual(@as(usize, 2), apps.len);

    // Child of worker_app works and is restarted by the app's supervisor.
    const winfo = application.info(node, "worker_app").?;
    const top = winfo.top.?;
    const infos = try childInfos(top);
    defer freeChildInfos(infos);
    const cp = findChild(infos, "worker_c").?.pid.?;
    try std.testing.expectEqual(@as(i64, 100), try CounterSrv.call(node, cp, .get, 1000));
    _ = CounterSrv.call(node, cp, .crash, 1000) catch {};
    waitDead(node, cp);
    const cp2 = waitChildPid(node, top, "worker_c", cp) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(i64, 100), try CounterSrv.call(node, cp2, .get, 1000));

    // Stop api_app then worker_app: children die and state returns to loaded.
    try application.stop(node, "api_app", 3000);
    try std.testing.expect(!application.isRunning(node, "api_app"));
    try std.testing.expect(application.isRunning(node, "worker_app"));
    try application.stop(node, "worker_app", 3000);
    try std.testing.expect(!application.isRunning(node, "worker_app"));
    waitDead(node, cp2);
    try std.testing.expect(!node.isAlive(cp2));
    try std.testing.expect(!node.shutting_down.load(.acquire));
}

test "application: permanent app death requests node shutdown" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-app-perm");
    defer node.deinit();

    const a1 = Counter.Args{ .start = 0 };
    var c1 = supervisor.ChildSpec.worker(Counter, &a1);
    c1.id = "c";
    const children = [_]supervisor.ChildSpec{c1};
    const perm_app = application.App{
        .name = "critical",
        .start_type = .permanent,
        .spec = .{ .strategy = .one_for_one, .children = &children },
    };
    try application.start(node, perm_app);
    const top = application.info(node, "critical").?.top.?;

    // Kill the top supervisor abnormally.
    node.stop(top, ExitReason.crash("top died"));
    waitDead(node, top);

    // The controller processes the DOWN asynchronously.
    var i: usize = 0;
    while (!node.shutting_down.load(.acquire) and i < 2000) : (i += 1) sleepMs(1);
    try std.testing.expect(node.shutting_down.load(.acquire));
}

// ---------------------------------------------------------------------------
// Distribution + hot code loading tests
// ---------------------------------------------------------------------------

const hotload = otp.hotload;

test "dist: connect, call/cast by name, error replies, bad cookie" {
    const ta = std.testing.allocator;
    const io = std.testing.io;
    const node_b = try Node.init(ta, io, "b@127.0.0.1:49151", .{ .cookie = "s3cret", .listen = "127.0.0.1:49151", .log_sink = .none });
    defer node_b.deinit();
    const node_a = try Node.init(ta, io, "a@127.0.0.1:49150", .{ .cookie = "s3cret", .listen = "127.0.0.1:49150", .log_sink = .none });
    defer node_a.deinit();

    _ = try CounterSrv.start(node_b, .{ .start = 5 }, .{ .name = "counter" });
    const rid = try node_a.dist.connect("127.0.0.1:49151");
    try std.testing.expectEqual(runtime.nodeId(node_b.name), rid);

    const add_req: Counter.Request = .{ .add = 3 };
    try std.testing.expectEqual(@as(i64, 8), try node_a.dist.callByName(rid, "counter", add_req, i64, 2000, ta));

    const cast_msg: Counter.Msg = .{ .add_async = 10 };
    try std.testing.expect(node_a.dist.sendByName(rid, "counter", .cast, cast_msg));
    const get_req: Counter.Request = .get;
    var v: i64 = 0;
    var i: usize = 0;
    while (i < 1000) : (i += 1) {
        v = try node_a.dist.callByName(rid, "counter", get_req, i64, 2000, ta);
        if (v == 18) break;
        sleepMs(1);
    }
    try std.testing.expectEqual(@as(i64, 18), v);

    try std.testing.expectError(error.NoProcess, node_a.dist.callByName(rid, "missing", get_req, i64, 2000, ta));

    const node_c = try Node.init(ta, io, "c@127.0.0.1:49152", .{ .cookie = "wrong", .listen = "127.0.0.1:49152", .log_sink = .none });
    defer node_c.deinit();
    try std.testing.expectError(error.HandshakeFailed, node_c.dist.connect("127.0.0.1:49151"));
}

const HotV1 = struct {
    pub const name = "hot_counter";
    pub const State = struct { n: i64 = 0 };
    pub const Args = struct { start: i64 = 0 };
    pub const Request = union(enum) { add: i64, get };
    pub const Reply = i64;
    pub fn init(alloc: std.mem.Allocator, args: Args) !State {
        _ = alloc;
        return .{ .n = args.start };
    }
    pub fn handle_call(state: *State, ctx: *hotload.Ctx, req: Request) !gen_server.CallAction(Reply) {
        _ = ctx;
        switch (req) {
            .add => |d| {
                state.n += d;
                return .{ .reply = state.n };
            },
            .get => return .{ .reply = state.n },
        }
    }
};

const HotV2 = struct {
    pub const name = "hot_counter";
    pub const State = struct { n: i64 = 0, bumped: i64 = 0 };
    pub const Args = struct { start: i64 = 0 };
    pub const Request = union(enum) { add: i64, get };
    pub const Reply = i64;
    pub fn init(alloc: std.mem.Allocator, args: Args) !State {
        _ = alloc;
        return .{ .n = args.start };
    }
    pub fn handle_call(state: *State, ctx: *hotload.Ctx, req: Request) !gen_server.CallAction(Reply) {
        _ = ctx;
        switch (req) {
            .add => |d| {
                state.n += d;
                state.bumped += d;
                return .{ .reply = state.n };
            },
            .get => return .{ .reply = state.n + state.bumped * 100 },
        }
    }
    pub fn migrate(alloc: std.mem.Allocator, old_vsn: u64, old_state: []const u8) !State {
        _ = old_vsn;
        const old = try otp.edf.decode(HotV1.State, alloc, old_state);
        defer otp.edf.deinit(HotV1.State, alloc, old);
        return .{ .n = old.n, .bumped = 1 };
    }
};

const hot_v1 = hotload.module(HotV1);
const hot_v2 = hotload.module(HotV2);

test "hotload: two-version modules, upgrade migrates state, purge" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-hotload");
    defer node.deinit();

    try hotload.load(node, hot_v1.name, 1, &hot_v1.vtable);
    const a1 = HotV1.Args{ .start = 5 };
    const pid_old = try hotload.start(node, hot_v1.name, a1, .{ .name = "hc_old" });
    const get_req: HotV1.Request = .get;
    const add_req: HotV1.Request = .{ .add = 2 };
    try std.testing.expectEqual(@as(i64, 5), try hotload.call(node, pid_old, get_req, i64, 1000, ta));

    try hotload.load(node, hot_v2.name, 2, &hot_v2.vtable);
    const pid_new = try hotload.start(node, hot_v2.name, a1, .{ .name = "hc_new" });
    try std.testing.expectEqual(@as(i64, 5), try hotload.call(node, pid_new, get_req, i64, 1000, ta));

    try std.testing.expectEqual(@as(usize, 1), try hotload.upgrade(node, hot_v2.name));
    // old proc migrated: n=5, bumped=1 -> 5 + 100 = 105
    try std.testing.expectEqual(@as(i64, 105), try hotload.call(node, pid_old, get_req, i64, 1000, ta));
    try std.testing.expectEqual(@as(i64, 7), try hotload.call(node, pid_old, add_req, i64, 1000, ta));
    try std.testing.expectEqual(@as(i64, 307), try hotload.call(node, pid_old, get_req, i64, 1000, ta));

    try std.testing.expectEqual(@as(usize, 1), hotload.purge(node, hot_v2.name));
    const mods = try hotload.whichModules(node, ta);
    defer {
        for (mods) |m| ta.free(m.name);
        ta.free(mods);
    }
    try std.testing.expectEqual(@as(usize, 1), mods.len);
    try std.testing.expectEqual(@as(u64, 2), mods[0].current_vsn);
    try std.testing.expectEqual(@as(u32, 2), mods[0].procs);
}
// ---------------------------------------------------------------------------
// EDF codec tests (ergo net/edf coverage)
// ---------------------------------------------------------------------------

const edf = otp.edf;

test "edf: primitive round-trips" {
    const ta = std.testing.allocator;

    {
        const b = try edf.encode(ta, true);
        defer ta.free(b);
        try std.testing.expect(try edf.decode(bool, ta, b));
    }
    {
        const b = try edf.encode(ta, @as(i64, -1234567890123));
        defer ta.free(b);
        try std.testing.expectEqual(@as(i64, -1234567890123), try edf.decode(i64, ta, b));
    }
    {
        const b = try edf.encode(ta, @as(u32, 4_000_000_000));
        defer ta.free(b);
        try std.testing.expectEqual(@as(u32, 4_000_000_000), try edf.decode(u32, ta, b));
    }
    {
        const b = try edf.encode(ta, @as(f64, -0.125));
        defer ta.free(b);
        try std.testing.expectEqual(@as(f64, -0.125), try edf.decode(f64, ta, b));
    }
    {
        const v: void = {};
        const b = try edf.encode(ta, v);
        defer ta.free(b);
        _ = try edf.decode(void, ta, b);
    }
    {
        const p = Pid{ .node = 7, .id = 1234567890123 };
        const b = try edf.encode(ta, p);
        defer ta.free(b);
        const got = try edf.decode(Pid, ta, b);
        try std.testing.expect(p.eql(got));
    }
    {
        const r: otp.Ref = 0xdead_beef_cafe;
        const b = try edf.encode(ta, r);
        defer ta.free(b);
        try std.testing.expectEqual(r, try edf.decode(otp.Ref, ta, b));
    }
    {
        const s: []const u8 = "héllo edf ☃";
        const b = try edf.encode(ta, s);
        defer ta.free(b);
        const got = try edf.decode([]const u8, ta, b);
        defer edf.deinit([]const u8, ta, got);
        try std.testing.expectEqualStrings(s, got);
    }
}

test "edf: Buffer reuses capacity and matches encode" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const ta = arena_state.allocator();

    var buf = edf.Buffer.init(ta);
    defer buf.deinit();

    const first = try buf.encode(@as([]const u8, "hello"));
    try std.testing.expectEqualSlices(u8, try edf.encode(ta, @as([]const u8, "hello")), first);
    try std.testing.expectEqual(first.len, buf.list.items.len);
    buf.reset();
    try std.testing.expectEqual(@as(usize, 0), buf.list.items.len);

    var big: [4096]u8 = undefined;
    @memset(&big, 'x');
    const encoded = try buf.encode(@as([]const u8, &big));
    try std.testing.expectEqual(@as(usize, 1 + 1 + 4 + 4096), encoded.len);
    try std.testing.expectEqual(@as(u8, edf.version), encoded[0]);
    try std.testing.expectEqual(@as(u8, @backingInt(edf.Tag.string)), encoded[1]);

    buf.reset();
    const again = try buf.encode(@as([]const u8, "hello"));
    try std.testing.expectEqualSlices(u8, try edf.encode(ta, @as([]const u8, "hello")), again);
    try std.testing.expect(buf.list.capacity >= 4096);
}

test "edf: nested structs, slices of strings, optionals and missing fields" {
    const ta = std.testing.allocator;

    const Inner = struct { name: []const u8, flags: [3]bool };
    const Outer = struct {
        id: u32,
        inner: Inner,
        tags: []const []const u8,
        opt: ?i64,
    };
    const orig = Outer{
        .id = 42,
        .inner = .{ .name = "inner", .flags = .{ true, false, true } },
        .tags = &.{ "a", "bc", "def" },
        .opt = null,
    };
    const bytes = try edf.encode(ta, orig);
    defer ta.free(bytes);
    const got = try edf.decode(Outer, ta, bytes);
    defer edf.deinit(Outer, ta, got);
    try std.testing.expectEqual(@as(u32, 42), got.id);
    try std.testing.expectEqualStrings("inner", got.inner.name);
    try std.testing.expect(got.inner.flags[0] and !got.inner.flags[1] and got.inner.flags[2]);
    try std.testing.expectEqual(@as(usize, 3), got.tags.len);
    try std.testing.expectEqualStrings("bc", got.tags[1]);
    try std.testing.expect(got.opt == null);

    // Optional field missing from the encoded map decodes as null.
    const Slim = struct { a: u32 };
    const WithOpt = struct { a: u32, b: ?u32 };
    const slim = try edf.encode(ta, Slim{ .a = 9 });
    defer ta.free(slim);
    const wopt = try edf.decode(WithOpt, ta, slim);
    try std.testing.expectEqual(@as(u32, 9), wopt.a);
    try std.testing.expect(wopt.b == null);

    // Required field missing -> MissingField.
    const Needs = struct { a: u32, c: u32 };
    try std.testing.expectError(error.MissingField, edf.decode(Needs, ta, slim));

    // Present optional round-trips through the list[1] encoding.
    const with_some = try edf.encode(ta, WithOpt{ .a = 1, .b = 77 });
    defer ta.free(with_some);
    const some = try edf.decode(WithOpt, ta, with_some);
    try std.testing.expectEqual(@as(u32, 77), some.b.?);
}

test "edf: dynamic parse, enum/union errors and malformed bytes" {
    const ta = std.testing.allocator;

    // Dynamic Value tree.
    const W = struct { a: u32, name: []const u8 };
    const bytes = try edf.encode(ta, W{ .a = 9, .name = "tree" });
    defer ta.free(bytes);
    var arena_state = std.heap.ArenaAllocator.init(ta);
    defer arena_state.deinit();
    const tree = try edf.parse(arena_state.allocator(), bytes);
    const a_val = tree.get("a") orelse return error.TestUnexpectedResult;
    switch (a_val) {
        .uint => |u| try std.testing.expectEqual(@as(u64, 9), u),
        else => return error.TestUnexpectedResult,
    }
    const name_val = tree.get("name") orelse return error.TestUnexpectedResult;
    switch (name_val) {
        .string => |s| try std.testing.expectEqualStrings("tree", s),
        else => return error.TestUnexpectedResult,
    }
    try std.testing.expect(tree.get("missing") == null);
    try std.testing.expect(a_val.get("a") == null); // get on non-map

    // Hand-crafted binary and atom tags parse into the dynamic tree.
    var arena_state2 = std.heap.ArenaAllocator.init(ta);
    defer arena_state2.deinit();
    const bin_bytes = [_]u8{ 0x01, 0x07, 3, 0, 0, 0, 'a', 'b', 'c' };
    const bin_tree = try edf.parse(arena_state2.allocator(), &bin_bytes);
    switch (bin_tree) {
        .binary => |b| try std.testing.expectEqualStrings("abc", b),
        else => return error.TestUnexpectedResult,
    }
    const atom_bytes = [_]u8{ 0x01, 0x08, 2, 0, 'o', 'k' };
    const atom_tree = try edf.parse(arena_state2.allocator(), &atom_bytes);
    switch (atom_tree) {
        .atom => |s| try std.testing.expectEqualStrings("ok", s),
        else => return error.TestUnexpectedResult,
    }

    // Enum errors.
    const E1 = enum { a, b };
    const E2 = enum { a, c };
    const eb = try edf.encode(ta, E1.b);
    defer ta.free(eb);
    try std.testing.expectError(error.InvalidEnum, edf.decode(E2, ta, eb));

    // Union round-trip of a unit variant and unknown tag errors.
    const U1 = union(enum) { x: i64, y };
    const U2 = union(enum) { x: i64, z };
    const ub = try edf.encode(ta, @as(U1, .y));
    defer ta.free(ub);
    const got_u = try edf.decode(U1, ta, ub);
    try std.testing.expect(std.meta.activeTag(got_u) == .y);
    try std.testing.expectError(error.InvalidUnion, edf.decode(U2, ta, ub));

    // Malformed inputs.
    const empty = [_]u8{};
    try std.testing.expectError(error.UnexpectedEOF, edf.decode(i64, ta, &empty));
    const bad_ver = [_]u8{ 0x02, 0x00 };
    try std.testing.expectError(error.InvalidEDF, edf.decode(i64, ta, &bad_ver));
    const bad_tag = [_]u8{ 0x01, 0xFF };
    try std.testing.expectError(error.InvalidEDF, edf.decode(i64, ta, &bad_tag));
    const ib = try edf.encode(ta, @as(i64, 1));
    defer ta.free(ib);
    try std.testing.expectError(error.UnexpectedEOF, edf.decode(i64, ta, ib[0..3]));

    // Array length mismatch.
    const arr_bytes = try edf.encode(ta, [_]i32{ 1, 2 });
    defer ta.free(arr_bytes);
    try std.testing.expectError(error.InvalidEDF, edf.decode([3]i32, ta, arr_bytes));
}

// ---------------------------------------------------------------------------
// Metrics and logger tests
// ---------------------------------------------------------------------------

test "metrics: counters, gauges, listCounters and snapshot" {
    const ta = std.testing.allocator;
    var m = otp.metrics.Metrics.init(ta);
    defer m.deinit();

    try std.testing.expectEqual(@as(?u64, null), m.getCounter("hits"));
    m.incr("hits", 1);
    m.incr("hits", 4);
    m.incr("misses", 2);
    try std.testing.expectEqual(@as(?u64, 5), m.getCounter("hits"));
    try std.testing.expectEqual(@as(?u64, 2), m.getCounter("misses"));

    try std.testing.expectEqual(@as(?i64, null), m.getGauge("temp"));
    m.setGauge("temp", 21);
    m.setGauge("temp", -3);
    try std.testing.expectEqual(@as(?i64, -3), m.getGauge("temp"));

    const list = try m.listCounters(ta);
    defer {
        for (list) |e| ta.free(e.name);
        ta.free(list);
    }
    try std.testing.expectEqual(@as(usize, 2), list.len);
    var saw_hits = false;
    var saw_misses = false;
    for (list) |e| {
        if (std.mem.eql(u8, e.name, "hits")) {
            saw_hits = true;
            try std.testing.expectEqual(@as(i64, 5), e.value);
        }
        if (std.mem.eql(u8, e.name, "misses")) {
            saw_misses = true;
            try std.testing.expectEqual(@as(i64, 2), e.value);
        }
    }
    try std.testing.expect(saw_hits and saw_misses);

    const snap = m.snapshot();
    try std.testing.expectEqual(@as(u64, 0), snap.spawned);
    try std.testing.expectEqual(@as(u64, 0), snap.exited);
    try std.testing.expectEqual(@as(u64, 0), snap.messages_sent);
    try std.testing.expectEqual(@as(u64, 0), snap.restarts);
    try std.testing.expectEqual(@as(u64, 0), snap.drops);
}

test "log: level filtering, fields and capture sink" {
    const ta = std.testing.allocator;
    var logger = otp.log.Logger.init(ta, std.testing.io, .info, .capture);
    defer logger.deinit();

    logger.debug("hidden {d}", .{1});
    logger.info("started {s}", .{"app"});
    logger.logFields(.warn, &.{.{ .key = "pid", .value = "p1" }}, "slow {d}ms", .{42});
    logger.err("boom", .{});

    const out = logger.capture.items;
    try std.testing.expect(std.mem.indexOf(u8, out, "hidden") == null);
    try std.testing.expect(std.mem.indexOf(u8, out, "[info] started app\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "[warn] slow 42ms pid=p1\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "[error] boom\n") != null);

    // The none sink records nothing.
    var quiet = otp.log.Logger.init(ta, std.testing.io, .debug, .none);
    defer quiet.deinit();
    quiet.err("not captured", .{});
    try std.testing.expectEqual(@as(usize, 0), quiet.capture.items.len);
}

// ---------------------------------------------------------------------------
// Additional runtime / gen_server tests
// ---------------------------------------------------------------------------

test "runtime: register and unregister names, drops on dead pid" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-names");
    defer node.deinit();

    const p1 = try CounterSrv.start(node, .{ .start = 1 }, .{});
    const p2 = try CounterSrv.start(node, .{ .start = 2 }, .{});
    try node.registerName(p1, "alpha");
    try std.testing.expect(p1.eql(node.whereis("alpha").?));
    try std.testing.expectError(error.NameTaken, node.registerName(p2, "alpha"));
    try std.testing.expectError(error.NameTaken, node.registerName(p1, "beta"));

    node.unregisterName("alpha");
    try std.testing.expect(node.whereis("alpha") == null);
    try node.registerName(p2, "alpha");
    try std.testing.expect(p2.eql(node.whereis("alpha").?));

    node.stop(p1, ExitReason.shutdown);
    waitDead(node, p1);
    try std.testing.expectError(error.NoProcess, node.registerName(p1, "ghost"));

    // Spawning with a name already in use is rejected.
    try std.testing.expectError(error.NameTaken, CounterSrv.start(node, .{}, .{ .name = "alpha" }));

    // Async messages to a dead pid are dropped and counted.
    const reset_msg: Counter.Msg = .reset;
    try std.testing.expect(!CounterSrv.cast(node, p1, reset_msg));
    try std.testing.expect(node.snapshot().drops >= 1);
}

test "runtime: demonitor suppresses DOWN and monitoring a dead pid reports noproc" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-demonitor");
    defer node.deinit();
    const WatcherSrv = gen_server.Server(Watcher);

    const w = try WatcherSrv.start(node, {}, .{ .name = "w" });
    const target = try CounterSrv.start(node, .{}, .{ .name = "t" });

    const ref = node.monitor(w, target);
    node.demonitor(ref);
    node.stop(target, ExitReason.crash("gone"));
    waitDead(node, target);
    sleepMs(30);

    const rep1 = try WatcherSrv.call(node, w, .report, 1000);
    defer otp.edf.deinit(@TypeOf(rep1), ta, rep1);
    try std.testing.expectEqual(@as(u32, 0), rep1.downs);

    // Monitoring a dead pid delivers DOWN immediately with reason crash("noproc").
    const ref2 = node.monitor(w, target);
    try std.testing.expect(ref2 != ref);
    var seen = false;
    var i: usize = 0;
    while (i < 1000) : (i += 1) {
        const rep = try WatcherSrv.call(node, w, .report, 1000);
        defer otp.edf.deinit(@TypeOf(rep), ta, rep);
        if (rep.downs == 1) {
            try std.testing.expect(rep.from.eql(target));
            try std.testing.expectEqual(ExitReason.Kind.crash, rep.kind);
            try std.testing.expectEqualStrings("noproc", rep.msg);
            seen = true;
            break;
        }
        sleepMs(1);
    }
    try std.testing.expect(seen);
}

test "runtime: link propagates crash, unlink detaches, normal exits are ignored" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-link-edge");
    defer node.deinit();

    // An abnormal exit kills a linked process that does not trap exits.
    {
        const a = try CounterSrv.start(node, .{}, .{});
        const b = try CounterSrv.start(node, .{}, .{});
        node.link(a, b);
        node.stop(b, ExitReason.crash("boom"));
        waitDead(node, b);
        waitDead(node, a);
        try std.testing.expect(!node.isAlive(a));
    }

    // unlink detaches the peer before the crash.
    {
        const a = try CounterSrv.start(node, .{}, .{});
        const b = try CounterSrv.start(node, .{}, .{});
        node.link(a, b);
        node.unlink(a, b);
        node.stop(b, ExitReason.crash("boom"));
        waitDead(node, b);
        sleepMs(20);
        try std.testing.expect(node.isAlive(a));
        node.stop(a, ExitReason.shutdown);
        waitDead(node, a);
    }

    // A normal/shutdown exit of a linked process does not kill the peer.
    {
        const a = try CounterSrv.start(node, .{}, .{});
        const b = try CounterSrv.start(node, .{}, .{});
        node.link(a, b);
        node.stop(b, ExitReason.shutdown);
        waitDead(node, b);
        sleepMs(20);
        try std.testing.expect(node.isAlive(a));
        node.stop(a, ExitReason.shutdown);
        waitDead(node, a);
    }
}

const Deferred = struct {
    pub const State = struct { from: Pid = Pid.zero, ref: otp.Ref = 0, value: i64 = 0 };
    pub const Request = union(enum) { begin: i64 };
    pub const Msg = union(enum) { finish };
    pub const Reply = i64;

    pub fn init(alloc: std.mem.Allocator, args: void) !State {
        _ = alloc;
        _ = args;
        return .{};
    }

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        switch (req) {
            .begin => |v| {
                state.from = from;
                state.ref = ref;
                state.value = v;
                const finish_msg: Msg = .finish;
                _ = ctx.cast(ctx.selfPid(), finish_msg);
                return .noreply;
            },
        }
    }

    pub fn handle_cast(state: *State, ctx: *gen_server.Context, msg: Msg) !gen_server.CastAction {
        switch (msg) {
            .finish => {
                if (state.ref != 0) {
                    _ = ctx.replyTo(state.from, state.ref, state.value + 1);
                    state.ref = 0;
                }
            },
        }
        return .ok;
    }
};
const DeferredSrv = gen_server.Server(Deferred);

test "gen_server: deferred reply via ctx.replyTo" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-deferred");
    defer node.deinit();

    const pid = try DeferredSrv.start(node, {}, .{ .name = "deferred" });
    const begin_req: Deferred.Request = .{ .begin = 41 };
    try std.testing.expectEqual(@as(i64, 42), try DeferredSrv.call(node, pid, begin_req, 1000));
    node.stop(pid, ExitReason.shutdown);
    waitDead(node, pid);
}

const NoteShared = struct {
    terminated: std.atomic.Value(bool) = .init(false),
    term_kind: ExitReason.Kind = .normal,
};

const NoteSink = struct {
    pub const State = struct { notes: u32 = 0, casts: u32 = 0, shared: *NoteShared };
    pub const Args = *NoteShared;
    pub const Request = union(enum) { stats };
    pub const Msg = union(enum) { note: i64, cast };
    pub const Reply = struct { notes: u32, casts: u32 };

    pub fn init(alloc: std.mem.Allocator, args: Args) !State {
        _ = alloc;
        return .{ .shared = args };
    }

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        _ = ctx;
        _ = from;
        _ = ref;
        switch (req) {
            .stats => return .{ .reply = .{ .notes = state.notes, .casts = state.casts } },
        }
    }

    pub fn handle_cast(state: *State, ctx: *gen_server.Context, msg: Msg) !gen_server.CastAction {
        _ = ctx;
        switch (msg) {
            .cast => state.casts += 1,
            .note => {},
        }
        return .ok;
    }

    pub fn handle_info(state: *State, ctx: *gen_server.Context, from: Pid, msg: Msg) !gen_server.CastAction {
        _ = ctx;
        _ = from;
        switch (msg) {
            .note => |v| {
                _ = v;
                state.notes += 1;
            },
            .cast => {},
        }
        return .ok;
    }

    pub fn terminate(state: *State, reason: ExitReason) void {
        state.shared.term_kind = reason.kind;
        state.shared.terminated.store(true, .release);
    }
};
const NoteSinkSrv = gen_server.Server(NoteSink);

test "gen_server: sendMsg -> handle_info, cast -> handle_cast, terminate on stop" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-info-terminate");
    defer node.deinit();

    var shared = NoteShared{};
    const pid = try NoteSinkSrv.start(node, &shared, .{ .name = "notes" });

    const cast_msg: NoteSink.Msg = .cast;
    try std.testing.expect(NoteSinkSrv.cast(node, pid, cast_msg));
    const info_msg: NoteSink.Msg = .{ .note = 5 };
    try std.testing.expect(NoteSinkSrv.sendMsg(node, pid, info_msg));
    try std.testing.expect(NoteSinkSrv.sendMsg(node, pid, info_msg));

    const stats_req: NoteSink.Request = .stats;
    const st = try NoteSinkSrv.call(node, pid, stats_req, 1000);
    try std.testing.expectEqual(@as(u32, 2), st.notes);
    try std.testing.expectEqual(@as(u32, 1), st.casts);

    node.stop(pid, ExitReason.crash("bye"));
    waitDead(node, pid);
    try std.testing.expect(shared.terminated.load(.acquire));
    try std.testing.expectEqual(ExitReason.Kind.crash, shared.term_kind);
}

const FailInit = struct {
    pub const State = struct { touched: *std.atomic.Value(bool) };
    pub const Args = *std.atomic.Value(bool);
    pub const Reply = void;

    pub fn init(alloc: std.mem.Allocator, args: Args) !State {
        _ = alloc;
        _ = args;
        return error.InitFailed;
    }

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: void) !gen_server.CallAction(Reply) {
        _ = state;
        _ = ctx;
        _ = from;
        _ = ref;
        _ = req;
        return .noreply;
    }

    pub fn terminate(state: *State, reason: ExitReason) void {
        _ = reason;
        state.touched.store(true, .release);
    }

    pub fn deinit(state: *State, alloc: std.mem.Allocator) void {
        _ = alloc;
        state.touched.store(true, .release);
    }
};
const FailInitSrv = gen_server.Server(FailInit);

test "gen_server: failed init skips terminate and deinit" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-init-fail");
    defer node.deinit();

    var touched = std.atomic.Value(bool).init(false);
    const pid = try FailInitSrv.start(node, &touched, .{ .name = "fail-init" });
    waitDead(node, pid);
    try std.testing.expect(!node.isAlive(pid));
    try std.testing.expect(!touched.load(.acquire));
}

test "gen_server: call fails with NoProcess when target crashes in handler" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-call-crash");
    defer node.deinit();

    const pid = try CounterSrv.start(node, .{ .start = 0 }, .{ .name = "doomed" });
    const crash_req: Counter.Request = .crash;
    try std.testing.expectError(error.NoProcess, CounterSrv.call(node, pid, crash_req, 1000));
    waitDead(node, pid);
    try std.testing.expect(!node.isAlive(pid));
}

// ---------------------------------------------------------------------------
// Additional supervisor tests
// ---------------------------------------------------------------------------

test "supervisor: nested supervisor child is restarted with its subtree" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-sup-nested");
    defer node.deinit();

    const b1 = Counter.Args{ .start = 2 };
    const b2 = Counter.Args{ .start = 3 };
    var gc1 = supervisor.ChildSpec.worker(Counter, &b1);
    gc1.id = "gc1";
    var gc2 = supervisor.ChildSpec.worker(Counter, &b2);
    gc2.id = "gc2";
    const inner_children = [_]supervisor.ChildSpec{ gc1, gc2 };
    var inner_spec = supervisor.Spec{ .strategy = .one_for_one, .children = &inner_children };

    const a1 = Counter.Args{ .start = 1 };
    var w = supervisor.ChildSpec.worker(Counter, &a1);
    w.id = "top_worker";
    var nested = supervisor.ChildSpec.supervisor(&inner_spec);
    nested.id = "inner_sup";
    const root_children = [_]supervisor.ChildSpec{ w, nested };
    const root_spec = supervisor.Spec{ .strategy = .one_for_one, .children = &root_children };
    const root = try supervisor.Sup.start(node, root_spec, .{ .name = "root" });

    const counts = try supervisor.countChildren(root, 1000);
    try std.testing.expectEqual(@as(u32, 2), counts.specs);
    try std.testing.expectEqual(@as(u32, 2), counts.active);
    try std.testing.expectEqual(@as(u32, 1), counts.supervisors);
    try std.testing.expectEqual(@as(u32, 1), counts.workers);

    const root_infos = try childInfos(root);
    defer freeChildInfos(root_infos);
    try std.testing.expectEqualStrings("top_worker", root_infos[0].id);
    try std.testing.expectEqualStrings("inner_sup", root_infos[1].id);
    const top_worker_pid = root_infos[0].pid.?;
    const inner_pid = root_infos[1].pid.?;

    const inner_infos = try childInfos(inner_pid);
    defer freeChildInfos(inner_infos);
    try std.testing.expectEqualStrings("gc1", inner_infos[0].id);
    try std.testing.expectEqualStrings("gc2", inner_infos[1].id);
    const gc1_pid = inner_infos[0].pid.?;

    // Crash a grandchild -> only it restarts.
    _ = CounterSrv.call(node, gc1_pid, .crash, 1000) catch {};
    waitDead(node, gc1_pid);
    const gc1_new = waitChildPid(node, inner_pid, "gc1", gc1_pid) orelse return error.TestUnexpectedResult;
    try std.testing.expect(!gc1_new.eql(gc1_pid));
    try std.testing.expectEqual(@as(i64, 1), try CounterSrv.call(node, top_worker_pid, .get, 1000));
    try std.testing.expectEqual(@as(i64, 2), try CounterSrv.call(node, gc1_new, .get, 1000));

    // Crash the inner supervisor -> root restarts it and its children fresh.
    node.stop(inner_pid, ExitReason.crash("inner down"));
    waitDead(node, inner_pid);
    waitDead(node, gc1_new);
    const inner_new = waitChildPid(node, root, "inner_sup", inner_pid) orelse return error.TestUnexpectedResult;
    try std.testing.expect(!inner_new.eql(inner_pid));
    try std.testing.expect(node.isAlive(top_worker_pid));
    const inner_infos2 = try childInfos(inner_new);
    defer freeChildInfos(inner_infos2);
    const gc2_pid = findChild(inner_infos2, "gc2").?.pid.?;
    try std.testing.expectEqual(@as(i64, 3), try CounterSrv.call(node, gc2_pid, .get, 1000));

    node.stop(root, ExitReason.shutdown);
    waitDead(node, root);
    waitDead(node, inner_new);
    waitDead(node, top_worker_pid);
}

test "supervisor: rejects invalid simple_one_for_one specs" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-sup-invalid");
    defer node.deinit();

    const empty_children = [_]supervisor.ChildSpec{};
    const spec_empty = supervisor.Spec{ .strategy = .simple_one_for_one, .children = &empty_children };
    try std.testing.expectError(error.InvalidSpec, supervisor.Sup.start(node, spec_empty, .{}));

    const a1 = Counter.Args{ .start = 0 };
    var c1 = supervisor.ChildSpec.worker(Counter, &a1);
    c1.id = "a";
    var c2 = supervisor.ChildSpec.worker(Counter, &a1);
    c2.id = "b";
    const two = [_]supervisor.ChildSpec{ c1, c2 };
    const spec_two = supervisor.Spec{ .strategy = .simple_one_for_one, .children = &two };
    try std.testing.expectError(error.InvalidSpec, supervisor.Sup.start(node, spec_two, .{}));
}

test "supervisor: terminateChild stops a static child without restarting it" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-sup-terminate");
    defer node.deinit();

    const a1 = Counter.Args{ .start = 4 };
    var c1 = supervisor.ChildSpec.worker(Counter, &a1);
    c1.id = "solo";
    const children = [_]supervisor.ChildSpec{c1};
    const spec = supervisor.Spec{ .strategy = .one_for_one, .children = &children };
    const sup = try supervisor.Sup.start(node, spec, .{ .name = "sup" });

    const infos = try childInfos(sup);
    defer freeChildInfos(infos);
    const p = infos[0].pid.?;
    try supervisor.terminateChild(sup, p, 1000);
    waitDead(node, p);
    sleepMs(30);

    const infos2 = try childInfos(sup);
    defer freeChildInfos(infos2);
    try std.testing.expect(infos2[0].pid == null);
    try std.testing.expect(!infos2[0].active);
    const counts = try supervisor.countChildren(sup, 1000);
    try std.testing.expectEqual(@as(u32, 0), counts.active);
    try std.testing.expectError(error.NotFound, supervisor.terminateChild(sup, p, 1000));

    node.stop(sup, ExitReason.shutdown);
    waitDead(node, sup);
}

// ---------------------------------------------------------------------------
// Additional application tests
// ---------------------------------------------------------------------------

test "application: transient abnormal death shuts down node, normal stop does not" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-app-transient");
    defer node.deinit();

    const a1 = Counter.Args{ .start = 10 };
    var c1 = supervisor.ChildSpec.worker(Counter, &a1);
    c1.id = "w";
    const children = [_]supervisor.ChildSpec{c1};
    const app = application.App{
        .name = "trans_app",
        .description = "transient test",
        .version = "1.2.3",
        .start_type = .transient,
        .spec = .{ .strategy = .one_for_one, .children = &children },
    };
    try application.start(node, app);
    const top1 = application.info(node, "trans_app").?.top.?;

    // Graceful shutdown of the top supervisor is not abnormal.
    node.stop(top1, ExitReason.shutdown);
    waitDead(node, top1);
    var i: usize = 0;
    while (application.isRunning(node, "trans_app") and i < 2000) : (i += 1) sleepMs(1);
    try std.testing.expect(!application.isRunning(node, "trans_app"));
    try std.testing.expect(!node.shutting_down.load(.acquire));
    try std.testing.expectEqual(application.AppState.loaded, application.info(node, "trans_app").?.state);

    // Abnormal death of a transient app requests node shutdown.
    try application.start(node, app);
    const top2 = application.info(node, "trans_app").?.top.?;
    node.stop(top2, ExitReason.crash("top died"));
    waitDead(node, top2);
    i = 0;
    while (!node.shutting_down.load(.acquire) and i < 2000) : (i += 1) sleepMs(1);
    try std.testing.expect(node.shutting_down.load(.acquire));
}

test "application: temporary death isolated, idempotent start, env and introspection" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-app-temp");
    defer node.deinit();

    const a1 = Counter.Args{ .start = 5 };
    var c1 = supervisor.ChildSpec.worker(Counter, &a1);
    c1.id = "w";
    const children = [_]supervisor.ChildSpec{c1};
    const app = application.App{
        .name = "temp_app",
        .description = "temp test",
        .version = "9.9.9",
        .start_type = .temporary,
        .env = &.{
            .{ .key = "MODE", .value = "one" },
            .{ .key = "ONLY_ENV", .value = "yes" },
        },
        .spec = .{ .strategy = .one_for_one, .children = &children },
    };
    try application.ensureAllStarted(node, &.{app});
    const top1 = application.info(node, "temp_app").?.top.?;
    // Starting an already-running application is a no-op.
    try application.ensureAllStarted(node, &.{app});
    try std.testing.expect(application.info(node, "temp_app").?.top.?.eql(top1));

    const mode = application.getEnv(node, "MODE", ta).?;
    defer ta.free(mode);
    try std.testing.expectEqualStrings("one", mode);
    try application.putEnv(node, "MODE", "two");
    const mode2 = application.getEnv(node, "MODE", ta).?;
    defer ta.free(mode2);
    try std.testing.expectEqualStrings("two", mode2);
    try std.testing.expect(application.getEnv(node, "MISSING", ta) == null);

    const apps = try application.whichApplications(node, ta);
    defer freeAppInfos(ta, apps);
    try std.testing.expectEqual(@as(usize, 1), apps.len);
    try std.testing.expectEqualStrings("temp_app", apps[0].name);
    try std.testing.expectEqualStrings("temp test", apps[0].description);
    try std.testing.expectEqualStrings("9.9.9", apps[0].version);
    try std.testing.expectEqual(application.AppState.running, apps[0].state);

    // Stopping an unknown app fails.
    if (application.stop(node, "ghost", 500)) |_| return error.TestUnexpectedResult else |_| {}

    // Temporary app death leaves the node running.
    node.stop(top1, ExitReason.crash("temp top died"));
    waitDead(node, top1);
    var i: usize = 0;
    while (application.isRunning(node, "temp_app") and i < 2000) : (i += 1) sleepMs(1);
    sleepMs(10);
    try std.testing.expect(!application.isRunning(node, "temp_app"));
    try std.testing.expect(!node.shutting_down.load(.acquire));
}

test "application: transitive dependencies start in order" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-app-deps");
    defer node.deinit();

    const a1 = Counter.Args{ .start = 1 };
    var c1 = supervisor.ChildSpec.worker(Counter, &a1);
    c1.id = "core_w";
    const core_children = [_]supervisor.ChildSpec{c1};

    const a2 = Counter.Args{ .start = 2 };
    var c2 = supervisor.ChildSpec.worker(Counter, &a2);
    c2.id = "db_w";
    const db_children = [_]supervisor.ChildSpec{c2};

    const a3 = Counter.Args{ .start = 3 };
    var c3 = supervisor.ChildSpec.worker(Counter, &a3);
    c3.id = "api_w";
    const api_children = [_]supervisor.ChildSpec{c3};

    const core = application.App{
        .name = "core",
        .start_type = .temporary,
        .spec = .{ .strategy = .one_for_one, .children = &core_children },
    };
    const db = application.App{
        .name = "db",
        .start_type = .temporary,
        .deps = &.{"core"},
        .spec = .{ .strategy = .one_for_one, .children = &db_children },
    };
    const api = application.App{
        .name = "api",
        .start_type = .temporary,
        .deps = &.{"db"},
        .spec = .{ .strategy = .one_for_one, .children = &api_children },
    };

    try std.testing.expectError(error.DependencyNotRunning, application.start(node, api));
    try application.ensureAllStarted(node, &.{ core, db, api });
    try std.testing.expect(application.isRunning(node, "core"));
    try std.testing.expect(application.isRunning(node, "db"));
    try std.testing.expect(application.isRunning(node, "api"));

    try application.stop(node, "api", 3000);
    try application.stop(node, "db", 3000);
    try application.stop(node, "core", 3000);
    try std.testing.expect(!application.isRunning(node, "core"));
}

test "application: phases, custom hooks, prep_stop/stop ordering and rollback" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-app-hooks");
    defer node.deinit();

    var log: AppLog = .{};
    var p1_args = PhaseArgs{ .log = &log, .label = "p1" };
    var p2_args = PhaseArgs{ .log = &log, .label = "p2" };
    const phases = [_]application.Phase{
        .{ .name = "p1", .args = &p1_args, .run = probePhaseRun },
        .{ .name = "p2", .args = &p2_args, .run = probePhaseRun },
    };
    const hooks = application.Hooks{
        .ctx = @ptrCast(&log),
        .start = probeHookStart,
        .prep_stop = probeHookPrepStop,
        .stop = probeHookStop,
    };
    const app = application.App{
        .name = "hook_app",
        .phases = &phases,
        .hooks = hooks,
    };
    try application.start(node, app);
    try std.testing.expect(application.isRunning(node, "hook_app"));
    const top = application.info(node, "hook_app").?.top.?;
    try std.testing.expect(log.top.?.eql(top));
    const info = application.info(node, "hook_app").?;
    try std.testing.expectEqual(@as(u32, 2), info.phases_completed);
    try std.testing.expectEqual(@as(u32, 2), info.phases_total);
    try expectEvents(&log, &.{ "start", "p1", "p2" });
    try application.stop(node, "hook_app", 3000);
    try std.testing.expect(!application.isRunning(node, "hook_app"));
    try std.testing.expect(!node.isAlive(top));
    try expectEvents(&log, &.{ "start", "p1", "p2", "prep_stop", "stop" });
    try std.testing.expect(log.top_alive_in_prep);
    try std.testing.expect(log.top_dead_in_stop);
    try std.testing.expectEqual(@as(i64, 7), log.state_value);
    try std.testing.expectEqual(application.AppState.loaded, application.info(node, "hook_app").?.state);

    var flog: AppLog = .{};
    var f1_args = PhaseArgs{ .log = &flog, .label = "f1" };
    var f2_args = PhaseArgs{ .log = &flog, .label = "f2", .fail = true };
    var f3_args = PhaseArgs{ .log = &flog, .label = "f3" };
    const fphases = [_]application.Phase{
        .{ .name = "f1", .args = &f1_args, .run = probePhaseRun },
        .{ .name = "f2", .args = &f2_args, .run = probePhaseRun },
        .{ .name = "f3", .args = &f3_args, .run = probePhaseRun },
    };
    const fhooks = application.Hooks{
        .ctx = @ptrCast(&flog),
        .start = probeHookStart,
        .prep_stop = probeHookPrepStop,
        .stop = probeHookStop,
    };
    const fail_app = application.App{
        .name = "fail_app",
        .phases = &fphases,
        .hooks = fhooks,
    };
    try std.testing.expectError(error.PhaseFailed, application.start(node, fail_app));
    try std.testing.expect(!application.isRunning(node, "fail_app"));
    try std.testing.expectEqual(application.AppState.loaded, application.info(node, "fail_app").?.state);
    try std.testing.expectEqual(@as(u32, 0), application.info(node, "fail_app").?.phases_completed);
    if (flog.top) |ftop| try std.testing.expect(!node.isAlive(ftop));
    try expectEvents(&flog, &.{ "start", "f1", "f2", "prep_stop", "stop" });
}

test "application: included apps start/stop order, direct stop guard and cycles" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-app-included");
    defer node.deinit();

    var start_log: AppLog = .{};
    var stop_log: AppLog = .{};
    var inc1_phase_args = PhaseArgs{ .log = &start_log, .label = "inc1" };
    var inc2_phase_args = PhaseArgs{ .log = &start_log, .label = "inc2" };
    var parent_phase_args = PhaseArgs{ .log = &start_log, .label = "parent" };
    const inc1_phases = [_]application.Phase{.{ .name = "p", .args = &inc1_phase_args, .run = probePhaseRun }};
    const inc2_phases = [_]application.Phase{.{ .name = "p", .args = &inc2_phase_args, .run = probePhaseRun }};
    const parent_phases = [_]application.Phase{.{ .name = "p", .args = &parent_phase_args, .run = probePhaseRun }};
    const hooks = application.Hooks{
        .ctx = @ptrCast(&stop_log),
        .prep_stop = hookPrepStopName,
    };
    const inc1 = application.App{ .name = "inc1", .phases = &inc1_phases, .hooks = hooks };
    const inc2 = application.App{ .name = "inc2", .phases = &inc2_phases, .hooks = hooks };
    const parent = application.App{
        .name = "parent",
        .included = &.{ "inc1", "inc2" },
        .phases = &parent_phases,
        .hooks = hooks,
    };
    try application.ensureAllStarted(node, &.{ parent, inc2, inc1 });
    try std.testing.expect(application.isRunning(node, "parent"));
    try std.testing.expect(application.isRunning(node, "inc1"));
    try std.testing.expect(application.isRunning(node, "inc2"));
    try expectEvents(&start_log, &.{ "inc1", "inc2", "parent" });
    const pinfo = application.info(node, "parent").?;
    try std.testing.expectEqual(@as(usize, 2), pinfo.included.len);
    try std.testing.expectEqualStrings("parent", application.info(node, "inc1").?.included_by.?);
    try std.testing.expectEqualStrings("parent", application.info(node, "inc2").?.included_by.?);

    try std.testing.expectError(error.IncludedApplication, application.stop(node, "inc1", 2000));
    try std.testing.expect(application.isRunning(node, "inc1"));

    try application.stop(node, "parent", 3000);
    try std.testing.expect(!application.isRunning(node, "parent"));
    try std.testing.expect(!application.isRunning(node, "inc1"));
    try std.testing.expect(!application.isRunning(node, "inc2"));
    try expectEvents(&stop_log, &.{ "parent", "inc2", "inc1" });
    try std.testing.expect(application.info(node, "inc1").?.included_by == null);

    const cyc_a = application.App{ .name = "cyc_a", .included = &.{"cyc_b"} };
    const cyc_b = application.App{ .name = "cyc_b", .included = &.{"cyc_a"} };
    try std.testing.expectError(error.CircularDependency, application.ensureAllStarted(node, &.{ cyc_a, cyc_b }));
    const cyc_self = application.App{ .name = "cyc_self", .included = &.{"cyc_self"} };
    try std.testing.expectError(error.CircularDependency, application.ensureAllStarted(node, &.{cyc_self}));
    try std.testing.expect(!application.isRunning(node, "cyc_a"));
    try std.testing.expect(!application.isRunning(node, "cyc_self"));
}

test "application: layered env precedence, snapshot effective env and legacy env" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-app-env");
    defer node.deinit();

    const app = application.App{
        .name = "env_app",
        .env = &.{
            .{ .key = "A", .value = "default_a" },
            .{ .key = "B", .value = "default_b" },
            .{ .key = "C", .value = "default_c" },
            .{ .key = "ONLY", .value = "yes" },
        },
    };
    try application.loadConfig(node, &.{
        .{ .app = "env_app", .key = "B", .value = "config_b" },
        .{ .app = "env_app", .key = "C", .value = "config_c" },
        .{ .app = "env_app", .key = "A", .value = "config_a" },
    });
    try application.setAppEnv(node, "env_app", "C", "runtime_c", .runtime);
    try application.setAppEnv(node, "env_app", "R", "runtime_r", .runtime);

    const a = application.getAppEnv(node, "env_app", "A", ta).?;
    defer ta.free(a);
    try std.testing.expectEqualStrings("config_a", a);
    const b = application.getAppEnv(node, "env_app", "B", ta).?;
    defer ta.free(b);
    try std.testing.expectEqualStrings("config_b", b);
    const c = application.getAppEnv(node, "env_app", "C", ta).?;
    defer ta.free(c);
    try std.testing.expectEqualStrings("runtime_c", c);
    const rv = application.getAppEnv(node, "env_app", "R", ta).?;
    defer ta.free(rv);
    try std.testing.expectEqualStrings("runtime_r", rv);
    try std.testing.expect(application.getAppEnv(node, "env_app", "MISSING", ta) == null);

    try application.start(node, app);
    const only = application.getAppEnv(node, "env_app", "ONLY", ta).?;
    defer ta.free(only);
    try std.testing.expectEqualStrings("yes", only);
    const la = application.getEnv(node, "A", ta).?;
    defer ta.free(la);
    try std.testing.expectEqualStrings("default_a", la);
    try application.putEnv(node, "A", "global_a");
    const la2 = application.getEnv(node, "A", ta).?;
    defer ta.free(la2);
    try std.testing.expectEqualStrings("global_a", la2);
    const ra = application.getAppEnv(node, "env_app", "A", ta).?;
    defer ta.free(ra);
    try std.testing.expectEqualStrings("config_a", ra);

    var arena = std.heap.ArenaAllocator.init(ta);
    defer arena.deinit();
    const snaps = try application.snapshot(node, arena.allocator());
    try std.testing.expectEqual(@as(usize, 1), snaps.len);
    const s = snaps[0];
    try std.testing.expectEqualStrings("env_app", s.name);
    try std.testing.expectEqual(@as(usize, 0), s.included.len);
    try std.testing.expect(s.included_by == null);
    try std.testing.expectEqual(@as(usize, 4), s.env.len);
    try std.testing.expectEqualStrings("runtime_c", findEnv(s.effective_env, "C").?);
    try std.testing.expectEqualStrings("config_a", findEnv(s.effective_env, "A").?);
    try std.testing.expectEqualStrings("runtime_r", findEnv(s.effective_env, "R").?);

    const apps = try application.whichApplications(node, ta);
    defer freeAppInfos(ta, apps);
    try std.testing.expectEqual(@as(usize, 1), apps.len);
    try std.testing.expectEqualStrings("runtime_c", findEnv(apps[0].effective_env, "C").?);
    try application.stop(node, "env_app", 3000);
}

test "application: ensureAllStarted topological sort, idempotence and dep cycles" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-app-topo");
    defer node.deinit();

    var start_log: AppLog = .{};
    var core_args = PhaseArgs{ .log = &start_log, .label = "core" };
    var db_args = PhaseArgs{ .log = &start_log, .label = "db" };
    var api_args = PhaseArgs{ .log = &start_log, .label = "api" };
    const core_phases = [_]application.Phase{.{ .name = "p", .args = &core_args, .run = probePhaseRun }};
    const db_phases = [_]application.Phase{.{ .name = "p", .args = &db_args, .run = probePhaseRun }};
    const api_phases = [_]application.Phase{.{ .name = "p", .args = &api_args, .run = probePhaseRun }};
    const core = application.App{ .name = "topo_core", .phases = &core_phases };
    const db = application.App{ .name = "topo_db", .deps = &.{"topo_core"}, .phases = &db_phases };
    const api = application.App{ .name = "topo_api", .deps = &.{"topo_db"}, .phases = &api_phases };

    try application.ensureAllStarted(node, &.{ api, db, core });
    try expectEvents(&start_log, &.{ "core", "db", "api" });
    const api_top = application.info(node, "topo_api").?.top.?;
    try application.ensureAllStarted(node, &.{ api, db, core });
    try std.testing.expectEqual(@as(usize, 3), start_log.len);
    try std.testing.expect(application.info(node, "topo_api").?.top.?.eql(api_top));

    const da = application.App{ .name = "dep_a", .deps = &.{"dep_b"} };
    const dbc = application.App{ .name = "dep_b", .deps = &.{"dep_a"} };
    try std.testing.expectError(error.CircularDependency, application.ensureAllStarted(node, &.{ da, dbc }));

    try application.stop(node, "topo_api", 3000);
    try application.stop(node, "topo_db", 3000);
    try application.stop(node, "topo_core", 3000);
}

test "application: node shutdown runs hooks in reverse start order" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-app-shutdown");
    var sctx: ShutdownCtx = .{};
    const hooks = application.Hooks{
        .ctx = @ptrCast(&sctx),
        .prep_stop = shutdownPrep,
        .stop = shutdownStop,
    };
    const a = application.App{ .name = "shut_a", .hooks = hooks };
    const b = application.App{ .name = "shut_b", .hooks = hooks };
    try application.ensureAllStarted(node, &.{ a, b });
    try std.testing.expect(application.isRunning(node, "shut_a"));
    try std.testing.expect(application.isRunning(node, "shut_b"));
    node.deinit();
    try expectEvents(&sctx.prep, &.{ "shut_b", "shut_a" });
    try expectEvents(&sctx.stop, &.{ "shut_b", "shut_a" });
}

// ---------------------------------------------------------------------------
// Additional distribution tests (ports 49250-49252)
// ---------------------------------------------------------------------------

const RemoteProbe = struct {
    pub const State = struct { pings: u32 = 0, notes: u32 = 0 };
    pub const Stats = struct { pings: u32, notes: u32 };
    pub const Request = union(enum) { ping: i64, stats, who };
    pub const Msg = union(enum) { note: i64 };
    pub const Reply = union(enum) { pong: i64, report: Stats, pid: Pid };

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
                return .{ .reply = .{ .pong = v * 2 } };
            },
            .stats => return .{ .reply = .{ .report = .{ .pings = state.pings, .notes = state.notes } } },
            .who => return .{ .reply = .{ .pid = ctx.selfPid() } },
        }
    }

    pub fn handle_info(state: *State, ctx: *gen_server.Context, from: Pid, msg: Msg) !gen_server.CastAction {
        _ = ctx;
        _ = from;
        switch (msg) {
            .note => |v| {
                _ = v;
                state.notes += 1;
            },
        }
        return .ok;
    }
};
const RemoteProbeSrv = gen_server.Server(RemoteProbe);

test "dist: send/cast by name, remote pid reply routing, stats" {
    const ta = std.testing.allocator;
    const io = std.testing.io;
    const node_b = try Node.init(ta, io, "probe_b@127.0.0.1:49251", .{ .cookie = "s3cret", .listen = "127.0.0.1:49251", .log_sink = .none });
    defer node_b.deinit();
    const node_a = try Node.init(ta, io, "probe_a@127.0.0.1:49250", .{ .cookie = "s3cret", .listen = "127.0.0.1:49250", .log_sink = .none });
    defer node_a.deinit();

    _ = try RemoteProbeSrv.start(node_b, {}, .{ .name = "probe" });
    const rid = try node_a.dist.connect("127.0.0.1:49251");

    // callByName carrying a union request/reply.
    const ping_req: RemoteProbe.Request = .{ .ping = 21 };
    const pong_reply = try node_a.dist.callByName(rid, "probe", ping_req, RemoteProbe.Reply, 2000, ta);
    defer otp.edf.deinit(RemoteProbe.Reply, ta, pong_reply);
    switch (pong_reply) {
        .pong => |v| try std.testing.expectEqual(@as(i64, 42), v),
        else => return error.TestUnexpectedResult,
    }

    // sendByName with .send kind is delivered to handle_info.
    const note_msg: RemoteProbe.Msg = .{ .note = 7 };
    try std.testing.expect(node_a.dist.sendByName(rid, "probe", .send, note_msg));

    // A reply carrying the remote server's pid routes back.
    const who_req: RemoteProbe.Request = .who;
    const who_reply = try node_a.dist.callByName(rid, "probe", who_req, RemoteProbe.Reply, 2000, ta);
    defer otp.edf.deinit(RemoteProbe.Reply, ta, who_reply);
    const remote_pid: Pid = switch (who_reply) {
        .pid => |p| p,
        else => return error.TestUnexpectedResult,
    };
    try std.testing.expectEqual(runtime.nodeId(node_b.name), remote_pid.node);

    // Call the remote pid directly.
    const ping2: RemoteProbe.Request = .{ .ping = 5 };
    const pong2 = try runtime.call(remote_pid, ping2, RemoteProbe.Reply, 2000, ta);
    defer otp.edf.deinit(RemoteProbe.Reply, ta, pong2);
    switch (pong2) {
        .pong => |v| try std.testing.expectEqual(@as(i64, 10), v),
        else => return error.TestUnexpectedResult,
    }

    // Send to the remote pid (handle_info path).
    const note2: RemoteProbe.Msg = .{ .note = 9 };
    try std.testing.expect(runtime.send(remote_pid, note2));

    // Stats reflect 2 pings and 2 notes (order-independent: poll).
    var pings: u32 = 0;
    var notes: u32 = 0;
    var i: usize = 0;
    while (i < 1000) : (i += 1) {
        const stats_req: RemoteProbe.Request = .stats;
        const stats_reply = try node_a.dist.callByName(rid, "probe", stats_req, RemoteProbe.Reply, 2000, ta);
        defer otp.edf.deinit(RemoteProbe.Reply, ta, stats_reply);
        switch (stats_reply) {
            .report => |s| {
                pings = s.pings;
                notes = s.notes;
            },
            else => return error.TestUnexpectedResult,
        }
        if (pings == 2 and notes == 2) break;
        sleepMs(1);
    }
    try std.testing.expectEqual(@as(u32, 2), pings);
    try std.testing.expectEqual(@as(u32, 2), notes);

    // Replies arriving over the wire are counted as remote_received.
    try std.testing.expect(node_a.snapshot().remote_received >= 3);

    // Wrong cookie is rejected during the handshake.
    const node_c = try Node.init(ta, io, "probe_c@127.0.0.1:49252", .{ .cookie = "wrong", .listen = "127.0.0.1:49252", .log_sink = .none });
    defer node_c.deinit();
    try std.testing.expectError(error.HandshakeFailed, node_c.dist.connect("127.0.0.1:49251"));

    // Connecting to a closed port fails.
    if (node_a.dist.connect("127.0.0.1:49299")) |_| return error.TestUnexpectedResult else |_| {}
}

// ---------------------------------------------------------------------------
// Additional hot code loading tests
// ---------------------------------------------------------------------------

const HotMsgV1 = struct {
    pub const name = "hot_msg";
    pub const State = struct { n: i64 = 0 };
    pub const Args = struct { start: i64 = 0 };
    pub const Request = union(enum) { get };
    pub const Msg = union(enum) { bump: i64, info_bump: i64 };
    pub const Reply = i64;

    pub fn init(alloc: std.mem.Allocator, args: Args) !State {
        _ = alloc;
        return .{ .n = args.start };
    }

    pub fn handle_call(state: *State, ctx: *hotload.Ctx, req: Request) !gen_server.CallAction(Reply) {
        _ = ctx;
        switch (req) {
            .get => return .{ .reply = state.n },
        }
    }

    pub fn handle_cast(state: *State, ctx: *hotload.Ctx, msg: Msg) !gen_server.CastAction {
        _ = ctx;
        switch (msg) {
            .bump => |d| state.n += d,
            .info_bump => {},
        }
        return .ok;
    }

    pub fn handle_info(state: *State, ctx: *hotload.Ctx, from: Pid, msg: Msg) !gen_server.CastAction {
        _ = ctx;
        _ = from;
        switch (msg) {
            .info_bump => |d| state.n += d * 10,
            .bump => {},
        }
        return .ok;
    }
};
const hot_msg_v1 = hotload.module(HotMsgV1);

test "hotload: unknown module errors, cast/send routing, purge and version bookkeeping" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-hotload-extra");
    defer node.deinit();

    try std.testing.expectError(error.ModuleNotLoaded, hotload.start(node, "ghost_mod", {}, .{}));
    try std.testing.expectError(error.ModuleNotLoaded, hotload.upgrade(node, "ghost_mod"));
    try std.testing.expectEqual(@as(usize, 0), hotload.purge(node, "ghost_mod"));

    try hotload.load(node, hot_msg_v1.name, 1, &hot_msg_v1.vtable);
    const a = HotMsgV1.Args{ .start = 5 };
    const pid = try hotload.start(node, hot_msg_v1.name, a, .{ .name = "hm" });
    const get_req: HotMsgV1.Request = .get;
    try std.testing.expectEqual(@as(i64, 5), try hotload.call(node, pid, get_req, i64, 1000, ta));

    const bump: HotMsgV1.Msg = .{ .bump = 3 };
    try std.testing.expect(hotload.cast(node, pid, bump));
    const info_bump: HotMsgV1.Msg = .{ .info_bump = 2 };
    try std.testing.expect(hotload.send(node, pid, info_bump));
    // 5 + 3 (cast) + 2*10 (info) = 28; the sync call fences the async messages.
    try std.testing.expectEqual(@as(i64, 28), try hotload.call(node, pid, get_req, i64, 1000, ta));

    // A new version is loaded but the old proc is still alive: purge keeps v1.
    try hotload.load(node, hot_msg_v1.name, 2, &hot_msg_v1.vtable);
    try std.testing.expectEqual(@as(usize, 0), hotload.purge(node, hot_msg_v1.name));
    const mods = try hotload.whichModules(node, ta);
    defer {
        for (mods) |m| ta.free(m.name);
        ta.free(mods);
    }
    try std.testing.expectEqual(@as(usize, 1), mods.len);
    try std.testing.expectEqual(@as(u64, 2), mods[0].current_vsn);
    try std.testing.expectEqual(@as(u64, 1), mods[0].old_vsn);
    try std.testing.expectEqual(@as(u32, 1), mods[0].procs);

    // Reloading the current version replaces it in place (no third version).
    try hotload.load(node, hot_msg_v1.name, 2, &hot_msg_v1.vtable);
    const mods2 = try hotload.whichModules(node, ta);
    defer {
        for (mods2) |m| ta.free(m.name);
        ta.free(mods2);
    }
    try std.testing.expectEqual(@as(u64, 2), mods2[0].current_vsn);
    try std.testing.expectEqual(@as(u64, 1), mods2[0].old_vsn);

    // Once the old process is gone, the old version can be purged.
    node.stop(pid, ExitReason.shutdown);
    waitDead(node, pid);
    var purged: usize = 0;
    var i: usize = 0;
    while (i < 1000) : (i += 1) {
        purged = hotload.purge(node, hot_msg_v1.name);
        if (purged > 0) break;
        sleepMs(1);
    }
    try std.testing.expectEqual(@as(usize, 1), purged);
    const mods3 = try hotload.whichModules(node, ta);
    defer {
        for (mods3) |m| ta.free(m.name);
        ta.free(mods3);
    }
    try std.testing.expectEqual(@as(usize, 1), mods3.len);
    try std.testing.expectEqual(@as(u64, 0), mods3[0].old_vsn);
    try std.testing.expectEqual(@as(u32, 0), mods3[0].procs);
}

// ---------------------------------------------------------------------------
// Events / pubsub
// ---------------------------------------------------------------------------

fn waitCounter(counter: *std.atomic.Value(u64), target: u64) !void {
    var i: usize = 0;
    while (counter.load(.acquire) < target) : (i += 1) {
        if (i > 5000) return error.TestTimeout;
        sleepMs(1);
    }
}

const EventSink = struct {
    pub const State = struct {
        got: *std.atomic.Value(u64),
        last_len: usize = 0,
    };
    pub const Args = struct {
        event: otp.Event,
        ready: *std.atomic.Value(u64),
        got: *std.atomic.Value(u64),
    };
    pub const Request = void;
    pub const Reply = void;
    pub const Msg = void;
    pub const EventMsg = struct { payload: []const u8 };

    pub fn init_ctx(alloc: std.mem.Allocator, ctx: *gen_server.Context, args: Args) !State {
        _ = alloc;
        try otp.events.monitorEvent(ctx.node, ctx.selfPid(), args.event);
        _ = args.ready.fetchAdd(1, .monotonic);
        return .{ .got = args.got };
    }

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: void) !gen_server.CallAction(Reply) {
        _ = state;
        _ = ctx;
        _ = from;
        _ = ref;
        _ = req;
        return .{ .reply = {} };
    }

    pub fn handle_event(
        state: *State,
        ctx: *gen_server.Context,
        from: Pid,
        event: otp.Event,
        timestamp: i64,
        message: EventMsg,
    ) !gen_server.CastAction {
        _ = ctx;
        _ = from;
        _ = event;
        _ = timestamp;
        state.last_len = message.payload.len;
        _ = state.got.fetchAdd(1, .monotonic);
        return .ok;
    }
};
const EventSinkSrv = gen_server.Server(EventSink);

test "events: local register, monitor, send and cleanup on exit" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const ta = arena_state.allocator();
    const node = try makeTestNode(ta, "events_local@127.0.0.1");
    defer node.deinit();

    const token = try otp.events.registerEvent(node, "local.event");
    try std.testing.expectError(error.EventTaken, otp.events.registerEvent(node, "local.event"));

    const ev = otp.Event{ .node = node.id, .name = "local.event" };
    var ready = std.atomic.Value(u64).init(0);
    var got = std.atomic.Value(u64).init(0);
    const pid = try EventSinkSrv.spawn(node, .{ .event = ev, .ready = &ready, .got = &got }, .{});
    try waitCounter(&ready, 1);

    try otp.events.sendEvent(node, "local.event", token, .{ .payload = "test" });
    try waitCounter(&got, 1);

    // Duplicate monitor is a no-op (delivery happens once).
    try otp.events.monitorEvent(node, pid, ev);
    try otp.events.sendEvent(node, "local.event", token, .{ .payload = "again" });
    try waitCounter(&got, 2);

    // Wrong token is rejected by the owner check.
    try std.testing.expectError(error.EventOwner, otp.events.sendEvent(node, "local.event", 0xdead, .{ .payload = "x" }));

    // Process exit removes the subscription.
    node.stop(pid, ExitReason.shutdown);
    waitDead(node, pid);
    try otp.events.sendEvent(node, "local.event", token, .{ .payload = "test" });
    try std.testing.expectEqual(@as(u64, 2), got.load(.acquire));

    otp.events.unregisterEvent(node, "local.event");
    try std.testing.expectError(error.EventUnknown, otp.events.sendEvent(node, "local.event", token, .{ .payload = "x" }));
}

test "events: distributed pub/sub delivers locally on each consumer node" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const ta = arena_state.allocator();
    const io = std.testing.io;
    const producer = try Node.init(ta, io, "ev_prod@127.0.0.1:49351", .{
        .cookie = "s3cret",
        .listen = "127.0.0.1:49351",
        .log_sink = .none,
    });
    defer producer.deinit();
    const consumer = try Node.init(ta, io, "ev_cons@127.0.0.1", .{ .cookie = "s3cret", .log_sink = .none });
    defer consumer.deinit();

    const remote = try consumer.dist.connect("127.0.0.1:49351");
    try std.testing.expectEqual(producer.id, remote);

    const token = try otp.events.registerEvent(producer, "shared.event");
    const ev = otp.Event{ .node = producer.id, .name = "shared.event" };
    var ready = std.atomic.Value(u64).init(0);
    var got = std.atomic.Value(u64).init(0);
    const a = try EventSinkSrv.spawn(consumer, .{ .event = ev, .ready = &ready, .got = &got }, .{});
    const b = try EventSinkSrv.spawn(consumer, .{ .event = ev, .ready = &ready, .got = &got }, .{});
    try waitCounter(&ready, 2);
    try waitCounter(&consumer.events.acked, 1);

    try otp.events.sendEvent(producer, "shared.event", token, .{ .payload = "test" });
    try waitCounter(&got, 2);

    consumer.stop(a, ExitReason.shutdown);
    waitDead(consumer, a);
    try otp.events.sendEvent(producer, "shared.event", token, .{ .payload = "test" });
    try waitCounter(&got, 3);
    try std.testing.expect(b.id != a.id);

    consumer.stop(b, ExitReason.shutdown);
    waitDead(consumer, b);
    try otp.events.sendEvent(producer, "shared.event", token, .{ .payload = "test" });
    try std.testing.expectEqual(@as(u64, 3), got.load(.acquire));
} // ---------------------------------------------------------------------------
// Observer / introspection
// ---------------------------------------------------------------------------

const net = std.Io.net;

fn httpRequest(alloc: std.mem.Allocator, addr_text: []const u8, req_text: []const u8) ![]u8 {
    const io = std.testing.io;
    const addr = try net.IpAddress.parseLiteral(addr_text);
    const stream = try addr.connect(io, .{ .mode = .stream });
    defer stream.close(io);
    var wbuf: [1024]u8 = undefined;
    var w = stream.writer(io, &wbuf);
    try w.interface.writeAll(req_text);
    try w.interface.flush();
    var out: std.ArrayList(u8) = .empty;
    var rbuf: [4096]u8 = undefined;
    var reader = net.Stream.Reader.init(stream, io, &rbuf);
    var chunk: [4096]u8 = undefined;
    while (true) {
        const n = reader.interface.readSliceShort(&chunk) catch break;
        if (n == 0) break;
        try out.appendSlice(alloc, chunk[0..n]);
        if (out.items.len > 256 * 1024) break;
    }
    return out.toOwnedSlice(alloc);
}

test "inspect: decode capacity retention and scheduler pool usage" {
    const Probe = struct {
        pub const State = void;
        pub const Args = void;
        // []const u8 is borrowed by EDF and would bypass the arena.
        pub const Request = []u8;
        pub const Reply = u32;
        pub fn init(_: std.mem.Allocator, _: Args) !State {
            return {};
        }
        pub fn handle_call(_: *State, _: *gen_server.Context, _: Pid, _: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
            return .{ .reply = @intCast(req.len) };
        }
    };
    const Server = gen_server.Server(Probe);
    const ta = std.testing.allocator;
    var snapshots = std.heap.ArenaAllocator.init(ta);
    defer snapshots.deinit();
    const alloc = snapshots.allocator();
    const large = try alloc.alloc(u8, 128 * 1024);
    @memset(large, 'a');
    for ([_]?usize{ null, 0, 4096 }) |limit| {
        const node = try Node.init(ta, std.testing.io, "test-retain", .{ .log_sink = .none, .message_arena_retain_bytes = limit });
        defer node.deinit();
        const pid = try Server.spawn(node, {}, .{});
        try std.testing.expectEqual(large.len, try Server.call(node, pid, large, 1000));
        try std.testing.expectEqual(@as(u32, 1), try Server.call(node, pid, large[0..1], 1000));
        const info = (try otp.inspect.processInfo(node, alloc, pid)).?.info;
        try std.testing.expect(info.arena_high_water_bytes >= large.len);
        if (limit) |cap| {
            try std.testing.expect(info.arena_bytes <= cap);
        } else {
            try std.testing.expect(info.arena_bytes >= large.len);
        }
        const pool = (try otp.inspect.nodeInfo(node, alloc)).payload_pool;
        try std.testing.expect(pool.classes[0].peak > 0);
        for (pool.classes) |class| try std.testing.expectEqual(0, class.in_use);
    }
}

test "inspect: node, processes, tree, metrics, logs" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const ta = arena_state.allocator();
    const node = try makeTestNode(ta, "inspect_test@127.0.0.1");
    defer node.deinit();
    const pid = try CounterSrv.spawn(node, .{ .start = 3 }, .{ .name = "inspected" });
    _ = try CounterSrv.call(node, pid, .{ .add = 2 }, 1000);

    // parent/child relation: a process spawned by the counter is its child
    const Child = struct {
        pub const State = void;
        pub fn init(alloc: std.mem.Allocator, _: void) !State {
            _ = alloc;
            return {};
        }
        pub fn handle_call(_: *State, _: *gen_server.Context, _: Pid, _: otp.Ref, _: void) !gen_server.CallAction(void) {
            return .noreply;
        }
    };
    const ChildSrv = gen_server.Server(Child);
    // spawn from outside has no parent; verify the process list/filter instead
    const child = try ChildSrv.spawn(node, {}, .{});
    _ = child;

    const info = try otp.inspect.nodeInfo(node, ta);
    try std.testing.expectEqualStrings("inspect_test@127.0.0.1", info.name);
    try std.testing.expect(info.procs_total >= 2);
    try std.testing.expectEqualStrings("debug", info.log_level);

    var filter = otp.inspect.Filter{ .name = "inspect", .limit = 10 };
    const list = try otp.inspect.processList(node, ta, filter);
    try std.testing.expectEqual(@as(usize, 1), list.processes.len);
    try std.testing.expectEqual(pid, list.processes[0].pid);
    try std.testing.expect(std.mem.endsWith(u8, list.processes[0].behavior, "Counter"));
    try std.testing.expectEqualStrings("actor", list.processes[0].kind);
    try std.testing.expect(list.processes[0].messages_in >= 1);

    filter = .{ .state = "waiting_mailbox", .limit = 100 };
    const waiting = try otp.inspect.processList(node, ta, filter);
    try std.testing.expect(waiting.matched >= 1);

    const pinfo = (try otp.inspect.processInfo(node, ta, pid)).?;
    try std.testing.expectEqual(pid, pinfo.info.pid);
    try std.testing.expectEqual(@as(u32, 0), pinfo.info.mailbox);

    const tree_res = try otp.inspect.tree(node, ta, pid, 10);
    try std.testing.expectEqual(@as(usize, 1), tree_res.nodes.len);
    try std.testing.expectEqual(pid, tree_res.nodes[0].pid);

    const m = try otp.inspect.metricsInfo(node, ta);
    try std.testing.expect(m.snapshot.spawned >= 2);

    node.log.enableRing(16);
    node.log.info("ring test {d}", .{42});
    const entries = try otp.inspect.logs(node, ta, .debug, 10);
    try std.testing.expect(entries.len >= 1);
    try std.testing.expect(std.mem.find(u8, entries[entries.len - 1].line, "ring test 42") != null);
    node.log.disableRing();

    const ev_token = try otp.events.registerEvent(node, "inspect.ev");
    _ = ev_token;
    const evs = try otp.inspect.eventList(node, ta);
    try std.testing.expectEqual(@as(usize, 1), evs.owned.len);
    try std.testing.expectEqualStrings("inspect.ev", evs.owned[0].name);
}

test "inspect: sorting, pagination, reductions, memory and registry" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const aa = arena_state.allocator();
    const node = try makeTestNode(std.testing.allocator, "inspect_rank_test@127.0.0.1");
    defer node.deinit();

    const pa = try CounterSrv.spawn(node, .{ .start = 1 }, .{ .name = "sort_a" });
    const pb = try CounterSrv.spawn(node, .{ .start = 1 }, .{ .name = "sort_b" });
    _ = try CounterSrv.call(node, pa, .{ .add = 3 }, 1000);
    _ = try CounterSrv.call(node, pa, .{ .add = 1 }, 1000);

    const info = try otp.inspect.nodeInfo(node, aa);
    try std.testing.expectEqual(otp.inspect.schema_version, info.schema_version);
    try std.testing.expect(info.proc_pool_in_use >= 2);
    try std.testing.expect(info.memory_estimate_bytes > 0);
    try std.testing.expect(info.total_reductions >= 1);
    try std.testing.expect(info.os.len > 0);
    try std.testing.expect(info.arch.len > 0);

    const by_name = try otp.inspect.processList(node, aa, .{
        .name = "sort_",
        .sort = .name,
        .order = .desc,
        .limit = 10,
    });
    try std.testing.expectEqual(@as(usize, 2), by_name.processes.len);
    try std.testing.expectEqualStrings("sort_b", by_name.processes[0].name);
    try std.testing.expectEqualStrings("sort_a", by_name.processes[1].name);
    try std.testing.expectEqualStrings("name", by_name.sort);
    try std.testing.expectEqualStrings("desc", by_name.order);

    const first_page = try otp.inspect.processList(node, aa, .{
        .name = "sort_",
        .sort = .name,
        .order = .asc,
        .offset = 0,
        .limit = 1,
    });
    try std.testing.expectEqual(@as(usize, 1), first_page.processes.len);
    try std.testing.expectEqualStrings("sort_a", first_page.processes[0].name);
    try std.testing.expectEqual(@as(u32, 2), first_page.matched);
    try std.testing.expect(first_page.truncated);

    const second_page = try otp.inspect.processList(node, aa, .{
        .name = "sort_",
        .sort = .name,
        .order = .asc,
        .offset = 1,
        .limit = 1,
    });
    try std.testing.expectEqual(@as(usize, 1), second_page.processes.len);
    try std.testing.expectEqualStrings("sort_b", second_page.processes[0].name);
    try std.testing.expectEqual(@as(u32, 1), second_page.offset);
    try std.testing.expect(!second_page.truncated);

    const by_red = try otp.inspect.processList(node, aa, .{
        .name = "sort_",
        .sort = .reductions,
        .order = .desc,
        .limit = 10,
    });
    try std.testing.expectEqual(@as(usize, 2), by_red.processes.len);
    try std.testing.expect(by_red.processes[0].total_reductions >= by_red.processes[1].total_reductions);
    try std.testing.expect(by_red.processes[0].memory_bytes > 0);
    try std.testing.expect(by_red.processes[0].stack_bytes >= 1024);

    const info_a = (try otp.inspect.processInfo(node, aa, pa)).?;
    try std.testing.expect(info_a.info.total_reductions >= 1);
    try std.testing.expect(info_a.info.memory_bytes >= @as(u64, info_a.info.stack_bytes));
    try std.testing.expectEqualStrings("normal", info_a.exit_kind);
    try std.testing.expectEqual(@as(usize, 0), info_a.children.len);

    const info_b = (try otp.inspect.processInfo(node, aa, pb)).?;
    _ = info_b;
    const min_red = try otp.inspect.processList(node, aa, .{
        .name = "sort_",
        .min_reductions = info_a.info.total_reductions,
        .limit = 10,
    });
    try std.testing.expect(min_red.matched >= 1);

    const min_mem = try otp.inspect.processList(node, aa, .{
        .name = "sort_",
        .min_memory = 1,
        .limit = 10,
    });
    try std.testing.expectEqual(@as(u32, 2), min_mem.matched);

    const ev_token = try otp.events.registerEvent(node, "inspect.reg");
    _ = ev_token;
    const reg = try otp.inspect.registry(node, aa);
    var found_a = false;
    var found_b = false;
    for (reg.names) |n| {
        if (std.mem.eql(u8, n.name, "sort_a")) {
            found_a = true;
            try std.testing.expect(n.pid.eql(pa));
        }
        if (std.mem.eql(u8, n.name, "sort_b")) found_b = true;
    }
    try std.testing.expect(found_a and found_b);
    var found_event = false;
    for (reg.events_owned) |e| {
        if (std.mem.eql(u8, e.name, "inspect.reg")) found_event = true;
    }
    try std.testing.expect(found_event);
}

test "observer: HTTP API, UI and read-only enforcement" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "observer_test@127.0.0.1");
    defer node.deinit();
    const pid = try CounterSrv.spawn(node, .{ .start = 1 }, .{ .name = "obs_counter" });
    _ = pid;

    const addr = "127.0.0.1:49410";
    const server = try otp.observer.Server.start(node, .{ .listen = addr, .log_ring = 32 });
    defer server.deinit();

    const ui = try httpRequest(ta, addr, "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(ui);
    try std.testing.expect(std.mem.startsWith(u8, ui, "HTTP/1.1 200"));
    try std.testing.expect(std.mem.find(u8, ui, "otpz observer") != null);

    const node_resp = try httpRequest(ta, addr, "GET /api/node HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(node_resp);
    try std.testing.expect(std.mem.startsWith(u8, node_resp, "HTTP/1.1 200"));
    try std.testing.expect(std.mem.find(u8, node_resp, "\"procs_total\"") != null);

    const procs = try httpRequest(ta, addr, "GET /api/processes?name=obs_counter HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(procs);
    try std.testing.expect(std.mem.find(u8, procs, "obs_counter") != null);

    const caps = try httpRequest(ta, addr, "GET /api/capabilities HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(caps);
    try std.testing.expect(std.mem.find(u8, caps, "\"read_only\":false") != null);
    try std.testing.expect(std.mem.find(u8, caps, "inspect.registry") != null);

    const overview = try httpRequest(ta, addr, "GET /api/overview HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(overview);
    try std.testing.expect(std.mem.startsWith(u8, overview, "HTTP/1.1 200"));
    try std.testing.expect(std.mem.find(u8, overview, "top_reductions") != null);
    try std.testing.expect(std.mem.find(u8, overview, "schema_version") != null);

    const registry = try httpRequest(ta, addr, "GET /api/registry HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(registry);
    try std.testing.expect(std.mem.startsWith(u8, registry, "HTTP/1.1 200"));
    try std.testing.expect(std.mem.find(u8, registry, "obs_counter") != null);

    const sorted = try httpRequest(ta, addr, "GET /api/processes?name=obs_counter&sort=reductions&order=desc&limit=1 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(sorted);
    try std.testing.expect(std.mem.startsWith(u8, sorted, "HTTP/1.1 200"));
    try std.testing.expect(std.mem.find(u8, sorted, "\"sort\":\"reductions\"") != null);

    const bad_sort = try httpRequest(ta, addr, "GET /api/processes?sort=nope HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(bad_sort);
    try std.testing.expect(std.mem.startsWith(u8, bad_sort, "HTTP/1.1 400"));

    // Manage endpoint works on a writable observer.
    const lvl = try httpRequest(ta, addr, "PUT /api/log-level?level=debug HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(lvl);
    try std.testing.expect(std.mem.startsWith(u8, lvl, "HTTP/1.1 200"));
    try std.testing.expectEqual(otp.log.Level.debug, node.log.getLevel());

    const ro_addr = "127.0.0.1:49411";
    const ro = try otp.observer.Server.start(node, .{ .listen = ro_addr, .read_only = true, .log_ring = 32 });
    defer ro.deinit();
    const denied = try httpRequest(ta, ro_addr, "POST /api/process/kill?pid=1 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(denied);
    try std.testing.expect(std.mem.startsWith(u8, denied, "HTTP/1.1 403"));
}
test "inspect: relations, events, applications, tree, network, logs, manage" {
    const ta = std.testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(ta);
    defer arena_state.deinit();
    const aa = arena_state.allocator();
    const node_a = try Node.init(ta, std.testing.io, "inspect_a@127.0.0.1:49420", .{
        .cookie = "s3cret",
        .listen = "127.0.0.1:49420",
        .log_sink = .none,
        .log_level = .debug,
    });
    defer node_a.deinit();
    const node_b = try Node.init(ta, std.testing.io, "inspect_b@127.0.0.1:49421", .{
        .cookie = "s3cret",
        .listen = "127.0.0.1:49421",
        .log_sink = .none,
        .log_level = .debug,
    });
    defer node_b.deinit();

    // links, monitors, event subscriptions
    const pa = try CounterSrv.spawn(node_a, .{}, .{ .name = "rel_a" });
    const pb = try CounterSrv.spawn(node_a, .{}, .{ .name = "rel_b" });
    node_a.link(pa, pb);
    const mref = node_a.monitor(pa, pb);
    try std.testing.expect(mref != 0);
    const ev_token = try otp.events.registerEvent(node_a, "rel.ev");
    try otp.events.monitorEvent(node_a, pa, .{ .node = node_a.id, .name = "rel.ev" });

    const ia = (try otp.inspect.processInfo(node_a, aa, pa)).?;
    try std.testing.expectEqual(@as(usize, 1), ia.links.len);
    try std.testing.expectEqual(pb, ia.links[0]);
    try std.testing.expectEqual(@as(usize, 1), ia.monitored.len);
    try std.testing.expectEqual(pb, ia.monitored[0].pid);
    try std.testing.expectEqual(@as(usize, 1), ia.events.len);
    try std.testing.expectEqualStrings("rel.ev", ia.events[0]);
    const ib = (try otp.inspect.processInfo(node_a, aa, pb)).?;
    try std.testing.expectEqual(@as(usize, 1), ib.watchers.len);
    try std.testing.expectEqual(pa, ib.watchers[0].pid);
    try std.testing.expectEqual(@as(usize, 1), ib.links.len);

    // event snapshot stats: published and local_sent
    const EvPayload = struct { x: i64 };
    const ev_payload: EvPayload = .{ .x = 1 };
    try otp.events.sendEvent(node_a, "rel.ev", ev_token, ev_payload);
    const evinfo = (try otp.inspect.eventInfo(node_a, aa, "rel.ev")).?;
    try std.testing.expectEqual(@as(u32, 1), evinfo.subscribers);
    try std.testing.expectEqual(@as(u64, 1), evinfo.published);
    try std.testing.expectEqual(@as(u64, 1), evinfo.local_sent);
    try std.testing.expectEqual(@as(u64, 0), evinfo.remote_sent);

    // application + supervision tree (parent links)
    const args = Counter.Args{ .start = 7 };
    var child = supervisor.ChildSpec.worker(Counter, &args);
    child.id = "tree_child";
    const children = [_]supervisor.ChildSpec{child};
    const app = application.App{
        .name = "insp_app",
        .description = "inspect test app",
        .version = "1.2.3",
        .start_type = .transient,
        .env = &.{.{ .key = "insp_app.k", .value = "v" }},
        .spec = .{ .children = &children },
    };
    try application.ensureAllStarted(node_a, &.{app});
    const apps = try otp.inspect.applications(node_a, aa);
    try std.testing.expectEqual(@as(usize, 1), apps.len);
    try std.testing.expectEqualStrings("insp_app", apps[0].name);
    try std.testing.expectEqualStrings("running", apps[0].state);
    try std.testing.expectEqual(@as(u32, 1), apps[0].members);
    try std.testing.expect(apps[0].processes >= 2);
    try std.testing.expectEqualStrings("v", apps[0].env[0].value);
    const top = apps[0].top.?;
    const app_tree = try otp.inspect.tree(node_a, aa, top, 50);
    try std.testing.expect(app_tree.nodes.len >= 2);
    var found_child = false;
    var found_mem = false;
    for (app_tree.nodes) |tn| {
        if (tn.parent.eql(top) and !tn.pid.eql(top)) found_child = true;
        if (tn.memory_bytes > 0) found_mem = true;
    }
    try std.testing.expect(found_child);
    try std.testing.expect(found_mem);
    const top_info = (try otp.inspect.processInfo(node_a, aa, top)).?;
    try std.testing.expect(top_info.children.len >= 1);
    try application.stop(node_a, "insp_app", 3000);
    const apps2 = try otp.inspect.applications(node_a, aa);
    try std.testing.expectEqualStrings("loaded", apps2[0].state);

    // network snapshot from connected node_b
    const remote = node_b.dist.connect("127.0.0.1:49420") catch 0;
    if (remote != 0) {
        const netinfo = try otp.inspect.networkInfo(node_a, aa);
        try std.testing.expect(netinfo.connections.len >= 1);
        try std.testing.expect(std.mem.find(u8, netinfo.connections[0].name, "inspect_b") != null);
        const ni = try otp.inspect.nodeInfo(node_a, aa);
        try std.testing.expectEqual(@as(u32, 1), ni.peers);
    }
    const mods = try otp.inspect.modules(node_a, aa);
    _ = mods;

    // log ring: wrap, ordering, level filter
    node_a.log.enableRing(2);
    node_a.log.info("ring line {d}", .{1});
    node_a.log.info("ring line {d}", .{2});
    node_a.log.warn("ring line {d}", .{3});
    const ents = try otp.inspect.logs(node_a, aa, .debug, 10);
    try std.testing.expectEqual(@as(usize, 2), ents.len);
    try std.testing.expect(std.mem.find(u8, ents[0].line, "ring line 2") != null);
    try std.testing.expect(std.mem.find(u8, ents[1].line, "ring line 3") != null);
    const warns = try otp.inspect.logs(node_a, aa, .warn, 10);
    try std.testing.expectEqual(@as(usize, 1), warns.len);
    node_a.log.disableRing();

    // management helpers
    const victim = try CounterSrv.spawn(node_a, .{}, .{ .name = "victim" });
    otp.inspect.killProcess(node_a, victim);
    waitDead(node_a, victim);
    try std.testing.expect(!node_a.isAlive(victim));
    const calm = try CounterSrv.spawn(node_a, .{}, .{ .name = "calm" });
    otp.inspect.exitProcess(node_a, calm, .normal, "");
    sleepMs(20);
    try std.testing.expect(node_a.isAlive(calm));
    otp.inspect.exitProcess(node_a, calm, .crash, "boom");
    waitDead(node_a, calm);
    try std.testing.expect(!node_a.isAlive(calm));
}

test "observer: read endpoints, params, manage plane and app stop" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "observer_api@127.0.0.1");
    defer node.deinit();
    const pid = try CounterSrv.spawn(node, .{ .start = 2 }, .{ .name = "api_counter" });
    _ = try otp.events.registerEvent(node, "api.ev");

    const args = Counter.Args{ .start = 0 };
    var child = supervisor.ChildSpec.worker(Counter, &args);
    child.id = "api_child";
    const children = [_]supervisor.ChildSpec{child};
    const app = application.App{ .name = "api_app", .spec = .{ .children = &children } };
    try application.ensureAllStarted(node, &.{app});

    const addr = "127.0.0.1:49412";
    const server = try otp.observer.Server.start(node, .{ .listen = addr, .log_ring = 64 });
    defer server.deinit();

    var pid_buf: [64]u8 = undefined;
    const pid_text = try std.fmt.bufPrint(&pid_buf, "<0.{d}.{d}>", .{ pid.node, pid.id });
    var req_buf: [512]u8 = undefined;

    const plist = try httpRequest(ta, addr, try std.fmt.bufPrint(&req_buf, "GET /api/processes?name=api_counter&limit=5 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n", .{}));
    defer ta.free(plist);
    try std.testing.expect(std.mem.startsWith(u8, plist, "HTTP/1.1 200"));
    try std.testing.expect(std.mem.find(u8, plist, "api_counter") != null);
    try std.testing.expect(std.mem.find(u8, plist, "\"truncated\":false") != null);

    const trace_response = try httpRequest(ta, addr, try std.fmt.bufPrint(&req_buf, "GET /api/trace?pid={s}&limit=1 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n", .{pid_text}));
    defer ta.free(trace_response);
    try std.testing.expect(std.mem.startsWith(u8, trace_response, "HTTP/1.1 200"));
    try std.testing.expect(std.mem.find(u8, trace_response, "\"events\"") != null);
    const bad_trace = try httpRequest(ta, addr, "GET /api/trace?pid=1&limit=257 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(bad_trace);
    try std.testing.expect(std.mem.startsWith(u8, bad_trace, "HTTP/1.1 400"));
    const one = try httpRequest(ta, addr, try std.fmt.bufPrint(&req_buf, "GET /api/process?pid={s} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n", .{pid_text}));
    defer ta.free(one);
    try std.testing.expect(std.mem.startsWith(u8, one, "HTTP/1.1 200"));
    try std.testing.expect(std.mem.find(u8, one, "\"messages_in\"") != null);

    const missing = try httpRequest(ta, addr, "GET /api/process?pid=999999 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(missing);
    try std.testing.expect(std.mem.startsWith(u8, missing, "HTTP/1.1 404"));

    const no_pid = try httpRequest(ta, addr, "GET /api/process HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(no_pid);
    try std.testing.expect(std.mem.startsWith(u8, no_pid, "HTTP/1.1 400"));

    const apps_resp = try httpRequest(ta, addr, "GET /api/applications HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(apps_resp);
    try std.testing.expect(std.mem.find(u8, apps_resp, "\"name\":\"api_app\"") != null);
    try std.testing.expect(std.mem.find(u8, apps_resp, "\"state\":\"running\"") != null);

    const tree_resp = try httpRequest(ta, addr, "GET /api/tree?app=api_app HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(tree_resp);
    try std.testing.expect(std.mem.startsWith(u8, tree_resp, "HTTP/1.1 200"));
    try std.testing.expect(std.mem.find(u8, tree_resp, "supervisor") != null);
    const tree_404 = try httpRequest(ta, addr, "GET /api/tree?app=missing_app HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(tree_404);
    try std.testing.expect(std.mem.startsWith(u8, tree_404, "HTTP/1.1 404"));

    const evs = try httpRequest(ta, addr, "GET /api/events HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(evs);
    try std.testing.expect(std.mem.find(u8, evs, "api.ev") != null);
    const ev_one = try httpRequest(ta, addr, "GET /api/event?name=api.ev HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(ev_one);
    try std.testing.expect(std.mem.startsWith(u8, ev_one, "HTTP/1.1 200"));
    const ev_404 = try httpRequest(ta, addr, "GET /api/event?name=none HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(ev_404);
    try std.testing.expect(std.mem.startsWith(u8, ev_404, "HTTP/1.1 404"));

    const netr = try httpRequest(ta, addr, "GET /api/network HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(netr);
    try std.testing.expect(std.mem.find(u8, netr, "\"connections\"") != null);
    const modr = try httpRequest(ta, addr, "GET /api/modules HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(modr);
    try std.testing.expect(std.mem.startsWith(u8, modr, "HTTP/1.1 200"));
    const metr = try httpRequest(ta, addr, "GET /api/metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(metr);
    try std.testing.expect(std.mem.find(u8, metr, "\"sync_call_latency\"") != null);
    try std.testing.expect(std.mem.find(u8, metr, "\"arena_capacity_bytes\"") != null);
    const scrape = try httpRequest(ta, addr, "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(scrape);
    try std.testing.expect(std.mem.startsWith(u8, scrape, "HTTP/1.1 200"));
    try std.testing.expect(std.mem.find(u8, scrape, "text/plain; version=0.0.4") != null);
    try std.testing.expect(std.mem.find(u8, scrape, "# TYPE otpz_scheduler_busy_seconds_total counter") != null);
    try std.testing.expect(std.mem.find(u8, scrape, "otpz_sync_call_duration_seconds_bucket{le=\"+Inf\"}") != null);
    try std.testing.expect(std.mem.find(u8, metr, "\"counters\"") != null);
    const logsr = try httpRequest(ta, addr, "GET /api/logs?level=warn&limit=5 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(logsr);
    try std.testing.expect(std.mem.startsWith(u8, logsr, "HTTP/1.1 200"));
    const badlogs = try httpRequest(ta, addr, "GET /api/logs?level=bogus HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(badlogs);
    try std.testing.expect(std.mem.startsWith(u8, badlogs, "HTTP/1.1 400"));

    // unknown endpoint / bad level
    const unk = try httpRequest(ta, addr, "GET /api/nope HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(unk);
    try std.testing.expect(std.mem.startsWith(u8, unk, "HTTP/1.1 404"));
    const badlvl = try httpRequest(ta, addr, "PUT /api/log-level?level=bogus HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(badlvl);
    try std.testing.expect(std.mem.startsWith(u8, badlvl, "HTTP/1.1 400"));
    const badmethod = try httpRequest(ta, addr, "DELETE /api/log-level?level=info HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(badmethod);
    try std.testing.expect(std.mem.startsWith(u8, badmethod, "HTTP/1.1 405"));

    // app stop via API
    const stop_app = try httpRequest(ta, addr, "POST /api/applications/stop?name=api_app HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(stop_app);
    try std.testing.expect(std.mem.startsWith(u8, stop_app, "HTTP/1.1 200"));
    try std.testing.expect(!application.isRunning(node, "api_app"));
    const stop_missing = try httpRequest(ta, addr, "POST /api/applications/stop?name=missing HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(stop_missing);
    try std.testing.expect(std.mem.startsWith(u8, stop_missing, "HTTP/1.1 400"));

    // kill + exit via API
    const kill_r = try httpRequest(ta, addr, try std.fmt.bufPrint(&req_buf, "POST /api/process/kill?pid={s} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n", .{pid_text}));
    defer ta.free(kill_r);
    try std.testing.expect(std.mem.startsWith(u8, kill_r, "HTTP/1.1 200"));
    waitDead(node, pid);
    try std.testing.expect(!node.isAlive(pid));
    const victim2 = try CounterSrv.spawn(node, .{}, .{});
    const victim2_text = try std.fmt.bufPrint(&pid_buf, "<0.{d}.{d}>", .{ victim2.node, victim2.id });
    const exit_r = try httpRequest(ta, addr, try std.fmt.bufPrint(&req_buf, "POST /api/process/exit?pid={s}&reason=crash&msg=bye HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n", .{victim2_text}));
    defer ta.free(exit_r);
    try std.testing.expect(std.mem.startsWith(u8, exit_r, "HTTP/1.1 200"));
    waitDead(node, victim2);
    try std.testing.expect(!node.isAlive(victim2));
    const bad_exit = try httpRequest(ta, addr, try std.fmt.bufPrint(&req_buf, "POST /api/process/exit?pid={s}&reason=bogus HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n", .{victim2_text}));
    defer ta.free(bad_exit);
    try std.testing.expect(std.mem.startsWith(u8, bad_exit, "HTTP/1.1 400"));

    // read-only capabilities list
    const ro_addr = "127.0.0.1:49413";
    const ro = try otp.observer.Server.start(node, .{ .listen = ro_addr, .read_only = true, .log_ring = 32 });
    defer ro.deinit();
    const ro_caps = try httpRequest(ta, ro_addr, "GET /api/capabilities HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(ro_caps);
    try std.testing.expect(std.mem.find(u8, ro_caps, "\"read_only\":true") != null);
    try std.testing.expect(std.mem.find(u8, ro_caps, "manage.kill") == null);
    const ro_lvl = try httpRequest(ta, ro_addr, "PUT /api/log-level?level=info HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(ro_lvl);
    try std.testing.expect(std.mem.startsWith(u8, ro_lvl, "HTTP/1.1 403"));
}
// ---------------------------------------------------------------------------
// v0.1.0 increment 1: untrappable kill, timers, handle_continue/timeouts
// ---------------------------------------------------------------------------

test "runtime: kill is untrappable and propagates killed to links" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-kill");
    defer node.deinit();

    const T = struct {
        pub const State = struct { exits: u32 = 0, last_kind: ExitReason.Kind = .normal };
        pub const Request = union(enum) { report, link: Pid };
        pub const Reply = struct { exits: u32, kind: ExitReason.Kind };
        pub fn init(alloc: std.mem.Allocator, args: void) !State {
            _ = alloc;
            _ = args;
            return .{};
        }
        pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
            _ = from;
            _ = ref;
            switch (req) {
                .report => return .{ .reply = .{ .exits = state.exits, .kind = state.last_kind } },
                .link => |other| {
                    ctx.link(other);
                    return .{ .reply = .{ .exits = state.exits, .kind = state.last_kind } };
                },
            }
        }
        pub fn handle_exit(state: *State, ctx: *gen_server.Context, from: Pid, reason: ExitReason) !gen_server.CastAction {
            _ = ctx;
            _ = from;
            state.exits += 1;
            state.last_kind = reason.kind;
            return .ok;
        }
    };
    const TrapSrv = gen_server.Server(T);
    const trapper = try TrapSrv.start(node, {}, .{ .trap_exit = true, .name = "kill_trapper" });
    const victim = try CounterSrv.start(node, .{}, .{ .name = "kill_victim" });
    _ = try TrapSrv.call(node, trapper, .{ .link = victim }, 1000);

    node.kill(victim);
    waitDead(node, victim);
    try std.testing.expect(!node.isAlive(victim));

    var i: usize = 0;
    while (i < 2000) : (i += 1) {
        const rep = try TrapSrv.call(node, trapper, .report, 1000);
        if (rep.exits > 0) {
            try std.testing.expectEqual(ExitReason.Kind.killed, rep.kind);
            break;
        }
        sleepMs(1);
        if (i == 1999) return error.TestUnexpectedResult;
    }

    // A trapping process is still killed by Node.kill (no handle_exit).
    const trapper2 = try TrapSrv.start(node, {}, .{ .trap_exit = true, .name = "kill_trapper2" });
    node.kill(trapper2);
    waitDead(node, trapper2);
    try std.testing.expect(!node.isAlive(trapper2));
}

test "runtime: sendAfter, sendEvery and named timers" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-timers");
    defer node.deinit();

    const pid = try CounterSrv.start(node, .{}, .{ .name = "timer_target" });

    _ = try node.sendAfter(20, .{ .pid = pid }, Counter.Msg{ .add_async = 7 });
    var n: i64 = 0;
    var i: usize = 0;
    while (i < 2000) : (i += 1) {
        n = try CounterSrv.call(node, pid, .get, 1000);
        if (n >= 7) break;
        sleepMs(1);
    }
    try std.testing.expectEqual(@as(i64, 7), n);

    const cancelled = try node.sendAfter(200, .{ .pid = pid }, Counter.Msg{ .add_async = 100 });
    try std.testing.expect(node.cancelTimer(cancelled));
    try std.testing.expect(!node.cancelTimer(cancelled));
    sleepMs(60);
    try std.testing.expectEqual(@as(i64, 7), try CounterSrv.call(node, pid, .get, 1000));

    const target = otp.runtime.SendTarget{ .name = .{ .node = node.id, .name = "timer_target" } };
    _ = try node.startNamedTimer("tick", 15, target, Counter.Msg{ .add_async = 1 });
    const info = node.readNamedTimer("tick");
    try std.testing.expect(info != null);
    try std.testing.expectEqual(@as(u64, 15), info.?.interval_ms);
    i = 0;
    while (i < 2000) : (i += 1) {
        if (try CounterSrv.call(node, pid, .get, 1000) >= 9) break;
        sleepMs(1);
    }
    try std.testing.expect((try CounterSrv.call(node, pid, .get, 1000)) >= 9);
    try std.testing.expect(node.cancelNamedTimer("tick"));
    try std.testing.expect(!node.cancelNamedTimer("tick"));
    try std.testing.expect(node.readNamedTimer("tick") == null);

    const every = try node.sendEvery(10, .{ .pid = pid }, Counter.Msg{ .add_async = 1 });
    const before = try CounterSrv.call(node, pid, .get, 1000);
    i = 0;
    while (i < 2000) : (i += 1) {
        if (try CounterSrv.call(node, pid, .get, 1000) >= before + 2) break;
        sleepMs(1);
    }
    try std.testing.expect((try CounterSrv.call(node, pid, .get, 1000)) >= before + 2);
    try std.testing.expect(node.cancelTimer(every));
    sleepMs(20);
    const settled = try CounterSrv.call(node, pid, .get, 1000);
    sleepMs(40);
    try std.testing.expectEqual(settled, try CounterSrv.call(node, pid, .get, 1000));

    _ = try node.sendAfterByName(10, "timer_target", Counter.Msg{ .add_async = 5 });
    i = 0;
    while (i < 2000) : (i += 1) {
        if (try CounterSrv.call(node, pid, .get, 1000) >= settled + 5) break;
        sleepMs(1);
    }
    try std.testing.expect((try CounterSrv.call(node, pid, .get, 1000)) >= settled + 5);
}

test "gen_server: handle_continue and timeout actions" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-gs-continue");
    defer node.deinit();

    const S = struct {
        pub const Shared = struct { timeouts: std.atomic.Value(u32) = .init(0) };
        pub const State = struct { n: i64 = 0, shared: *Shared };
        pub const Args = *Shared;
        pub const Request = union(enum) { kick, get, arm: u32 };
        pub const Msg = union(enum) { bump, arm };
        pub const Reply = i64;
        pub fn init(alloc: std.mem.Allocator, args: Args) !State {
            _ = alloc;
            return .{ .shared = args };
        }
        pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
            _ = ctx;
            _ = from;
            _ = ref;
            switch (req) {
                .kick => {
                    state.n += 1;
                    return .{ .reply_continue = state.n };
                },
                .get => return .{ .reply = state.n },
                .arm => |ms| return .{ .reply_timeout = .{ .reply = state.n, .timeout_ms = ms } },
            }
        }
        pub fn handle_cast(state: *State, ctx: *gen_server.Context, msg: Msg) !gen_server.CastAction {
            _ = ctx;
            switch (msg) {
                .bump => {
                    state.n += 1;
                    return .continue_;
                },
                .arm => return .{ .timeout = 15 },
            }
        }
        pub fn handle_continue(state: *State, ctx: *gen_server.Context) !gen_server.CastAction {
            _ = ctx;
            state.n += 10;
            return .ok;
        }
        pub fn handle_timeout(state: *State, ctx: *gen_server.Context) !gen_server.CastAction {
            _ = ctx;
            state.n += 100;
            _ = state.shared.timeouts.fetchAdd(1, .monotonic);
            return .ok;
        }
    };
    const Srv = gen_server.Server(S);
    var shared = S.Shared{};
    const pid = try Srv.start(node, &shared, .{});

    try std.testing.expectEqual(@as(i64, 1), try Srv.call(node, pid, .kick, 1000));
    try std.testing.expectEqual(@as(i64, 11), try Srv.call(node, pid, .get, 1000));

    try std.testing.expect(Srv.cast(node, pid, .bump));
    try std.testing.expectEqual(@as(i64, 22), try Srv.call(node, pid, .get, 1000));

    _ = try Srv.call(node, pid, .{ .arm = 15 }, 1000);
    var i: usize = 0;
    while (i < 2000) : (i += 1) {
        if (shared.timeouts.load(.acquire) >= 1) break;
        sleepMs(1);
    }
    try std.testing.expect(shared.timeouts.load(.acquire) >= 1);
    try std.testing.expectEqual(@as(i64, 122), try Srv.call(node, pid, .get, 1000));

    try std.testing.expect(Srv.cast(node, pid, .arm));
    i = 0;
    while (i < 2000) : (i += 1) {
        if (shared.timeouts.load(.acquire) >= 2) break;
        sleepMs(1);
    }
    try std.testing.expect(shared.timeouts.load(.acquire) >= 2);
}

// ---------------------------------------------------------------------------
// v0.1.0 increment 1 (follow-up): kill, timer and gen_server coverage
// ---------------------------------------------------------------------------

test "runtime: kill skips queued messages, reports killed and works off-scheduler" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-kill-queue");
    defer node.deinit();

    const Queued = struct {
        pub const Shared = struct { handled: std.atomic.Value(u32) = .init(0) };
        pub const State = struct { shared: *Shared };
        pub const Args = *Shared;
        pub const Request = union(enum) { get };
        pub const Msg = union(enum) { bump };
        pub const Reply = u32;
        pub fn init(alloc: std.mem.Allocator, args: Args) !State {
            _ = alloc;
            return .{ .shared = args };
        }
        pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
            _ = ctx;
            _ = from;
            _ = ref;
            switch (req) {
                .get => return .{ .reply = state.shared.handled.load(.acquire) },
            }
        }
        pub fn handle_cast(state: *State, ctx: *gen_server.Context, msg: Msg) !gen_server.CastAction {
            _ = ctx;
            switch (msg) {
                .bump => _ = state.shared.handled.fetchAdd(1, .monotonic),
            }
            return .ok;
        }
    };
    const QueuedSrv = gen_server.Server(Queued);
    const Driver = struct {
        pub const State = struct { victim: Pid };
        pub const Args = struct { victim: Pid };
        pub const Request = void;
        pub const Reply = u32;
        pub fn init(alloc: std.mem.Allocator, args: Args) !State {
            _ = alloc;
            return .{ .victim = args.victim };
        }
        pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: void) !gen_server.CallAction(Reply) {
            _ = from;
            _ = ref;
            _ = req;
            var i: usize = 0;
            while (i < 5) : (i += 1) {
                _ = QueuedSrv.cast(ctx.node, state.victim, .bump);
            }
            // Same scheduler turn: the kill stop request is prepended ahead of
            // the queued casts, so the victim never handles them.
            ctx.node.kill(state.victim);
            return .{ .reply = 0 };
        }
    };
    const DriverSrv = gen_server.Server(Driver);

    var shared = Queued.Shared{};
    const victim = try QueuedSrv.start(node, &shared, .{ .name = "queued_victim" });
    const driver = try DriverSrv.start(node, .{ .victim = victim }, .{});
    _ = try DriverSrv.call(node, driver, {}, 1000);
    waitDead(node, victim);
    try std.testing.expect(!node.isAlive(victim));
    try std.testing.expectEqual(@as(u32, 0), shared.handled.load(.acquire));

    // Monitors observe the exit reason as killed.
    const WatcherSrv = gen_server.Server(Watcher);
    const watcher = try WatcherSrv.start(node, {}, .{});
    const victim2 = try CounterSrv.start(node, .{}, .{ .name = "kill_monitored" });
    const ref = node.monitor(watcher, victim2);
    try std.testing.expect(ref != 0);
    node.kill(victim2);
    waitDead(node, victim2);
    var downs: u32 = 0;
    var i: usize = 0;
    while (i < 2000) : (i += 1) {
        const rep = try WatcherSrv.call(node, watcher, .report, 1000);
        defer otp.edf.deinit(@TypeOf(rep), ta, rep);
        if (rep.downs > 0) {
            try std.testing.expectEqual(victim2, rep.from);
            try std.testing.expectEqual(ExitReason.Kind.killed, rep.kind);
            downs = rep.downs;
            break;
        }
        sleepMs(1);
    }
    try std.testing.expectEqual(@as(u32, 1), downs);

    // Kill from a worker thread goes through the ingress queue.
    const trapped = try CounterSrv.start(node, .{}, .{ .trap_exit = true });
    const Killer = struct {
        node: *Node,
        pid: Pid,
        fn run(self: @This()) void {
            self.node.kill(self.pid);
        }
    };
    const t = try std.Thread.spawn(.{ .allocator = ta, .stack_size = 1024 * 1024 }, Killer.run, .{Killer{ .node = node, .pid = trapped }});
    t.join();
    waitDead(node, trapped);
    try std.testing.expect(!node.isAlive(trapped));

    // Unknown, remote and already-dead pids are safe no-ops.
    node.kill(Pid.zero);
    node.kill(Pid{ .node = 999, .id = 1 });
    node.kill(trapped);
    try std.testing.expect(!node.isAlive(Pid{ .node = 999, .id = 1 }));
}

test "runtime: timers - delayed first fire, replacement and name resolution" {
    const ta = std.testing.allocator;
    const node = try Node.init(ta, std.testing.io, "test-timers-edge", .{ .manual_clock = true, .log_sink = .none });
    defer node.deinit();

    const pid = try CounterSrv.start(node, .{}, .{ .name = "timer_edge" });
    const target = runtime.SendTarget{ .pid = pid };

    // startTimer: first fire after 200 ms, then every 15 ms.
    _ = try node.startTimer("delayed", 200, 15, target, Counter.Msg{ .add_async = 1 });
    const info = node.readNamedTimer("delayed").?;
    try std.testing.expectEqual(@as(u64, 15), info.interval_ms);
    try std.testing.expectEqual(200, info.remaining_ms);
    try node.advanceClock(199);
    try std.testing.expectEqual(1, node.readNamedTimer("delayed").?.remaining_ms);
    try std.testing.expectEqual(0, try CounterSrv.call(node, pid, .get, 1000));
    try node.advanceClock(1);
    try std.testing.expectEqual(1, try CounterSrv.call(node, pid, .get, 1000));
    try node.advanceClock(150);
    try std.testing.expectEqual(2, try CounterSrv.call(node, pid, .get, 1000));
    try std.testing.expectEqual(15, node.readNamedTimer("delayed").?.remaining_ms);
    try std.testing.expect(node.cancelNamedTimer("delayed"));
    const settled = try CounterSrv.call(node, pid, .get, 1000);
    try node.advanceClock(1000);
    try std.testing.expectEqual(settled, try CounterSrv.call(node, pid, .get, 1000));
    try std.testing.expect(!node.cancelNamedTimer("missing"));

    // Replacing a named timer destroys the old one immediately.
    const old_ref = try node.startTimer("replace", 1000, 10, target, Counter.Msg{ .add_async = 1000 });
    try std.testing.expectEqual(old_ref, node.readNamedTimer("replace").?.id);
    const new_ref = try node.startNamedTimer("replace", 10, target, Counter.Msg{ .add_async = 1 });
    try std.testing.expect(new_ref != old_ref);
    const rep = node.readNamedTimer("replace").?;
    try std.testing.expectEqual(new_ref, rep.id);
    try std.testing.expectEqual(@as(u64, 10), rep.interval_ms);
    try node.advanceClock(10);
    try std.testing.expect(node.cancelNamedTimer("replace"));
    const after_rep = try CounterSrv.call(node, pid, .get, 1000);
    try node.advanceClock(1000);
    try std.testing.expectEqual(after_rep, try CounterSrv.call(node, pid, .get, 1000));
    // Only the replacement (+1 per tick) fired, never the old +1000 timer.
    try std.testing.expectEqual(settled + 1, after_rep);

    // sendAfterByName resolves the registered name when the timer fires.
    _ = try node.sendAfterByName(20, "late_name", Counter.Msg{ .add_async = 4 });
    const late = try CounterSrv.start(node, .{}, .{ .name = "late_name" });
    try node.advanceClock(20);
    try std.testing.expectEqual(@as(i64, 4), try CounterSrv.call(node, late, .get, 1000));

    // A missing named target drops the message instead of crashing.
    const drops_before = node.snapshot().drops;
    _ = try node.sendAfterByName(10, "no_such_name", Counter.Msg{ .add_async = 1 });
    try node.advanceClock(10);
    try std.testing.expect(node.snapshot().drops > drops_before);

    // Recurring timers duplicate the encoded payload on every fire.
    const Payload = struct {
        pub const State = struct { count: u32 = 0, last_len: usize = 0 };
        pub const Request = union(enum) { report };
        pub const Msg = union(enum) { note: []const u8 };
        pub const Reply = struct { count: u32, last_len: usize };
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
                .report => return .{ .reply = .{ .count = state.count, .last_len = state.last_len } },
            }
        }
        pub fn handle_cast(state: *State, ctx: *gen_server.Context, msg: Msg) !gen_server.CastAction {
            _ = ctx;
            switch (msg) {
                .note => |s| {
                    state.count += 1;
                    state.last_len = s.len;
                },
            }
            return .ok;
        }
    };
    const PayloadSrv = gen_server.Server(Payload);
    const ppid = try PayloadSrv.start(node, {}, .{});
    _ = try node.startNamedTimer("payload_timer", 10, .{ .pid = ppid }, Payload.Msg{ .note = "hello" });
    try node.advanceClock(10);
    try node.advanceClock(10);
    try std.testing.expect(node.cancelNamedTimer("payload_timer"));
    const final_rep = try PayloadSrv.call(node, ppid, .report, 1000);
    try std.testing.expectEqual(2, final_rep.count);
    try std.testing.expectEqual(@as(usize, 5), final_rep.last_len);
}

test "runtime: timers from worker threads and gen_server context wrappers" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-timers-thread");
    defer node.deinit();
    const pid = try CounterSrv.start(node, .{}, .{ .name = "thread_timer_target" });

    const Scheduler = struct {
        node: *Node,
        pid: Pid,
        out: *otp.Ref,
        fn run(self: @This()) void {
            self.out.* = self.node.sendAfter(10, .{ .pid = self.pid }, Counter.Msg{ .add_async = 3 }) catch 0;
            _ = self.node.startNamedTimer("thread_named", 15, .{ .pid = self.pid }, Counter.Msg{ .add_async = 1 }) catch {};
        }
    };
    var threaded_id: otp.Ref = 0;
    const t1 = try std.Thread.spawn(.{ .allocator = ta, .stack_size = 1024 * 1024 }, Scheduler.run, .{Scheduler{ .node = node, .pid = pid, .out = &threaded_id }});
    t1.join();
    try std.testing.expect(threaded_id != 0);
    var i: usize = 0;
    while (i < 2000) : (i += 1) {
        if ((try CounterSrv.call(node, pid, .get, 1000)) >= 4) break;
        sleepMs(1);
    }
    try std.testing.expect((try CounterSrv.call(node, pid, .get, 1000)) >= 4);
    const info = node.readNamedTimer("thread_named");
    try std.testing.expect(info != null);
    try std.testing.expectEqual(@as(u64, 15), info.?.interval_ms);

    const Canceller = struct {
        node: *Node,
        pid: Pid,
        fn run(self: @This()) void {
            _ = self.node.cancelNamedTimer("thread_named");
            _ = self.node.sendAfter(10, .{ .pid = self.pid }, Counter.Msg{ .add_async = 5 }) catch {};
        }
    };
    const t2 = try std.Thread.spawn(.{ .allocator = ta, .stack_size = 1024 * 1024 }, Canceller.run, .{Canceller{ .node = node, .pid = pid }});
    t2.join();
    try std.testing.expect(node.readNamedTimer("thread_named") == null);
    const before = try CounterSrv.call(node, pid, .get, 1000);
    i = 0;
    while (i < 2000) : (i += 1) {
        if ((try CounterSrv.call(node, pid, .get, 1000)) >= before + 5) break;
        sleepMs(1);
    }
    try std.testing.expect((try CounterSrv.call(node, pid, .get, 1000)) >= before + 5);

    // gen_server Context timer wrappers.
    const CtxTimers = struct {
        pub const State = struct { n: u32 = 0, every: otp.Ref = 0 };
        pub const Request = union(enum) { one_shot, every, stop_every, named, named_info, cancel_named, get };
        pub const Msg = union(enum) { bump };
        pub const Reply = union(enum) { n: u32, ok: bool, info: ?runtime.TimerInfo };
        pub fn init(alloc: std.mem.Allocator, args: void) !State {
            _ = alloc;
            _ = args;
            return .{};
        }
        pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
            _ = from;
            _ = ref;
            switch (req) {
                .one_shot => {
                    _ = try ctx.sendAfter(ctx.selfPid(), 10, Msg{ .bump = {} });
                    return .{ .reply = .{ .ok = true } };
                },
                .every => {
                    state.every = try ctx.sendEvery(ctx.selfPid(), 10, Msg{ .bump = {} });
                    return .{ .reply = .{ .ok = true } };
                },
                .stop_every => return .{ .reply = .{ .ok = ctx.cancelTimer(state.every) } },
                .named => {
                    _ = try ctx.startNamedTimer("ctx_named", 15, Msg{ .bump = {} });
                    return .{ .reply = .{ .ok = true } };
                },
                .named_info => return .{ .reply = .{ .info = ctx.readNamedTimer("ctx_named") } },
                .cancel_named => return .{ .reply = .{ .ok = ctx.cancelNamedTimer("ctx_named") } },
                .get => return .{ .reply = .{ .n = state.n } },
            }
        }
        pub fn handle_cast(state: *State, ctx: *gen_server.Context, msg: Msg) !gen_server.CastAction {
            _ = ctx;
            switch (msg) {
                .bump => state.n += 1,
            }
            return .ok;
        }
    };
    const CtxSrv = gen_server.Server(CtxTimers);
    const cpid = try CtxSrv.start(node, {}, .{});
    try std.testing.expect((try CtxSrv.call(node, cpid, .one_shot, 1000)).ok);
    i = 0;
    while (i < 2000) : (i += 1) {
        if ((try CtxSrv.call(node, cpid, .get, 1000)).n >= 1) break;
        sleepMs(1);
    }
    try std.testing.expect((try CtxSrv.call(node, cpid, .get, 1000)).n >= 1);

    try std.testing.expect((try CtxSrv.call(node, cpid, .every, 1000)).ok);
    i = 0;
    while (i < 2000) : (i += 1) {
        if ((try CtxSrv.call(node, cpid, .get, 1000)).n >= 3) break;
        sleepMs(1);
    }
    try std.testing.expect((try CtxSrv.call(node, cpid, .stop_every, 1000)).ok);
    try std.testing.expect(!(try CtxSrv.call(node, cpid, .stop_every, 1000)).ok);
    sleepMs(30);
    const stopped_n = (try CtxSrv.call(node, cpid, .get, 1000)).n;
    sleepMs(30);
    try std.testing.expectEqual(stopped_n, (try CtxSrv.call(node, cpid, .get, 1000)).n);

    try std.testing.expect((try CtxSrv.call(node, cpid, .named, 1000)).ok);
    const nl = (try CtxSrv.call(node, cpid, .named_info, 1000)).info;
    try std.testing.expect(nl != null);
    try std.testing.expectEqual(@as(u64, 15), nl.?.interval_ms);
    try std.testing.expect(nl.?.id != 0);
    try std.testing.expect((try CtxSrv.call(node, cpid, .cancel_named, 1000)).ok);
    try std.testing.expect((try CtxSrv.call(node, cpid, .named_info, 1000)).info == null);
}

test "gen_server: idle timeout cancellation, noreply_timeout and handle_info timeout" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-gs-timeout-edge");
    defer node.deinit();

    const S = struct {
        pub const Shared = struct { timeouts: std.atomic.Value(u32) = .init(0) };
        pub const State = struct { n: i64 = 0, shared: *Shared };
        pub const Args = *Shared;
        pub const Request = union(enum) { arm: u32, deferred_arm: u32, get };
        pub const Msg = union(enum) { touch, arm: u32 };
        pub const Reply = i64;
        pub fn init(alloc: std.mem.Allocator, args: Args) !State {
            _ = alloc;
            return .{ .shared = args };
        }
        pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
            switch (req) {
                .arm => |ms| return .{ .reply_timeout = .{ .reply = state.n, .timeout_ms = ms } },
                .deferred_arm => |ms| {
                    _ = ctx.replyTo(from, ref, state.n);
                    return .{ .noreply_timeout = .{ .timeout_ms = ms } };
                },
                .get => return .{ .reply = state.n },
            }
        }
        pub fn handle_info(state: *State, ctx: *gen_server.Context, from: Pid, msg: Msg) !gen_server.CastAction {
            _ = ctx;
            _ = from;
            switch (msg) {
                .touch => {
                    state.n += 1;
                    return .ok;
                },
                .arm => |ms| return .{ .timeout = ms },
            }
        }
        pub fn handle_cast(state: *State, ctx: *gen_server.Context, msg: Msg) !gen_server.CastAction {
            _ = ctx;
            _ = state;
            _ = msg;
            return .ok;
        }
        pub fn handle_timeout(state: *State, ctx: *gen_server.Context) !gen_server.CastAction {
            _ = ctx;
            state.n += 100;
            _ = state.shared.timeouts.fetchAdd(1, .monotonic);
            return .ok;
        }
    };
    const Srv = gen_server.Server(S);
    var shared = S.Shared{};
    const pid = try Srv.start(node, &shared, .{});

    // A message arriving before the deadline cancels the idle timeout.
    _ = try Srv.call(node, pid, .{ .arm = 250 }, 1000);
    sleepMs(20);
    try std.testing.expect(Srv.sendMsg(node, pid, .touch));
    sleepMs(300);
    try std.testing.expectEqual(@as(i64, 1), try Srv.call(node, pid, .get, 1000));
    try std.testing.expectEqual(@as(u32, 0), shared.timeouts.load(.acquire));

    // noreply_timeout replies through ctx.replyTo and still arms the timeout.
    try std.testing.expectEqual(@as(i64, 1), try Srv.call(node, pid, .{ .deferred_arm = 15 }, 1000));
    var i: usize = 0;
    while (i < 2000) : (i += 1) {
        if (shared.timeouts.load(.acquire) >= 1) break;
        sleepMs(1);
    }
    try std.testing.expectEqual(@as(u32, 1), shared.timeouts.load(.acquire));
    try std.testing.expectEqual(@as(i64, 101), try Srv.call(node, pid, .get, 1000));

    // handle_info returning .timeout arms the idle timeout.
    try std.testing.expect(Srv.sendMsg(node, pid, .{ .arm = 15 }));
    i = 0;
    while (i < 2000) : (i += 1) {
        if (shared.timeouts.load(.acquire) >= 2) break;
        sleepMs(1);
    }
    try std.testing.expectEqual(@as(u32, 2), shared.timeouts.load(.acquire));
    try std.testing.expectEqual(@as(i64, 201), try Srv.call(node, pid, .get, 1000));
}

test "gen_server: handle_continue chains, stop/timeout and absent handle_timeout" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-gs-continue-chain");
    defer node.deinit();

    const Chain = struct {
        const Mode = enum { chain, stop, timeout };
        pub const Shared = struct { timeouts: std.atomic.Value(u32) = .init(0) };
        pub const State = struct { n: u32 = 0, remaining: u32 = 0, mode: Mode = .chain, shared: *Shared };
        pub const Args = *Shared;
        pub const Request = union(enum) { get };
        pub const Msg = union(enum) { chain, stop_continue, timeout_continue };
        pub const Reply = u32;
        pub fn init(alloc: std.mem.Allocator, args: Args) !State {
            _ = alloc;
            return .{ .shared = args };
        }
        pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
            _ = ctx;
            _ = from;
            _ = ref;
            switch (req) {
                .get => return .{ .reply = state.n },
            }
        }
        pub fn handle_cast(state: *State, ctx: *gen_server.Context, msg: Msg) !gen_server.CastAction {
            _ = ctx;
            switch (msg) {
                .chain => {
                    state.mode = .chain;
                    state.remaining = 3;
                    return .continue_;
                },
                .stop_continue => {
                    state.mode = .stop;
                    return .continue_;
                },
                .timeout_continue => {
                    state.mode = .timeout;
                    return .continue_;
                },
            }
        }
        pub fn handle_continue(state: *State, ctx: *gen_server.Context) !gen_server.CastAction {
            _ = ctx;
            state.n += 1;
            switch (state.mode) {
                .chain => {
                    if (state.remaining > 1) {
                        state.remaining -= 1;
                        return .continue_;
                    }
                    return .ok;
                },
                .stop => return .{ .stop = ExitReason.shutdown },
                .timeout => return .{ .timeout = 15 },
            }
        }
        pub fn handle_timeout(state: *State, ctx: *gen_server.Context) !gen_server.CastAction {
            _ = ctx;
            _ = state.shared.timeouts.fetchAdd(1, .monotonic);
            return .ok;
        }
    };
    const ChainSrv = gen_server.Server(Chain);
    var shared = Chain.Shared{};
    const pid = try ChainSrv.start(node, &shared, .{});

    try std.testing.expect(ChainSrv.cast(node, pid, .chain));
    try std.testing.expectEqual(@as(u32, 3), try ChainSrv.call(node, pid, .get, 1000));

    try std.testing.expect(ChainSrv.cast(node, pid, .timeout_continue));
    var i: usize = 0;
    while (i < 2000) : (i += 1) {
        if (shared.timeouts.load(.acquire) >= 1) break;
        sleepMs(1);
    }
    try std.testing.expectEqual(@as(u32, 1), shared.timeouts.load(.acquire));
    try std.testing.expectEqual(@as(u32, 4), try ChainSrv.call(node, pid, .get, 1000));

    try std.testing.expect(ChainSrv.cast(node, pid, .stop_continue));
    waitDead(node, pid);
    try std.testing.expect(!node.isAlive(pid));
    try std.testing.expectEqual(@as(u32, 1), shared.timeouts.load(.acquire));

    // CastAction.timeout without a handle_timeout declaration is a safe no-op.
    const NoTimeout = struct {
        pub const State = struct { n: u32 = 0 };
        pub const Request = union(enum) { get };
        pub const Msg = union(enum) { arm };
        pub const Reply = u32;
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
                .get => return .{ .reply = state.n },
            }
        }
        pub fn handle_cast(state: *State, ctx: *gen_server.Context, msg: Msg) !gen_server.CastAction {
            _ = ctx;
            _ = state;
            switch (msg) {
                .arm => return .{ .timeout = 10 },
            }
        }
    };
    const NoTimeoutSrv = gen_server.Server(NoTimeout);
    const nt = try NoTimeoutSrv.start(node, {}, .{});
    try std.testing.expect(NoTimeoutSrv.cast(node, nt, .arm));
    sleepMs(40);
    try std.testing.expectEqual(@as(u32, 0), try NoTimeoutSrv.call(node, nt, .get, 1000));
    try std.testing.expect(node.isAlive(nt));
}

test "observer: kill endpoint kills trap_exit process and read-only rejects kill" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "observer_kill@127.0.0.1");
    defer node.deinit();
    const trap = try CounterSrv.start(node, .{}, .{ .trap_exit = true, .name = "obs_trapexit" });
    const trap2 = try CounterSrv.start(node, .{}, .{ .trap_exit = true, .name = "obs_trapexit2" });

    const addr = "127.0.0.1:49420";
    const server = try otp.observer.Server.start(node, .{ .listen = addr, .log_ring = 32 });
    defer server.deinit();
    const ro_addr = "127.0.0.1:49421";
    const ro = try otp.observer.Server.start(node, .{ .listen = ro_addr, .read_only = true, .log_ring = 32 });
    defer ro.deinit();

    var pid_buf: [64]u8 = undefined;
    var req_buf: [512]u8 = undefined;
    const trap_text = try std.fmt.bufPrint(&pid_buf, "<0.{d}.{d}>", .{ trap.node, trap.id });
    const kill_r = try httpRequest(ta, addr, try std.fmt.bufPrint(&req_buf, "POST /api/process/kill?pid={s} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n", .{trap_text}));
    defer ta.free(kill_r);
    try std.testing.expect(std.mem.startsWith(u8, kill_r, "HTTP/1.1 200"));
    waitDead(node, trap);
    try std.testing.expect(!node.isAlive(trap));

    var pid_buf2: [64]u8 = undefined;
    const trap2_text = try std.fmt.bufPrint(&pid_buf2, "<0.{d}.{d}>", .{ trap2.node, trap2.id });
    const exit_r = try httpRequest(ta, addr, try std.fmt.bufPrint(&req_buf, "POST /api/process/exit?pid={s}&reason=killed HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n", .{trap2_text}));
    defer ta.free(exit_r);
    try std.testing.expect(std.mem.startsWith(u8, exit_r, "HTTP/1.1 200"));
    waitDead(node, trap2);
    try std.testing.expect(!node.isAlive(trap2));

    const ro_kill = try httpRequest(ta, ro_addr, try std.fmt.bufPrint(&req_buf, "POST /api/process/kill?pid={s} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n", .{trap2_text}));
    defer ta.free(ro_kill);
    try std.testing.expect(std.mem.startsWith(u8, ro_kill, "HTTP/1.1 403"));

    const bad_pid = try httpRequest(ta, addr, "POST /api/process/kill?pid=nope HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer ta.free(bad_pid);
    try std.testing.expect(std.mem.startsWith(u8, bad_pid, "HTTP/1.1 400"));
    const gone = try httpRequest(ta, addr, try std.fmt.bufPrint(&req_buf, "POST /api/process/kill?pid={s} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n", .{trap_text}));
    defer ta.free(gone);
    try std.testing.expect(std.mem.startsWith(u8, gone, "HTTP/1.1 404"));
}

// ---------------------------------------------------------------------------
// v0.1.0 increment 2: reductions, priorities, selective receive, stacks
// ---------------------------------------------------------------------------

var inc2_progress = std.atomic.Value(u32).init(0);
var inc2_hold_entered = std.atomic.Value(bool).init(false);

const Inc2BlastRec = struct {
    pub const State = struct { count: u32 = 0 };
    pub const Request = void;
    pub const Reply = void;
    pub const Msg = u32;

    pub fn init(alloc: std.mem.Allocator, args: void) !State {
        _ = .{ alloc, args };
        return .{};
    }

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        _ = .{ state, ctx, from, ref, req };
        return .{ .reply = {} };
    }

    pub fn handle_info(state: *State, ctx: *gen_server.Context, from: Pid, msg: Msg) !gen_server.CastAction {
        _ = .{ state, ctx, from, msg };
        state.count += 1;
        _ = inc2_progress.fetchAdd(1, .monotonic);
        return .ok;
    }
};
const Inc2BlastRecSrv = gen_server.Server(Inc2BlastRec);

const Inc2Blaster = struct {
    pub const State = struct { saw_progress: bool = false };
    pub const Request = struct { to: Pid, n: u32 };
    pub const Reply = bool;
    pub const Msg = void;

    pub fn init(alloc: std.mem.Allocator, args: void) !State {
        _ = .{ alloc, args };
        return .{};
    }

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        _ = .{ ctx, from, ref };
        state.saw_progress = false;
        var i: u32 = 0;
        while (i < req.n) : (i += 1) {
            _ = runtime.send(req.to, i);
            if (inc2_progress.load(.monotonic) > 0) state.saw_progress = true;
        }
        return .{ .reply = state.saw_progress };
    }
};
const Inc2BlasterSrv = gen_server.Server(Inc2Blaster);

const Inc2Spinner = struct {
    pub const State = struct { saw_progress: bool = false };
    pub const Request = struct { to: Pid, n: u32 };
    pub const Reply = bool;
    pub const Msg = void;

    pub fn init(alloc: std.mem.Allocator, args: void) !State {
        _ = .{ alloc, args };
        return .{};
    }

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        _ = .{ from, ref };
        state.saw_progress = false;
        var i: u32 = 0;
        while (i < req.n) : (i += 1) {
            _ = runtime.send(req.to, i);
            runtime.bumpReductions(ctx.node, 8);
            if (inc2_progress.load(.monotonic) > 0) state.saw_progress = true;
        }
        return .{ .reply = state.saw_progress };
    }
};
const Inc2SpinnerSrv = gen_server.Server(Inc2Spinner);

test "runtime: reduction budget preempts busy senders" {
    const ta = std.testing.allocator;
    inc2_progress.store(0, .monotonic);
    const node = try Node.init(ta, std.testing.io, "test-reductions", .{ .log_sink = .none, .log_level = .err, .reduction_budget = 8 });
    defer node.deinit();
    const rec = try Inc2BlastRecSrv.spawn(node, {}, .{});
    const blaster = try Inc2BlasterSrv.spawn(node, {}, .{});
    try std.testing.expect(try Inc2BlasterSrv.call(node, blaster, .{ .to = rec, .n = 200 }, 2000));

    const node0 = try Node.init(ta, std.testing.io, "test-reductions-off", .{ .log_sink = .none, .log_level = .err, .reduction_budget = 0 });
    defer node0.deinit();
    inc2_progress.store(0, .monotonic);
    const rec0 = try Inc2BlastRecSrv.spawn(node0, {}, .{});
    const blaster0 = try Inc2BlasterSrv.spawn(node0, {}, .{});
    try std.testing.expect(!try Inc2BlasterSrv.call(node0, blaster0, .{ .to = rec0, .n = 50 }, 2000));

    // Explicit bumpReductions from a user loop stays cooperative.
    const node1 = try Node.init(ta, std.testing.io, "test-reductions-bump", .{ .log_sink = .none, .log_level = .err, .reduction_budget = 16 });
    defer node1.deinit();
    inc2_progress.store(0, .monotonic);
    const rec1 = try Inc2BlastRecSrv.spawn(node1, {}, .{});
    const spinner = try Inc2SpinnerSrv.spawn(node1, {}, .{});
    try std.testing.expect(try Inc2SpinnerSrv.call(node1, spinner, .{ .to = rec1, .n = 100 }, 2000));
}

const Inc2Recorder = struct {
    pub const State = struct { order: u64 = 0, count: u32 = 0 };
    pub const Request = union(enum) { hold, get_order, reset };
    pub const Reply = u64;
    pub const Msg = u8;

    pub fn init(alloc: std.mem.Allocator, args: void) !State {
        _ = .{ alloc, args };
        return .{};
    }

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        _ = .{ from, ref };
        switch (req) {
            .hold => {
                inc2_hold_entered.store(true, .release);
                runtime.sleep(ctx.node, 200);
                inc2_hold_entered.store(false, .release);
                return .{ .reply = 0 };
            },
            .get_order => return .{ .reply = state.order },
            .reset => {
                state.order = 0;
                state.count = 0;
                return .{ .reply = 0 };
            },
        }
    }

    pub fn handle_cast(state: *State, ctx: *gen_server.Context, msg: Msg) !gen_server.CastAction {
        _ = state;
        if (msg == 0) {
            inc2_hold_entered.store(true, .release);
            runtime.sleep(ctx.node, 200);
            inc2_hold_entered.store(false, .release);
        }
        return .ok;
    }

    pub fn handle_info(state: *State, ctx: *gen_server.Context, from: Pid, msg: Msg) !gen_server.CastAction {
        _ = .{ ctx, from };
        if (state.count < 16) {
            const shift: u6 = @intCast(state.count * 4);
            state.order |= @as(u64, msg & 0x0f) << shift;
            state.count += 1;
        }
        return .ok;
    }
};
const Inc2RecorderSrv = gen_server.Server(Inc2Recorder);

fn inc2_start_hold(node: *Node, pid: Pid) void {
    inc2_hold_entered.store(false, .release);
    _ = Inc2RecorderSrv.cast(node, pid, @as(u8, 0));
    var spins: usize = 0;
    while (!inc2_hold_entered.load(.acquire) and spins < 2000) : (spins += 1) sleepMs(1);
    std.debug.assert(inc2_hold_entered.load(.acquire));
}

fn inc2_wait_hold_end() void {
    var spins: usize = 0;
    while (inc2_hold_entered.load(.acquire) and spins < 2000) : (spins += 1) sleepMs(1);
    std.debug.assert(!inc2_hold_entered.load(.acquire));
}

fn inc2_expect_packed(bits: u64, tags: []const u8) !void {
    for (tags, 0..) |tag, i| {
        const got: u8 = @intCast((bits >> @intCast(i * 4)) & 0x0f);
        try std.testing.expectEqual(tag, got);
    }
}

test "runtime: mailbox priorities are delivered max->low, FIFO per lane" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-priority");
    defer node.deinit();
    const rec = try Inc2RecorderSrv.spawn(node, {}, .{});
    inc2_start_hold(node, rec);
    try std.testing.expect(runtime.sendPriority(rec, @as(u8, 1), .low));
    try std.testing.expect(runtime.sendPriority(rec, @as(u8, 2), .normal));
    try std.testing.expect(runtime.sendPriority(rec, @as(u8, 3), .high));
    try std.testing.expect(runtime.sendPriority(rec, @as(u8, 4), .max));
    try std.testing.expect(runtime.sendPriority(rec, @as(u8, 5), .low));
    try std.testing.expect(runtime.sendPriority(rec, @as(u8, 6), .normal));
    inc2_wait_hold_end();
    sleepMs(30);
    const order = try Inc2RecorderSrv.call(node, rec, .get_order, 1000);
    try inc2_expect_packed(order, &.{ 4, 3, 2, 6, 1, 5 });
}

const Inc2HighSender = struct {
    pub const State = struct {};
    pub const Request = struct { to: Pid, tag: u8 };
    pub const Reply = void;
    pub const Msg = u8;

    pub fn init(alloc: std.mem.Allocator, args: void) !State {
        _ = .{ alloc, args };
        return .{};
    }

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        _ = .{ state, ctx, from, ref };
        _ = runtime.send(req.to, req.tag);
        return .{ .reply = {} };
    }
};
const Inc2HighSenderSrv = gen_server.Server(Inc2HighSender);

test "runtime: SpawnOptions.send_priority sets default send priority" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-send-prio");
    defer node.deinit();
    const rec = try Inc2RecorderSrv.spawn(node, {}, .{});
    const sender = try Inc2HighSenderSrv.spawn(node, {}, .{ .send_priority = .high });
    inc2_start_hold(node, rec);
    try std.testing.expect(runtime.sendPriority(rec, @as(u8, 1), .normal));
    try Inc2HighSenderSrv.call(node, sender, .{ .to = rec, .tag = 9 }, 1000);
    inc2_wait_hold_end();
    sleepMs(30);
    const order = try Inc2RecorderSrv.call(node, rec, .get_order, 1000);
    try inc2_expect_packed(order, &.{ 9, 1 });
}

test "runtime: mailbox overflow policies and per-process bounds" {
    const ta = std.testing.allocator;
    const node = try Node.init(ta, std.testing.io, "test-overflow", .{ .log_sink = .none, .log_level = .err, .mailbox_max = 2, .mailbox_overflow = .drop_oldest });
    defer node.deinit();
    const rec = try Inc2RecorderSrv.spawn(node, {}, .{});
    inc2_start_hold(node, rec);
    try std.testing.expect(runtime.sendPriority(rec, @as(u8, 1), .normal));
    try std.testing.expect(runtime.sendPriority(rec, @as(u8, 2), .normal));
    try std.testing.expect(runtime.sendPriority(rec, @as(u8, 3), .high)); // evicts low/normal head (1)
    try std.testing.expect(runtime.sendPriority(rec, @as(u8, 4), .high)); // evicts remaining lowest (2)
    try std.testing.expectEqual(@as(u64, 2), node.snapshot().drops);
    inc2_wait_hold_end();
    sleepMs(30);
    const order = try Inc2RecorderSrv.call(node, rec, .get_order, 1000);
    try inc2_expect_packed(order, &.{ 3, 4 });

    // drop_new keeps the old messages and reports failure.
    const node2 = try Node.init(ta, std.testing.io, "test-overflow-drop", .{ .log_sink = .none, .log_level = .err, .mailbox_max = 1, .mailbox_overflow = .drop_new });
    defer node2.deinit();
    const rec2 = try Inc2RecorderSrv.spawn(node2, {}, .{});
    inc2_start_hold(node2, rec2);
    try std.testing.expect(runtime.sendPriority(rec2, @as(u8, 7), .normal));
    try std.testing.expect(!runtime.sendPriority(rec2, @as(u8, 8), .normal));
    try std.testing.expectEqual(@as(u64, 1), node2.snapshot().drops);
    inc2_wait_hold_end();
    sleepMs(30);
    const packed2 = try Inc2RecorderSrv.call(node2, rec2, .get_order, 1000);
    try inc2_expect_packed(packed2, &.{7});

    // Per-process bound override and unbounded (0) mailboxes.
    const node3 = try makeTestNode(ta, "test-overflow-perproc");
    defer node3.deinit();
    const bounded = try Inc2RecorderSrv.spawn(node3, {}, .{ .mailbox_max = 1 });
    inc2_start_hold(node3, bounded);
    try std.testing.expect(runtime.sendPriority(bounded, @as(u8, 1), .normal));
    try std.testing.expect(!runtime.sendPriority(bounded, @as(u8, 2), .normal));
    inc2_wait_hold_end();
    const node4 = try Node.init(ta, std.testing.io, "test-overflow-unbounded", .{ .log_sink = .none, .log_level = .err, .mailbox_max = 0 });
    defer node4.deinit();
    const big = try Inc2RecorderSrv.spawn(node4, {}, .{});
    inc2_start_hold(node4, big);
    for (0..6) |i| try std.testing.expect(runtime.sendPriority(big, @as(u8, @intCast(i + 1)), .normal));
    inc2_wait_hold_end();
    sleepMs(30);
    const packed4 = try Inc2RecorderSrv.call(node4, big, .get_order, 1000);
    try inc2_expect_packed(packed4, &.{ 1, 2, 3, 4, 5, 6 });
}

const Inc2SelectStatus = struct {
    matched: u8 = 255,
    payload: u64 = 0,
    skipped: u32 = 0,
    timeouts: u32 = 0,
    infos: u32 = 0,
};

const Inc2SelectMsg = union(enum) {
    trigger: struct { timeout_ms: i32, want: u64 = 0, use_match: bool = false, delay_ms: i32 = 0 },
    note,
    ping: u64,
};

fn inc2_match_ping(view: *const runtime.MessageView, ctx: ?*anyopaque) bool {
    const want_ptr: *const u64 = @ptrCast(@alignCast(ctx.?));
    const want = want_ptr.*;
    const msg = otp.edf.decodeBorrowed(Inc2SelectMsg, std.heap.page_allocator, view.payload) catch return false;
    return switch (msg) {
        .ping => |v| v == want,
        else => false,
    };
}

const Inc2Selector = struct {
    pub const State = struct { status: Inc2SelectStatus = .{} };
    pub const Request = union(enum) { status };
    pub const Reply = Inc2SelectStatus;
    pub const Msg = Inc2SelectMsg;

    pub fn init(alloc: std.mem.Allocator, args: void) !State {
        _ = .{ alloc, args };
        return .{};
    }

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        _ = .{ ctx, from, ref };
        switch (req) {
            .status => return .{ .reply = state.status },
        }
    }

    pub fn handle_cast(state: *State, ctx: *gen_server.Context, msg: Msg) !gen_server.CastAction {
        switch (msg) {
            .trigger => |t| {
                if (t.delay_ms > 0) runtime.sleep(ctx.node, @intCast(t.delay_ms));
                const timeout: ?u32 = if (t.timeout_ms < 0) null else @intCast(t.timeout_ms);
                var want = t.want;
                var sel = runtime.ReceiveSelector{ .kind = .send };
                if (t.use_match) {
                    sel.kind = null;
                    sel.match = inc2_match_ping;
                    sel.match_ctx = @ptrCast(&want);
                }
                const got = runtime.receive(ctx.node, sel, timeout) catch |err| return err;
                if (got) |g_| {
                    var g = g_;
                    defer g.deinit();
                    state.status.matched = @backingInt(g.env.kind);
                    const m = runtime.decodePayload(Inc2SelectMsg, ctx.alloc(), &g.env.payload) catch Inc2SelectMsg{ .note = {} };
                    switch (m) {
                        .ping => |v| state.status.payload = v,
                        else => {},
                    }
                } else {
                    state.status.timeouts += 1;
                }
            },
            .note => state.status.skipped += 1,
            .ping => {},
        }
        return .ok;
    }

    pub fn handle_info(state: *State, ctx: *gen_server.Context, from: Pid, msg: Msg) !gen_server.CastAction {
        _ = .{ ctx, from, msg };
        state.status.infos += 1;
        return .ok;
    }
};
const Inc2SelectorSrv = gen_server.Server(Inc2Selector);

fn inc2_wait_status(node: *Node, pid: Pid, want_payload: u64) !Inc2SelectStatus {
    var i: usize = 0;
    while (i < 200) : (i += 1) {
        const st = try Inc2SelectorSrv.call(node, pid, .status, 1000);
        if (st.matched != 255 and st.payload == want_payload) return st;
        sleepMs(5);
    }
    return error.StatusTimeout;
}

test "gen_server: selective receive skips, polls, times out and matches predicates" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-select");
    defer node.deinit();
    const pid = try Inc2SelectorSrv.spawn(node, {}, .{});

    // Skip a cast note, wait for a later send.
    try std.testing.expect(Inc2SelectorSrv.cast(node, pid, .{ .trigger = .{ .timeout_ms = 500 } }));
    try std.testing.expect(Inc2SelectorSrv.cast(node, pid, .note));
    sleepMs(20);
    try std.testing.expect(runtime.send(pid, Inc2SelectMsg{ .ping = 42 }));
    const st = try inc2_wait_status(node, pid, 42);
    try std.testing.expectEqual(@as(u8, @backingInt(otp.types.MsgKind.send)), st.matched);
    sleepMs(10);
    const st2 = try Inc2SelectorSrv.call(node, pid, .status, 1000);
    try std.testing.expectEqual(@as(u32, 1), st2.skipped);
    try std.testing.expectEqual(@as(u32, 0), st2.timeouts);

    // Poll (0) returns immediately when nothing matches.
    try std.testing.expect(Inc2SelectorSrv.cast(node, pid, .{ .trigger = .{ .timeout_ms = 0 } }));
    sleepMs(20);
    const polled = try Inc2SelectorSrv.call(node, pid, .status, 1000);
    try std.testing.expectEqual(@as(u32, 1), polled.timeouts);

    // Timed receive returns null after the timeout.
    try std.testing.expect(Inc2SelectorSrv.cast(node, pid, .{ .trigger = .{ .timeout_ms = 25 } }));
    sleepMs(100);
    const timed = try Inc2SelectorSrv.call(node, pid, .status, 1000);
    try std.testing.expectEqual(@as(u32, 2), timed.timeouts);

    // Payload predicate matches the second ping and leaves the first queued.
    try std.testing.expect(Inc2SelectorSrv.cast(node, pid, .{ .trigger = .{ .timeout_ms = 500, .want = 9, .use_match = true } }));
    sleepMs(10);
    try std.testing.expect(runtime.send(pid, Inc2SelectMsg{ .ping = 7 }));
    try std.testing.expect(runtime.send(pid, Inc2SelectMsg{ .ping = 9 }));
    const matched = try inc2_wait_status(node, pid, 9);
    try std.testing.expectEqual(@as(u8, @backingInt(otp.types.MsgKind.send)), matched.matched);
    sleepMs(20);
    const final = try Inc2SelectorSrv.call(node, pid, .status, 1000);
    try std.testing.expectEqual(@as(u32, 1), final.infos); // ping 7 was preserved
}

test "gen_server: selective receive respects priority and kill interrupts it" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-select-prio");
    defer node.deinit();
    const pid = try Inc2SelectorSrv.spawn(node, {}, .{});
    try std.testing.expect(Inc2SelectorSrv.cast(node, pid, .{ .trigger = .{ .timeout_ms = 500, .delay_ms = 60 } }));
    sleepMs(10);
    try std.testing.expect(runtime.sendPriority(pid, Inc2SelectMsg{ .ping = 1 }, .normal));
    try std.testing.expect(runtime.sendPriority(pid, Inc2SelectMsg{ .ping = 2 }, .low));
    try std.testing.expect(runtime.sendPriority(pid, Inc2SelectMsg{ .ping = 3 }, .max));
    const st = try inc2_wait_status(node, pid, 3);
    try std.testing.expectEqual(@as(u8, @backingInt(otp.types.MsgKind.send)), st.matched);
    sleepMs(20);
    const after = try Inc2SelectorSrv.call(node, pid, .status, 1000);
    try std.testing.expectEqual(@as(u32, 2), after.infos);

    // Killing a process blocked in selective receive wakes and stops it.
    try std.testing.expect(Inc2SelectorSrv.cast(node, pid, .{ .trigger = .{ .timeout_ms = -1 } }));
    sleepMs(30);
    node.kill(pid);
    waitDead(node, pid);
    try std.testing.expect(!node.isAlive(pid));
}

test "runtime: lazy stack pool, per-spawn stacks and max_procs" {
    const ta = std.testing.allocator;
    const node = try Node.init(ta, std.testing.io, "test-stackpool", .{ .log_sink = .none, .log_level = .err, .max_procs = 200_000, .stack_bytes = 4096 });
    defer node.deinit();
    try std.testing.expectEqual(@as(u32, 0), node.stackStats().slabs);
    try std.testing.expectEqual(@as(u64, 0), node.stackStats().allocated_bytes);

    var pids: [8]Pid = undefined;
    for (&pids) |*pp| pp.* = try CounterSrv.start(node, .{ .start = 0 }, .{});
    const s1 = node.stackStats();
    try std.testing.expect(s1.slabs >= 1);
    try std.testing.expectEqual(@as(u64, 8), s1.acquisitions);
    const slab_bytes = s1.allocated_bytes;
    const large = try CounterSrv.start(node, .{ .start = 0 }, .{ .stack_bytes = 8192 });
    try std.testing.expectEqual(@as(u64, 1), node.stackStats().large_acquisitions);
    try std.testing.expect(node.stackStats().allocated_bytes >= slab_bytes + 8192);

    for (pids) |pid| node.kill(pid);
    node.kill(large);
    for (pids) |pid| waitDead(node, pid);
    waitDead(node, large);
    try std.testing.expectEqual(slab_bytes, node.stackStats().allocated_bytes);
    const again = try CounterSrv.start(node, .{ .start = 0 }, .{});
    try std.testing.expect(node.stackStats().reuses >= 1);
    node.kill(again);
    waitDead(node, again);

    const tiny = try Node.init(ta, std.testing.io, "test-maxprocs", .{ .log_sink = .none, .log_level = .err, .max_procs = 2, .stack_bytes = 4096 });
    defer tiny.deinit();
    const a = try CounterSrv.start(tiny, .{ .start = 0 }, .{});
    const b = try CounterSrv.start(tiny, .{ .start = 0 }, .{});
    try std.testing.expectError(error.OutOfMemory, CounterSrv.start(tiny, .{ .start = 0 }, .{}));
    tiny.kill(a);
    tiny.kill(b);
    waitDead(tiny, a);
    waitDead(tiny, b);
}

test "observer: Server.start/deinit lifecycle under testing allocator" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-observer-lifecycle");
    defer node.deinit();

    // Start and stop twice on the same address: listener release, accept
    // thread join and ring-buffer bookkeeping must all be leak-free and
    // restartable under std.testing.allocator.
    var round: usize = 0;
    while (round < 2) : (round += 1) {
        const srv = try otp.observer.Server.start(node, .{ .listen = "127.0.0.1:49430" });
        srv.deinit();
    }
}

// ---------------------------------------------------------------------------
// gen_statem
// ---------------------------------------------------------------------------

const TrafficShared = struct {
    terminated: std.atomic.Value(u32) = .init(0),
    deinited: std.atomic.Value(u32) = .init(0),
    last_kind: std.atomic.Value(u8) = .init(0),
};

const Traffic = struct {
    pub const StateName = enum { red, green, yellow };
    pub const State = struct {
        shared: *TrafficShared,
        scratch: []u8,
        enters: u32 = 0,
        transitions: u32 = 0,
        state_timeouts: u32 = 0,
        event_timeouts: u32 = 0,
        casts: u32 = 0,
        infos: u32 = 0,
        continues: u32 = 0,
        last_info: i64 = 0,
    };
    pub const Args = *TrafficShared;
    pub const Request = union(enum) {
        next,
        get,
        arm_state: u32,
        arm_event: u32,
        cancel_state,
        kick_continue,
        stop_now,
        crash,
    };
    pub const Msg = union(enum) { bump: i64, poke };
    pub const Reply = struct {
        state: StateName,
        enters: u32,
        transitions: u32,
        state_timeouts: u32,
        event_timeouts: u32,
        casts: u32,
        infos: u32,
        continues: u32,
        last_info: i64,
    };
    pub const initial_state: StateName = .red;

    fn snapshot(state: StateName, data: *const State) Reply {
        return .{
            .state = state,
            .enters = data.enters,
            .transitions = data.transitions,
            .state_timeouts = data.state_timeouts,
            .event_timeouts = data.event_timeouts,
            .casts = data.casts,
            .infos = data.infos,
            .continues = data.continues,
            .last_info = data.last_info,
        };
    }

    pub fn init(alloc: std.mem.Allocator, args: Args) !State {
        const scratch = try alloc.alloc(u8, 8);
        return .{ .shared = args, .scratch = scratch };
    }

    pub fn enter(state: StateName, old: ?StateName, data: *State, ctx: *gen_statem.Context) !void {
        _ = state;
        _ = ctx;
        data.enters += 1;
        if (old != null) data.transitions += 1;
    }

    pub fn deinit(state: *State, alloc: std.mem.Allocator) void {
        alloc.free(state.scratch);
        _ = state.shared.deinited.fetchAdd(1, .monotonic);
    }

    pub fn terminate(state_name: StateName, state: *State, reason: ExitReason) void {
        _ = state_name;
        state.shared.last_kind.store(@backingInt(reason.kind), .release);
        _ = state.shared.terminated.fetchAdd(1, .monotonic);
    }

    pub fn handle_continue(state: StateName, data: *State, ctx: *gen_statem.Context) !gen_statem.Action(StateName, Reply) {
        _ = state;
        _ = ctx;
        data.continues += 1;
        if (data.continues < 2) return .{ .continue_ = true };
        return .{};
    }

    pub fn handle_event(state: StateName, data: *State, ctx: *gen_statem.Context, event: gen_statem.Event(@This())) !gen_statem.Action(StateName, Reply) {
        _ = ctx;
        switch (event) {
            .call => |c| switch (c.request) {
                .next => {
                    const next: StateName = switch (state) {
                        .red => .green,
                        .green => .yellow,
                        .yellow => .red,
                    };
                    return .{ .state = next, .reply = snapshot(next, data) };
                },
                .get => return .{ .reply = snapshot(state, data) },
                .arm_state => |ms| return .{ .state_timeout_ms = ms, .reply = snapshot(state, data) },
                .arm_event => |ms| return .{ .event_timeout_ms = ms, .reply = snapshot(state, data) },
                .cancel_state => return .{ .state_timeout_ms = 0, .reply = snapshot(state, data) },
                .kick_continue => return .{ .continue_ = true, .reply = snapshot(state, data) },
                .stop_now => return .{ .stop = .normal, .reply = snapshot(state, data) },
                .crash => return error.Boom,
            },
            .cast => |m| switch (m) {
                .bump => |v| {
                    data.casts += 1;
                    data.last_info = v;
                },
                .poke => data.casts += 1,
            },
            .info => |i| switch (i.msg) {
                .bump => |v| {
                    data.infos += 1;
                    data.last_info = v;
                },
                .poke => data.infos += 1,
            },
            .down => return .{},
            .exit => return .{},
            .state_timeout => {
                data.state_timeouts += 1;
                const next: StateName = switch (state) {
                    .red => .green,
                    .green => .yellow,
                    .yellow => .red,
                };
                return .{ .state = next };
            },
            .event_timeout => {
                data.event_timeouts += 1;
                return .{};
            },
            .continue_ => {
                data.continues += 1;
                return .{};
            },
        }
        return .{};
    }
};
const TrafficMachine = gen_statem.Machine(Traffic);

test "gen_statem: transitions, enter, casts, infos, continue and stop" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-gs-basic");
    defer node.deinit();

    var shared = TrafficShared{};
    const pid = try TrafficMachine.start(node, &shared, .{ .name = "traffic" });
    try std.testing.expect(node.whereis("traffic") != null);

    var r = try TrafficMachine.call(node, pid, .get, 1000);
    try std.testing.expectEqual(Traffic.StateName.red, r.state);
    try std.testing.expectEqual(@as(u32, 1), r.enters);
    try std.testing.expectEqual(@as(u32, 0), r.transitions);

    r = try TrafficMachine.call(node, pid, .next, 1000);
    try std.testing.expectEqual(Traffic.StateName.green, r.state);
    r = try TrafficMachine.call(node, pid, .get, 1000);
    try std.testing.expectEqual(@as(u32, 2), r.enters);
    try std.testing.expectEqual(@as(u32, 1), r.transitions);

    r = try TrafficMachine.call(node, pid, .next, 1000);
    try std.testing.expectEqual(Traffic.StateName.yellow, r.state);
    r = try TrafficMachine.call(node, pid, .next, 1000);
    try std.testing.expectEqual(Traffic.StateName.red, r.state);
    r = try TrafficMachine.call(node, pid, .get, 1000);
    try std.testing.expectEqual(@as(u32, 4), r.enters);
    try std.testing.expectEqual(@as(u32, 3), r.transitions);

    const bump: Traffic.Msg = .{ .bump = 5 };
    try std.testing.expect(TrafficMachine.cast(node, pid, bump));
    const bump2: Traffic.Msg = .{ .bump = 9 };
    try std.testing.expect(TrafficMachine.sendMsg(node, pid, bump2));
    r = try TrafficMachine.call(node, pid, .get, 1000);
    try std.testing.expectEqual(@as(u32, 1), r.casts);
    try std.testing.expectEqual(@as(u32, 1), r.infos);
    try std.testing.expectEqual(@as(i64, 9), r.last_info);

    r = try TrafficMachine.call(node, pid, .kick_continue, 1000);
    try std.testing.expectEqual(@as(u32, 0), r.continues);
    r = try TrafficMachine.call(node, pid, .get, 1000);
    try std.testing.expectEqual(@as(u32, 2), r.continues);

    r = try TrafficMachine.call(node, pid, .stop_now, 1000);
    try std.testing.expectEqual(Traffic.StateName.red, r.state);
    waitDead(node, pid);
    try std.testing.expect(!node.isAlive(pid));
    try std.testing.expectEqual(@as(u32, 1), shared.terminated.load(.acquire));
    try std.testing.expectEqual(@as(u32, 1), shared.deinited.load(.acquire));
    try std.testing.expectEqual(@as(u8, @backingInt(ExitReason.Kind.normal)), shared.last_kind.load(.acquire));
    try std.testing.expect(node.whereis("traffic") == null);

    // A crash in a handler propagates to terminate/deinit with reason crash.
    var shared2 = TrafficShared{};
    const doomed = try TrafficMachine.start(node, &shared2, .{});
    try std.testing.expectError(error.NoProcess, TrafficMachine.call(node, doomed, .crash, 1000));
    waitDead(node, doomed);
    try std.testing.expectEqual(@as(u32, 1), shared2.terminated.load(.acquire));
    try std.testing.expectEqual(@as(u32, 1), shared2.deinited.load(.acquire));
    try std.testing.expectEqual(@as(u8, @backingInt(ExitReason.Kind.crash)), shared2.last_kind.load(.acquire));
}

test "gen_statem: state and event timeouts fire, cancel and rearm" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-gs-timeouts");
    defer node.deinit();

    var shared = TrafficShared{};
    const pid = try TrafficMachine.start(node, &shared, .{});
    const StateName = Traffic.StateName;

    // State timeout fires and transitions red -> green.
    var r = try TrafficMachine.call(node, pid, .{ .arm_state = 20 }, 1000);
    try std.testing.expectEqual(StateName.red, r.state);
    var i: usize = 0;
    while (i < 2000) : (i += 1) {
        r = try TrafficMachine.call(node, pid, .get, 1000);
        if (r.state_timeouts >= 1) break;
        sleepMs(1);
    }
    try std.testing.expectEqual(@as(u32, 1), r.state_timeouts);
    try std.testing.expectEqual(StateName.green, r.state);

    // State change cancels a pending state timeout.
    _ = try TrafficMachine.call(node, pid, .{ .arm_state = 200 }, 1000);
    r = try TrafficMachine.call(node, pid, .next, 1000);
    try std.testing.expectEqual(StateName.yellow, r.state);
    sleepMs(60);
    r = try TrafficMachine.call(node, pid, .get, 1000);
    try std.testing.expectEqual(@as(u32, 1), r.state_timeouts);
    try std.testing.expectEqual(StateName.yellow, r.state);

    // Explicit cancellation with 0 prevents firing.
    _ = try TrafficMachine.call(node, pid, .{ .arm_state = 200 }, 1000);
    r = try TrafficMachine.call(node, pid, .cancel_state, 1000);
    sleepMs(60);
    r = try TrafficMachine.call(node, pid, .get, 1000);
    try std.testing.expectEqual(@as(u32, 1), r.state_timeouts);

    // Event timeout fires without changing state. No calls while it is
    // pending: any event, including a call, cancels an event timeout.
    r = try TrafficMachine.call(node, pid, .{ .arm_event = 20 }, 1000);
    try std.testing.expectEqual(StateName.yellow, r.state);
    sleepMs(100);
    r = try TrafficMachine.call(node, pid, .get, 1000);
    try std.testing.expectEqual(@as(u32, 1), r.event_timeouts);
    try std.testing.expectEqual(StateName.yellow, r.state);

    // Any event cancels a pending event timeout.
    _ = try TrafficMachine.call(node, pid, .{ .arm_event = 150 }, 1000);
    _ = try TrafficMachine.call(node, pid, .get, 1000);
    sleepMs(210);
    r = try TrafficMachine.call(node, pid, .get, 1000);
    try std.testing.expectEqual(@as(u32, 1), r.event_timeouts);

    // ... and it can be armed again.
    _ = try TrafficMachine.call(node, pid, .{ .arm_event = 20 }, 1000);
    sleepMs(100);
    r = try TrafficMachine.call(node, pid, .get, 1000);
    try std.testing.expectEqual(@as(u32, 2), r.event_timeouts);

    node.stop(pid, ExitReason.shutdown);
    waitDead(node, pid);
}

const DeferredMachineImpl = struct {
    pub const StateName = enum { waiting, done };
    pub const State = struct {
        from: Pid = Pid.zero,
        ref: otp.Ref = 0,
        value: i64 = 0,
        continues: u32 = 0,
    };
    pub const Request = union(enum) { ask: i64, finish: i64, get, pending, kick, continues };
    pub const Msg = void;
    pub const Reply = i64;
    pub const initial_state: StateName = .waiting;

    pub fn init(alloc: std.mem.Allocator, args: void) !State {
        _ = alloc;
        _ = args;
        return .{};
    }

    pub fn handle_event(state: StateName, data: *State, ctx: *gen_statem.Context, event: gen_statem.Event(@This())) !gen_statem.Action(StateName, Reply) {
        _ = state;
        switch (event) {
            .call => |c| switch (c.request) {
                .ask => |v| {
                    data.from = c.from;
                    data.ref = c.ref;
                    data.value = v;
                    return .{ .state = .waiting };
                },
                .finish => |v| {
                    if (data.ref != 0) {
                        _ = ctx.replyTo(data.from, data.ref, data.value + v);
                        data.ref = 0;
                    }
                    return .{ .state = .done, .reply = v };
                },
                .get => return .{ .reply = data.value },
                .pending => return .{ .reply = if (data.ref != 0) 1 else 0 },
                .kick => return .{ .continue_ = true, .reply = 0 },
                .continues => return .{ .reply = @intCast(data.continues) },
            },
            .cast => return .{},
            .info => return .{},
            .down => return .{},
            .exit => return .{},
            .state_timeout => return .{},
            .event_timeout => return .{},
            .continue_ => {
                data.continues += 1;
                return .{};
            },
        }
        return .{};
    }
};
const DeferredMachine = gen_statem.Machine(DeferredMachineImpl);

const DeferredAskResult = struct {
    value: i64 = 0,
    err: ?anyerror = null,
};
const DeferredAskJob = struct {
    node: *Node,
    pid: Pid,
    res: *DeferredAskResult,
    fn run(job: DeferredAskJob) void {
        job.res.value = DeferredMachine.call(job.node, job.pid, .{ .ask = 5 }, 1000) catch |err| {
            job.res.err = err;
            return;
        };
    }
};

test "gen_statem: deferred reply, caller timeout, late reply and continue event" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-gs-deferred");
    defer node.deinit();

    const pid = try DeferredMachine.start(node, {}, .{ .name = "deferred-gs" });

    var res = DeferredAskResult{};
    const t = try std.Thread.spawn(.{ .allocator = ta, .stack_size = 1024 * 1024 }, DeferredAskJob.run, .{DeferredAskJob{ .node = node, .pid = pid, .res = &res }});

    // Wait until the ask call is pending, then complete it with a second call.
    const pending_ok = blk: {
        var i: usize = 0;
        while (i < 2000) : (i += 1) {
            const p = DeferredMachine.call(node, pid, .pending, 1000) catch break :blk false;
            if (p == 1) break :blk true;
            sleepMs(1);
        }
        break :blk false;
    };
    var finish_reply: ?i64 = null;
    if (pending_ok) {
        const fin: DeferredMachineImpl.Request = .{ .finish = 37 };
        finish_reply = DeferredMachine.call(node, pid, fin, 1000) catch null;
    }
    t.join();
    try std.testing.expect(pending_ok);
    try std.testing.expect(res.err == null);
    try std.testing.expectEqual(@as(i64, 42), res.value);
    try std.testing.expectEqual(@as(?i64, 37), finish_reply);

    // Caller-side timeout: the machine stays alive and the late reply is
    // dropped when a stale ref is answered.
    const ask_timeout: DeferredMachineImpl.Request = .{ .ask = 99 };
    try std.testing.expectError(error.Timeout, DeferredMachine.call(node, pid, ask_timeout, 20));
    try std.testing.expectEqual(@as(i64, 99), try DeferredMachine.call(node, pid, .get, 1000));
    const stale_fin: DeferredMachineImpl.Request = .{ .finish = 1 };
    try std.testing.expectEqual(@as(i64, 1), try DeferredMachine.call(node, pid, stale_fin, 1000));
    try std.testing.expectEqual(@as(i64, 99), try DeferredMachine.call(node, pid, .get, 1000));

    // Without a handle_continue callback, `.continue_` is delivered as an event.
    try std.testing.expectEqual(@as(i64, 0), try DeferredMachine.call(node, pid, .kick, 1000));
    try std.testing.expectEqual(@as(i64, 1), try DeferredMachine.call(node, pid, .continues, 1000));

    node.stop(pid, ExitReason.shutdown);
    waitDead(node, pid);
}

const Subscriber = struct {
    pub const StateName = enum { watching };
    pub const State = struct {
        victim: Pid = Pid.zero,
        downs: u32 = 0,
        exits: u32 = 0,
        last_from: Pid = Pid.zero,
        last_down_kind: u8 = 0,
        last_exit_kind: u8 = 0,
    };
    pub const Args = Pid;
    pub const Request = union(enum) { stats };
    pub const Reply = struct {
        downs: u32,
        exits: u32,
        last_from: Pid,
        last_down_kind: u8,
        last_exit_kind: u8,
    };
    pub const initial_state: StateName = .watching;

    pub fn init_ctx(alloc: std.mem.Allocator, ctx: *gen_statem.Context, victim: Args) !State {
        _ = alloc;
        ctx.link(victim);
        _ = ctx.monitor(victim);
        return .{ .victim = victim };
    }

    pub fn handle_event(state: StateName, data: *State, ctx: *gen_statem.Context, event: gen_statem.Event(@This())) !gen_statem.Action(StateName, Reply) {
        _ = state;
        _ = ctx;
        switch (event) {
            .call => |c| switch (c.request) {
                .stats => return .{ .reply = .{
                    .downs = data.downs,
                    .exits = data.exits,
                    .last_from = data.last_from,
                    .last_down_kind = data.last_down_kind,
                    .last_exit_kind = data.last_exit_kind,
                } },
            },
            .down => |d| {
                data.downs += 1;
                data.last_from = d.from;
                data.last_down_kind = @backingInt(d.reason.kind);
                return .{};
            },
            .exit => |e| {
                data.exits += 1;
                data.last_from = e.from;
                data.last_exit_kind = @backingInt(e.reason.kind);
                return .{};
            },
            .cast => return .{},
            .info => return .{},
            .state_timeout => return .{},
            .event_timeout => return .{},
            .continue_ => return .{},
        }
        return .{};
    }
};
const SubscriberMachine = gen_statem.Machine(Subscriber);

test "gen_statem: down and exit events via monitor and trap_exit" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-gs-exits");
    defer node.deinit();

    const victim = try CounterSrv.start(node, .{ .start = 0 }, .{});
    const watcher = try SubscriberMachine.start(node, victim, .{ .trap_exit = true });

    try std.testing.expectError(error.NoProcess, CounterSrv.call(node, victim, .crash, 1000));
    waitDead(node, victim);

    const crash_kind: u8 = @backingInt(ExitReason.Kind.crash);
    var i: usize = 0;
    var stats = Subscriber.Reply{ .downs = 0, .exits = 0, .last_from = Pid.zero, .last_down_kind = 0, .last_exit_kind = 0 };
    while (i < 2000) : (i += 1) {
        stats = try SubscriberMachine.call(node, watcher, .stats, 1000);
        if (stats.downs >= 1 and stats.exits >= 1) break;
        sleepMs(1);
    }
    try std.testing.expectEqual(@as(u32, 1), stats.downs);
    try std.testing.expectEqual(@as(u32, 1), stats.exits);
    try std.testing.expect(stats.last_from.eql(victim));
    try std.testing.expectEqual(crash_kind, stats.last_down_kind);
    try std.testing.expectEqual(crash_kind, stats.last_exit_kind);

    node.stop(watcher, ExitReason.shutdown);
    waitDead(node, watcher);
}

const BadInitShared = struct {
    touched: std.atomic.Value(bool) = .init(false),
};

const BadInitMachineImpl = struct {
    pub const StateName = enum { only };
    pub const State = struct { shared: *BadInitShared };
    pub const Args = *BadInitShared;
    pub const initial_state: StateName = .only;

    pub fn init(alloc: std.mem.Allocator, args: Args) !State {
        _ = alloc;
        _ = args;
        return error.InitFailed;
    }
    pub fn terminate(state_name: StateName, state: *State, reason: ExitReason) void {
        _ = state_name;
        _ = reason;
        state.shared.touched.store(true, .release);
    }
    pub fn deinit(state: *State, alloc: std.mem.Allocator) void {
        _ = alloc;
        state.shared.touched.store(true, .release);
    }
    pub fn handle_event(state: StateName, data: *State, ctx: *gen_statem.Context, event: gen_statem.Event(@This())) !gen_statem.Action(StateName, void) {
        _ = state;
        _ = data;
        _ = ctx;
        _ = event;
        return .{};
    }
};
const BadInitMachine = gen_statem.Machine(BadInitMachineImpl);

test "gen_statem: failed init skips terminate and deinit" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-gs-init-fail");
    defer node.deinit();

    var shared = BadInitShared{};
    const pid = try BadInitMachine.start(node, &shared, .{ .name = "bad-gs-init" });
    waitDead(node, pid);
    try std.testing.expect(!node.isAlive(pid));
    try std.testing.expect(!shared.touched.load(.acquire));
}
// ---------------------------------------------------------------------------
// sys debug protocol
// ---------------------------------------------------------------------------

const sys = otp.sys;

const AsyncCallShared = struct {
    started: std.atomic.Value(u32) = .init(0),
    finished: std.atomic.Value(u32) = .init(0),
    failed: std.atomic.Value(u32) = .init(0),
    result: std.atomic.Value(i64) = .init(0),
};

const AsyncCaller = struct {
    pub const State = struct { shared: *AsyncCallShared };
    pub const Args = *AsyncCallShared;
    pub const Msg = union(enum) { fetch: Pid };
    pub const Request = void;
    pub const Reply = void;

    pub fn init(alloc: std.mem.Allocator, args: Args) !State {
        _ = alloc;
        return .{ .shared = args };
    }

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        _ = state;
        _ = ctx;
        _ = from;
        _ = ref;
        _ = req;
        return .{ .reply = {} };
    }

    pub fn handle_cast(state: *State, ctx: *gen_server.Context, msg: Msg) !gen_server.CastAction {
        switch (msg) {
            .fetch => |pid| {
                _ = state.shared.started.fetchAdd(1, .monotonic);
                const v = CounterSrv.call(ctx.node, pid, .get, 2000) catch {
                    _ = state.shared.failed.fetchAdd(1, .monotonic);
                    _ = state.shared.finished.fetchAdd(1, .monotonic);
                    return .ok;
                };
                state.shared.result.store(v, .release);
                _ = state.shared.finished.fetchAdd(1, .monotonic);
            },
        }
        return .ok;
    }
};
const AsyncCallerSrv = gen_server.Server(AsyncCaller);

test "sys: suspend queues calls/casts and resume delivers them" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-sys-suspend");
    defer node.deinit();
    var arena_state = std.heap.ArenaAllocator.init(ta);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const pid = try CounterSrv.start(node, .{ .start = 10 }, .{ .name = "suspend_counter" });
    try std.testing.expectEqual(@as(i64, 10), try CounterSrv.call(node, pid, .get, 1000));

    try sys.@"suspend"(node, pid, 1000);
    var status = try sys.getStatus(node, pid, 1000, arena);
    try std.testing.expect(status.suspended);
    try std.testing.expectEqualStrings("suspended", status.state);
    try std.testing.expectEqualStrings("suspend_counter", status.name);
    try std.testing.expect(status.reductions > 0);

    // sys calls continue to work while suspended.
    const st = try sys.getState(node, pid, Counter.State, 1000, arena);
    try std.testing.expectEqual(@as(i64, 10), st.n);

    // A normal cast is queued.
    try std.testing.expect(CounterSrv.cast(node, pid, .{ .add_async = 5 }));
    const queued = (try otp.inspect.processInfo(node, arena, pid)).?.info;
    try std.testing.expect(queued.mailbox_payload_bytes > 0);
    try std.testing.expectEqual(queued.mailbox_payload_bytes, (try otp.inspect.nodeInfo(node, arena)).mailbox_payload_bytes);
    // A normal call from another actor is queued and blocks its caller.
    var shared = AsyncCallShared{};
    const caller = try AsyncCallerSrv.start(node, &shared, .{ .name = "suspend_caller" });
    try std.testing.expect(AsyncCallerSrv.cast(node, caller, .{ .fetch = pid }));
    sleepMs(30);

    const st2 = try sys.getState(node, pid, Counter.State, 1000, arena);
    try std.testing.expectEqual(@as(i64, 10), st2.n);
    status = try sys.getStatus(node, pid, 1000, arena);
    try std.testing.expect(status.suspended);
    try std.testing.expect(status.mailbox_len >= 2);
    try std.testing.expectEqual(@as(u32, 1), shared.started.load(.acquire));
    try std.testing.expectEqual(@as(u32, 0), shared.finished.load(.acquire));

    try sys.@"resume"(node, pid, 1000);
    try std.testing.expectEqual(@as(i64, 15), try CounterSrv.call(node, pid, .get, 1000));
    var tries: usize = 0;
    while (shared.finished.load(.acquire) == 0 and tries < 500) : (tries += 1) {
        sleepMs(1);
    }
    try std.testing.expectEqual(@as(u32, 1), shared.finished.load(.acquire));
    try std.testing.expectEqual(@as(u32, 0), shared.failed.load(.acquire));
    try std.testing.expectEqual(@as(i64, 15), shared.result.load(.acquire));
    const after = try sys.getStatus(node, pid, 1000, arena);
    try std.testing.expect(!after.suspended);
    try std.testing.expectEqual(0, (try otp.inspect.processInfo(node, arena, pid)).?.info.mailbox_payload_bytes);

    node.stop(pid, ExitReason.shutdown);
    waitDead(node, pid);
    node.stop(caller, ExitReason.shutdown);
    waitDead(node, caller);
}

const Door = struct {
    pub const StateName = enum { closed, open };
    pub const State = struct { pushes: u32 = 0, ticks: u32 = 0 };
    pub const Request = union(enum) { push, status };
    pub const Msg = union(enum) { nudge: u32 };
    pub const Reply = struct { state: StateName, pushes: u32, ticks: u32 };
    pub const initial_state: StateName = .closed;

    pub fn init(alloc: std.mem.Allocator, args: void) !State {
        _ = alloc;
        _ = args;
        return .{};
    }

    pub fn handle_event(state: StateName, data: *State, ctx: *gen_statem.Context, event: gen_statem.Event(@This())) !gen_statem.Action(StateName, Reply) {
        _ = ctx;
        switch (event) {
            .call => |c| switch (c.request) {
                .push => {
                    data.pushes += 1;
                    const next: StateName = if (state == .closed) .open else .closed;
                    return .{ .state = next, .reply = .{ .state = next, .pushes = data.pushes, .ticks = data.ticks } };
                },
                .status => return .{ .reply = .{ .state = state, .pushes = data.pushes, .ticks = data.ticks } },
            },
            .cast => |m| switch (m) {
                .nudge => |v| {
                    data.ticks += v;
                    return .{};
                },
            },
            else => return .{},
        }
    }
};
const DoorMachine = gen_statem.Machine(Door);

test "sys: get_state and replace_state on gen_server and gen_statem" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-sys-state");
    defer node.deinit();
    var arena_state = std.heap.ArenaAllocator.init(ta);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const cpid = try CounterSrv.start(node, .{ .start = 3 }, .{ .name = "state_counter" });
    const s1 = try sys.getState(node, cpid, Counter.State, 1000, arena);
    try std.testing.expectEqual(@as(i64, 3), s1.n);
    try sys.replaceState(node, cpid, Counter.State{ .n = 42 }, 1000);
    try std.testing.expectEqual(@as(i64, 42), try CounterSrv.call(node, cpid, .get, 1000));
    const s2 = try sys.getState(node, cpid, Counter.State, 1000, arena);
    try std.testing.expectEqual(@as(i64, 42), s2.n);

    const dpid = try DoorMachine.start(node, {}, .{ .name = "state_door" });
    const pushed = try DoorMachine.call(node, dpid, .push, 1000);
    try std.testing.expectEqual(Door.StateName.open, pushed.state);
    try std.testing.expectEqual(@as(u32, 1), pushed.pushes);

    const snap = try sys.getState(node, dpid, sys.StateSnapshot(Door.State), 1000, arena);
    try std.testing.expectEqualStrings("open", snap.state);
    try std.testing.expectEqual(@as(u32, 1), snap.data.pushes);

    try sys.replaceState(node, dpid, sys.StateSnapshot(Door.State){ .state = "closed", .data = .{ .pushes = 7, .ticks = 9 } }, 1000);
    const after = try DoorMachine.call(node, dpid, .status, 1000);
    try std.testing.expectEqual(Door.StateName.closed, after.state);
    try std.testing.expectEqual(@as(u32, 7), after.pushes);
    try std.testing.expectEqual(@as(u32, 9), after.ticks);

    // Invalid state name is rejected by the gen_statem hook.
    try std.testing.expectError(error.InvalidState, sys.replaceState(node, dpid, sys.StateSnapshot(Door.State){ .state = "bogus", .data = .{} }, 1000));

    node.stop(cpid, ExitReason.shutdown);
    waitDead(node, cpid);
    node.stop(dpid, ExitReason.shutdown);
    waitDead(node, dpid);
}

test "sys: status fields and trace log records call/cast/state transitions" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-sys-trace");
    defer node.deinit();
    var arena_state = std.heap.ArenaAllocator.init(ta);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const dpid = try DoorMachine.start(node, {}, .{ .name = "traced_door" });
    const watcher = try CounterSrv.start(node, .{ .start = 0 }, .{ .name = "trace_watcher" });
    node.link(watcher, dpid);
    const mref = node.monitor(watcher, dpid);

    try sys.trace(node, dpid, true, 1000);
    var status = try sys.getStatus(node, dpid, 1000, arena);
    try std.testing.expect(status.tracing);
    try std.testing.expect(!status.suspended);
    try std.testing.expectEqualStrings("traced_door", status.name);
    try std.testing.expectEqualStrings("actor", status.kind);
    try std.testing.expectEqualStrings("closed", status.behavior_state);
    try std.testing.expectEqual(@as(u32, 1), status.links);
    try std.testing.expectEqual(@as(u32, 1), status.watchers);
    try std.testing.expectEqual(@as(u32, 0), status.monitored);
    const wstatus = try sys.getStatus(node, watcher, 1000, arena);
    try std.testing.expectEqual(@as(u32, 1), wstatus.monitored);
    _ = mref;

    const reply = try DoorMachine.call(node, dpid, .push, 1000);
    try std.testing.expectEqual(Door.StateName.open, reply.state);
    try std.testing.expect(DoorMachine.cast(node, dpid, .{ .nudge = 2 }));

    // Poll via sys.getState so the async cast is processed.
    var ticks: u32 = 0;
    var tries: usize = 0;
    while (ticks != 2 and tries < 200) : (tries += 1) {
        sleepMs(1);
        const snap = try sys.getState(node, dpid, sys.StateSnapshot(Door.State), 1000, arena);
        ticks = snap.data.ticks;
    }
    try std.testing.expectEqual(@as(u32, 2), ticks);

    const events = try sys.getLog(node, dpid, 1000, arena);
    var saw_call = false;
    var saw_cast = false;
    var saw_state = false;
    var saw_transition = false;
    for (events) |e| {
        if (std.mem.eql(u8, e.kind, "call")) saw_call = true;
        if (std.mem.eql(u8, e.kind, "cast")) saw_cast = true;
        if (std.mem.eql(u8, e.kind, "state")) {
            saw_state = true;
            if (std.mem.eql(u8, e.detail, "closed->open")) saw_transition = true;
        }
    }
    try std.testing.expect(saw_call);
    try std.testing.expect(saw_cast);
    try std.testing.expect(saw_state);
    try std.testing.expect(saw_transition);
    status = try sys.getStatus(node, dpid, 1000, arena);
    try std.testing.expect(status.trace_entries > 0);

    try sys.trace(node, dpid, false, 1000);
    const after = try sys.getStatus(node, dpid, 1000, arena);
    try std.testing.expect(!after.tracing);
    try std.testing.expectEqual(@as(u32, 0), after.trace_entries);
    const empty = try sys.getLog(node, dpid, 1000, arena);
    try std.testing.expectEqual(@as(usize, 0), empty.len);

    node.stop(dpid, ExitReason.shutdown);
    waitDead(node, dpid);
    node.stop(watcher, ExitReason.shutdown);
    waitDead(node, watcher);
}

const RawProbe = struct {
    fn initFn(_: *anyopaque, _: *runtime.Proc) anyerror!void {}
    fn handleFn(_: *anyopaque, _: *runtime.Proc, _: *runtime.Envelope) anyerror!void {}
    fn exitFn(_: *anyopaque, _: *runtime.Proc, _: Pid, _: ExitReason) anyerror!void {}
    fn termFn(_: *anyopaque, _: *runtime.Proc, _: ExitReason) void {}
    const vtable = runtime.Behavior.VTable{
        .init = initFn,
        .handle = handleFn,
        .handle_exit = exitFn,
        .terminate = termFn,
    };
};

test "sys: unsupported hooks, generic custom behaviour and snapshots" {
    const ta = std.testing.allocator;
    const node = try makeTestNode(ta, "test-sys-generic");
    defer node.deinit();
    var arena_state = std.heap.ArenaAllocator.init(ta);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var probe_ctx: u8 = 0;
    const raw = try node.spawn(.{
        .ctx = @ptrCast(&probe_ctx),
        .vtable = &RawProbe.vtable,
        .name = "raw_probe",
        .kind = .custom,
    }, .{ .name = "raw_probe" });

    var status = try sys.getStatus(node, raw, 1000, arena);
    try std.testing.expectEqualStrings("raw_probe", status.name);
    try std.testing.expectEqualStrings("raw_probe", status.behavior);
    try std.testing.expectEqualStrings("custom", status.kind);
    try std.testing.expect(status.state.len > 0);

    try std.testing.expectError(error.Unsupported, sys.getStateRaw(node, raw, 1000, arena));
    try std.testing.expectError(error.Unsupported, sys.replaceState(node, raw, @as(u32, 5), 1000));

    try sys.@"suspend"(node, raw, 1000);
    status = try sys.getStatus(node, raw, 1000, arena);
    try std.testing.expect(status.suspended);
    try sys.@"resume"(node, raw, 1000);
    status = try sys.getStatus(node, raw, 1000, arena);
    try std.testing.expect(!status.suspended);

    // Brutal kill works while suspended.
    try sys.@"suspend"(node, raw, 1000);
    node.kill(raw);
    waitDead(node, raw);
    try std.testing.expect(!node.isAlive(raw));

    // Supervisor snapshot (read-only).
    var counter_args = Counter.Args{ .start = 4 };
    const child = otp.supervisor.ChildSpec.worker(Counter, &counter_args);
    var children = [_]otp.supervisor.ChildSpec{child};
    const sup_spec = otp.supervisor.Spec{ .children = &children };
    const sup = try otp.supervisor.Sup.start(node, sup_spec, .{ .name = "sys_sup" });
    const sup_snap = try sys.getState(node, sup, otp.supervisor.StateSnapshot, 1000, arena);
    try std.testing.expectEqualStrings("one_for_one", sup_snap.strategy);
    try std.testing.expectEqual(@as(usize, 1), sup_snap.children.len);
    try std.testing.expect(sup_snap.children[0].pid.id != 0);
    try std.testing.expectError(error.Unsupported, sys.replaceState(node, sup, otp.supervisor.StateSnapshot{
        .strategy = "one_for_one",
        .max_restarts = 5,
        .max_seconds = 5,
        .auto_shutdown = "never",
        .children = &.{},
    }, 1000));

    // Application controller snapshot (controller created on demand).
    try otp.application.setAppEnv(node, "probe_app", "K", "V", .config);
    const list = try otp.inspect.processList(node, arena, .{ .behavior = "application_controller", .limit = 10 });
    try std.testing.expect(list.processes.len >= 1);
    const ctrl = list.processes[0].pid;
    const app_snap = try sys.getState(node, ctrl, otp.application.StateSnapshot, 1000, arena);
    _ = app_snap;
    try std.testing.expectError(error.Unsupported, sys.replaceState(node, ctrl, otp.application.StateSnapshot{ .apps = &.{} }, 1000));

    node.stop(sup, ExitReason.shutdown);
    waitDead(node, sup);
}
test "inspect: sys, dynamic tree and app lifecycle fields in snapshots" {
    const ta = std.testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(ta);
    defer arena_state.deinit();
    const aa = arena_state.allocator();
    const node = try makeTestNode(ta, "test-inspect-v2");
    defer node.deinit();

    // Significant + dynamic children under an auto_shutdown supervisor.
    var sig_args = Counter.Args{ .start = 1 };
    var sig = supervisor.ChildSpec.worker(Counter, &sig_args);
    sig.id = "sig";
    sig.significant = true;
    sig.shutdown_ms = 75;
    const children = [_]supervisor.ChildSpec{sig};
    const spec = supervisor.Spec{
        .strategy = .one_for_one,
        .auto_shutdown = .any_significant,
        .children = &children,
    };
    const sup = try supervisor.Sup.start(node, spec, .{ .name = "insp_sup" });
    const sig_pid = waitChildPid(node, sup, "sig", null) orelse return error.TestUnexpectedResult;

    var dyn_args = Counter.Args{ .start = 2 };
    var dyn = supervisor.ChildSpec.worker(Counter, &dyn_args);
    dyn.id = "dyn";
    dyn.shutdown_ms = 25;
    const dyn_pid = try supervisor.startDynamicChild(node, sup, dyn, 1000);

    // App with a start phase and an included application.
    const phases = [_]application.Phase{.{ .name = "boot" }};
    const inc_app = application.App{ .name = "insp_inc" };
    const parent_app = application.App{
        .name = "insp_parent",
        .included = &.{"insp_inc"},
        .phases = &phases,
    };
    try application.ensureAllStarted(node, &.{ parent_app, inc_app });

    const apps = try otp.inspect.applications(node, aa);
    var saw_parent = false;
    var saw_inc = false;
    for (apps) |ai| {
        if (std.mem.eql(u8, ai.name, "insp_parent")) {
            saw_parent = true;
            try std.testing.expectEqual(@as(u32, 1), ai.phases_total);
            try std.testing.expectEqual(@as(u32, 1), ai.phases_completed);
            try std.testing.expectEqual(@as(usize, 1), ai.included.len);
            try std.testing.expectEqualStrings("insp_inc", ai.included[0]);
        }
        if (std.mem.eql(u8, ai.name, "insp_inc")) {
            saw_inc = true;
            try std.testing.expectEqualStrings("insp_parent", ai.included_by.?);
        }
    }
    try std.testing.expect(saw_parent);
    try std.testing.expect(saw_inc);

    // Tree flags: dynamic child, significant child, auto_shutdown supervisor.
    const tree = try otp.inspect.tree(node, aa, sup, 50);
    var saw_dyn = false;
    var saw_sig = false;
    var saw_sup = false;
    for (tree.nodes) |tn| {
        if (tn.pid.eql(dyn_pid)) {
            saw_dyn = true;
            try std.testing.expect(tn.dynamic);
            try std.testing.expect(!tn.significant);
            try std.testing.expectEqual(@as(u64, 25), tn.shutdown_ms);
        }
        if (tn.pid.eql(sig_pid)) {
            saw_sig = true;
            try std.testing.expect(tn.significant);
            try std.testing.expect(!tn.dynamic);
            try std.testing.expectEqual(@as(u64, 75), tn.shutdown_ms);
        }
        if (tn.pid.eql(sup)) {
            saw_sup = true;
            try std.testing.expectEqualStrings("any_significant", tn.auto_shutdown);
        }
    }
    try std.testing.expect(saw_dyn);
    try std.testing.expect(saw_sig);
    try std.testing.expect(saw_sup);

    // Process list flags: suspended and tracing.
    const proc = try CounterSrv.start(node, .{ .start = 5 }, .{ .name = "insp_sysproc" });
    try sys.trace(node, proc, true, 1000);
    try sys.@"suspend"(node, proc, 1000);
    const plist = try otp.inspect.processList(node, aa, .{ .name = "insp_sysproc", .limit = 10 });
    try std.testing.expectEqual(@as(usize, 1), plist.processes.len);
    try std.testing.expect(plist.processes[0].suspended);
    try std.testing.expect(plist.processes[0].tracing);
    try std.testing.expectEqualStrings("suspended", plist.processes[0].state);

    try sys.@"resume"(node, proc, 1000);
    node.stop(proc, ExitReason.shutdown);
    waitDead(node, proc);
    try application.stop(node, "insp_parent", 3000);
    node.stop(sup, ExitReason.shutdown);
    waitDead(node, sup);
}

test "edf: managed and unmanaged string maps, borrowed keys, invalid entries" {
    const a = std.testing.allocator;
    const Map = std.StringHashMap([]const u8);
    const Raw = std.StringHashMapUnmanaged([]const u8);
    var src = Map.init(a);
    defer src.deinit();
    try src.put("", "empty key");
    try src.put("two", "other");
    const bytes = try edf.encode(a, src);
    defer a.free(bytes);
    const copy = try edf.decode(Raw, a, bytes);
    defer edf.deinit(Raw, a, copy);
    try std.testing.expectEqualStrings("empty key", copy.get("").?);
    const encoded = try edf.encode(a, copy);
    defer a.free(encoded);
    const view = try edf.decodeBorrowed(Map, a, encoded);
    defer edf.deinitBorrowed(Map, a, view);
    try std.testing.expectEqualStrings("other", view.get("two").?);
    for (0..bytes.len) |end| {
        if (edf.decode(Map, a, bytes[0..end])) |bad| {
            edf.deinit(Map, a, bad);
            return error.AcceptedTruncatedMap;
        } else |_| {}
    }
    const duplicate = [_]u8{ 1, 12, 2, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 2 };
    try std.testing.expectError(error.InvalidEDF, edf.decode(std.StringHashMap(bool), a, &duplicate));
    try std.testing.expectError(error.InvalidEDF, edf.decode(Map, a, &.{ 1, 12, 255, 255, 255, 255 }));
}

test "dist: fresh bounded hellos, version/capability mismatch and proof binding" {
    const auth = otp.dist.auth;
    const a = std.testing.allocator;
    const io = std.testing.io;
    const first = try auth.hello(a, io, "client", 1024, 1);
    defer a.free(first);
    const second = try auth.hello(a, io, "client", 1024, 1);
    defer a.free(second);
    try std.testing.expect(!std.mem.eql(u8, first, second));
    try std.testing.expectError(error.InvalidNodeName, auth.hello(a, io, "", 1, 1));
    try std.testing.expectError(error.InvalidNodeName, auth.hello(a, io, &@as([1025]u8, @splat('x')), 1, 1));
    for (0..first.len) |i| try std.testing.expectError(error.BadHello, auth.parse(first[0..i]));
    const parsed = try auth.parse(first);
    try std.testing.expectEqualStrings("client", parsed.name);
    try std.testing.expectEqual(1024, parsed.frame_limit);
    const mac = auth.proof("test-only", true, first, second);
    try std.testing.expect(!std.mem.eql(u8, &mac, &auth.proof("test-only", false, first, second)));
    try std.testing.expect(!std.mem.eql(u8, &mac, &auth.proof("test-only", true, second, first)));
    for ([_]usize{ 0, 4, 5, 45 }) |index| {
        first[index] ^= 1;
        try std.testing.expectError(error.BadHello, auth.parse(first));
        first[index] ^= 1;
    }
}

test "dist: empty credentials, disabled TLS and zero deadlines fail closed" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    try std.testing.expectError(error.EmptyCookie, Node.init(a, io, "empty", .{ .listen = "127.0.0.1:0" }));
    try std.testing.expectError(error.InvalidDistributionLimits, Node.init(a, io, "deadline", .{ .distribution = .{ .handshake_ms = 0 } }));
    if (!otp.dist.tls_enabled) try std.testing.expectError(error.TlsUnavailable, Node.init(a, io, "disabled", .{ .distribution = .{ .tls = .{ .ca = "none", .certificate = "none", .private_key = "none", .peer_dns = "none" } } }));
}

test "dist: frame, peer and queue boundaries do not evict a healthy peer" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const addr = "127.0.0.1:49631";
    const server = try Node.init(a, io, "bounded", .{ .cookie = "test-only", .listen = addr, .distribution = .{ .max_frame = 64 }, .log_sink = .none });
    defer server.deinit();
    const c = try Node.init(a, io, "client", .{ .cookie = "test-only", .distribution = .{ .max_peers = 1, .max_queued_bytes = 69 }, .log_sink = .none });
    defer c.deinit();
    const id = try c.dist.connect(addr);
    try std.testing.expectError(error.PeerLimit, c.dist.connect(addr));
    try std.testing.expect(c.dist.sendEventSub(id, &@as([62]u8, @splat('x'))));
    try std.testing.expect(!c.dist.sendEventSub(id, &@as([63]u8, @splat('x'))));
    try std.testing.expect(!c.dist.sendEventSub(id, &@as([65536]u8, @splat('x'))));
    try std.testing.expect(!c.dist.sendByName(id, "x", .cast, &@as([50]u8, @splat('x'))));
    try std.testing.expect(c.dist.connected(id));
    const d = try Node.init(a, io, "queue", .{ .cookie = "test-only", .distribution = .{ .max_queued_bytes = 8 }, .log_sink = .none });
    defer d.deinit();
    _ = try d.dist.connect(addr);
    try std.testing.expect(!d.dist.sendEventSub(id, "ab"));
    try std.testing.expect(d.dist.sendEventSub(id, "a"));
}

test "dist: stalled handshake expires, malformed and oversized preambles are rejected" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const addr = "127.0.0.1:49632";
    const server = try Node.init(a, io, "stalled", .{ .cookie = "test-only", .listen = addr, .distribution = .{ .handshake_ms = 80 }, .log_sink = .none });
    defer server.deinit();
    const endpoint = try std.Io.net.IpAddress.parseLiteral(addr);
    for ([_][]const u8{ "", &.{ 255, 255, 255, 255, 1 }, &.{ 4, 0, 0, 0, 1, 0, 0, 0, 0 } }) |bytes| {
        const stream = try endpoint.connect(io, .{ .mode = .stream });
        defer stream.close(io);
        var buf: [256]u8 = undefined;
        var w = stream.writer(io, &buf);
        try w.interface.writeAll(bytes);
        try w.interface.flush();
        var r = stream.reader(io, &buf);
        try std.testing.expectError(error.EndOfStream, r.interface.takeByte());
    }
    const c = try Node.init(a, io, "after", .{ .cookie = "test-only", .log_sink = .none });
    defer c.deinit();
    try std.testing.expectEqual(server.id, try c.dist.connect(addr));
}

fn pem(buf: []const u8) [:0]const u8 {
    return buf[0..std.mem.indexOfScalar(u8, buf, 0).? :0];
}

extern fn otpz_test_identity(cert: [*]u8, key: [*]u8, capacity: usize) c_int;

test "dist: mutual TLS verifies trust and DNS on both sides without downgrade" {
    if (!otp.dist.tls_enabled) return;
    const a = std.testing.allocator;
    const io = std.testing.io;
    const addr = "127.0.0.1:49633";
    var cert: [2][4096]u8 = undefined;
    var key: [2][4096]u8 = undefined;
    defer std.crypto.secureZero(u8, std.mem.asBytes(&key));
    for (0..2) |i| try std.testing.expect(otpz_test_identity(&cert[i], &key[i], 4096) == 1);
    const server_cfg = otp.dist.Tls{ .ca = pem(&cert[1]), .certificate = pem(&cert[0]), .private_key = pem(&key[0]), .peer_dns = "loop.test" };
    const client_cfg = otp.dist.Tls{ .ca = server_cfg.certificate, .certificate = server_cfg.ca, .private_key = pem(&key[1]), .peer_dns = "loop.test" };
    const server = try Node.init(a, io, "tls-server", .{ .cookie = "test-only", .listen = addr, .distribution = .{ .tls = server_cfg, .remote = .{ .factories = RemoteFixture.policy.factories, .allow_spawn = RemoteFixture.allowSpawn, .allow_stop = RemoteFixture.allowStop } }, .log_sink = .none });
    defer server.deinit();
    _ = try CounterSrv.start(server, .{ .start = 42 }, .{ .name = "counter" });
    var bad_name = client_cfg;
    bad_name.peer_dns = "wrong.test";
    var bad_ca = client_cfg;
    bad_ca.ca = client_cfg.certificate;
    var bad_client = server_cfg;
    bad_client.ca = client_cfg.ca;
    for ([_]?otp.dist.Tls{ bad_name, bad_ca, bad_client, null }) |cfg| {
        const bad = try Node.init(a, io, "bad-tls", .{ .cookie = "test-only", .distribution = .{ .tls = cfg }, .log_sink = .none });
        defer bad.deinit();
        try std.testing.expectError(error.HandshakeFailed, bad.dist.connect(addr));
        try std.testing.expect(!server.dist.connected(bad.id));
    }
    const client = try Node.init(a, io, "operator", .{ .cookie = "test-only", .distribution = .{ .tls = client_cfg }, .log_sink = .none });
    defer client.deinit();
    const id = try client.dist.connect(addr);
    const get: Counter.Request = .get;
    _ = try distributed_app.install(server, .{ .coordinator = distributed_app.Host.of(client), .applications = &appDefs });
    var placement = distributed_app.Placement{ .coordinator = client, .name = "singleton", .timeout_ms = 2000 };
    try placement.start(distributed_app.Host.of(server));
    try std.testing.expect(otp.application.isRunning(server, "singleton"));
    try placement.stop();
    const spawned = try client.dist.spawn(id, "counter", Counter.Args{}, 1000);
    try client.dist.stop(spawned, true, 1000);
    try std.testing.expect(runtime.waitDead(server, spawned, 1000));
    for (0..8) |_| try std.testing.expectEqual(42, try client.dist.callByName(id, "counter", get, i64, 2000, a));
}

const WireCapture = struct {
    server: *std.Io.net.Server,
    cookie: []const u8,
    verified: bool = false,
    silent: bool = false,

    fn run(self: *@This()) void {
        self.capture() catch return;
        self.verified = true;
    }

    // Observe the real dialer, not just the hello builder. Reject any legacy
    // credential field and withhold the server proof to test mutual auth.
    fn capture(self: *@This()) !void {
        const io = std.testing.io;
        const auth = otp.dist.auth;
        const stream = try self.server.accept(io);
        defer stream.close(io);
        var buf: [2048]u8 = undefined;
        var reader = stream.reader(io, &buf);
        const r = &reader.interface;
        var hdr: [5]u8 = undefined;
        try r.readSliceAll(&hdr);
        var body: [auth.max_hello]u8 = undefined;
        const n = std.mem.readInt(u32, hdr[0..4], .little);
        if (hdr[4] != auth.hello_type or n > body.len) return error.InvalidHello;
        try r.readSliceAll(body[0..n]);
        _ = try auth.parse(body[0..n]);
        if (std.mem.indexOf(u8, body[0..n], self.cookie) != null) return error.Plaintext;
        const reply = try auth.hello(std.testing.allocator, io, "capture", 1024, 1);
        defer std.testing.allocator.free(reply);
        std.mem.writeInt(u32, hdr[0..4], @intCast(reply.len), .little);
        var scratch: [256]u8 = undefined;
        var writer = stream.writer(io, &scratch);
        try writer.interface.writeAll(&hdr);
        try writer.interface.writeAll(reply);
        try writer.interface.flush();
        try r.readSliceAll(&hdr);
        if (hdr[4] != auth.proof_type or std.mem.readInt(u32, hdr[0..4], .little) != 32) return error.InvalidProof;
        var proof: [32]u8 = undefined;
        try r.readSliceAll(&proof);
        if (std.mem.indexOf(u8, &proof, self.cookie) != null) return error.Plaintext;
        if (!std.crypto.timing_safe.eql([32]u8, proof, auth.proof(self.cookie, true, body[0..n], reply))) return error.InvalidProof;
        if (self.silent) {
            try writer.interface.writeAll(&hdr);
            try writer.interface.writeAll(&auth.proof(self.cookie, false, body[0..n], reply));
            try writer.interface.flush();
            // Accept a heartbeat, but never respond. EOF must arrive before
            // the local test deadline rather than from closing this socket.
            try r.readSliceAll(&hdr);
            if (hdr[4] != 9) return error.MissingPing;
            while (true) r.readSliceAll(&hdr) catch |err| switch (err) {
                error.EndOfStream => break,
                else => return err,
            };
        }
    }
};

test "dist: captured client hello and proof contain no plaintext cookie; no unauthenticated publication" {
    const io = std.testing.io;
    const addr = "127.0.0.1:49634";
    const endpoint = try std.Io.net.IpAddress.parseLiteral(addr);
    var server = try endpoint.listen(io, .{ .reuse_address = true });
    defer server.deinit(io);
    var token: [32]u8 = undefined;
    try io.randomSecure(&token);
    var capture = WireCapture{ .server = &server, .cookie = &token };
    const c = try Node.init(std.testing.allocator, io, "capture-client", .{ .cookie = &token, .log_sink = .none });
    defer c.deinit();
    const t = try std.Thread.spawn(.{}, WireCapture.run, .{&capture});
    const result = c.dist.connect(addr);
    t.join();
    try std.testing.expectError(error.HandshakeFailed, result);
    try std.testing.expect(capture.verified);
    try std.testing.expect(!c.dist.connected(runtime.nodeId("capture")));
}

const LifecycleProbe = struct {
    pub const Msg = otp.dist.NodeEvent;
    pub const State = struct { up: u32 = 0, down: u32 = 0, last: u64 = 0 };
    pub const Request = void;
    pub const Reply = State;
    pub fn init(_: std.mem.Allocator, _: void) !State {
        return .{};
    }
    pub fn handle_info(st: *State, _: *gen_server.Context, _: Pid, msg: Msg) !gen_server.CastAction {
        if (msg.kind == .nodeup) st.up += 1 else st.down += 1;
        st.last = msg.connection;
        return .ok;
    }
    pub fn handle_call(st: *State, _: *gen_server.Context, _: Pid, _: otp.Ref, _: void) !gen_server.CallAction(State) {
        return .{ .reply = st.* };
    }
};
const LifecycleSrv = gen_server.Server(LifecycleProbe);

fn awaitPeer(n: *Node, id: u32, live: bool) !void {
    for (0..1000) |_| {
        if (n.dist.connected(id) == live) return;
        sleepMs(2);
    }
    return error.UnexpectedPeerState;
}

test "dist: restart, reconnect, stale PID, replacement session and unsubscribe" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const addr = "127.0.0.1:49641";
    const options = runtime.NodeOptions{ .listen = addr, .cookie = "test-only", .log_sink = .none };
    const client = try Node.init(a, io, "lifecycle-client", .{ .cookie = "test-only", .log_sink = .none, .distribution = .{ .heartbeat_ms = 20, .peer_timeout_ms = 200, .reconnect = true, .retry_min_ms = 10, .retry_max_ms = 40, .max_peers = 2 } });
    defer client.deinit();
    const watcher = try LifecycleSrv.start(client, {}, .{});
    try client.dist.subscribe(watcher);
    try client.dist.subscribe(watcher);
    try std.testing.expectError(error.NoProcess, client.dist.subscribe(Pid.zero));
    const old, const initial = blk: {
        const server = try Node.init(a, io, "restartable", options);
        defer server.deinit();
        const pid = try CounterSrv.start(server, .{}, .{ .name = "counter" });
        const id = try client.dist.connect(addr);
        const first = client.dist.session(id).?;
        try std.testing.expectEqual(server.incarnation, first.incarnation);
        sleepMs(300);
        try std.testing.expectEqual(first.connection, client.dist.session(id).?.connection);
        break :blk .{ pid, first };
    };
    try awaitPeer(client, old.node, false);
    sleepMs(100);
    const restarted = try Node.init(a, io, "restartable", options);
    defer restarted.deinit();
    const fresh = try CounterSrv.start(restarted, .{ .start = 5 }, .{ .name = "counter" });
    try std.testing.expectEqual(old.node, fresh.node);
    try std.testing.expect(old.id != fresh.id);
    try awaitPeer(client, old.node, true);
    const next = client.dist.session(old.node).?;
    try std.testing.expect(next.incarnation != initial.incarnation and next.connection != initial.connection);
    const get: Counter.Request = .get;
    try std.testing.expectError(error.NoProcess, client.callPayloadTo(runtime.currentPid(client), .{ .pid = old }, .{ .bytes = try edf.encode(a, get) }, 1000));
    try std.testing.expectEqual(5, try client.dist.callByName(old.node, "counter", get, i64, 1000, a));
    _ = try client.dist.connect(addr);
    const replacement = client.dist.session(old.node).?;
    try std.testing.expect(replacement.connection != next.connection);
    sleepMs(50);
    try std.testing.expectEqual(replacement.connection, client.dist.session(old.node).?.connection);
    const counts = try LifecycleSrv.call(client, watcher, {}, 1000);
    try std.testing.expectEqual(3, counts.up);
    try std.testing.expectEqual(2, counts.down);
    try std.testing.expectEqual(replacement.connection, counts.last);
    client.dist.unsubscribe(watcher);
    client.dist.disconnect(old.node);
    sleepMs(120);
    try std.testing.expect(!client.dist.connected(old.node));
    try std.testing.expectEqual(counts, try LifecycleSrv.call(client, watcher, {}, 1000));
}

const PendingProbe = struct {
    pub const State = *std.atomic.Value(u32);
    pub const Args = State;
    pub const Request = void;
    pub const Reply = void;
    pub fn init(_: std.mem.Allocator, args: Args) !State {
        return args;
    }
    pub fn handle_call(st: *State, _: *gen_server.Context, _: Pid, _: otp.Ref, _: void) !gen_server.CallAction(void) {
        _ = st.*.fetchAdd(1, .release);
        return .noreply;
    }
    fn wait(client: *Node, id: u32, completed: *std.atomic.Value(u32)) void {
        client.dist.callByName(id, "wait", {}, void, 3000, std.testing.allocator) catch |err| {
            if (err == error.TargetDown) _ = completed.fetchAdd(1, .release);
        };
    }
};

test "dist: disconnect fails only calls on the withdrawn session, no replay" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var cluster = try otp.testing.Cluster.init(a, io, &.{ "slow-peer", "healthy-peer", "caller" });
    defer cluster.deinit();
    const server = try cluster.node(0);
    const other = try cluster.node(1);
    const client = try cluster.node(2);
    var received = std.atomic.Value(u32).init(0);
    var completed = std.atomic.Value(u32).init(0);
    _ = try gen_server.Server(PendingProbe).start(server, &received, .{ .name = "wait" });
    _ = try CounterSrv.start(other, .{ .start = 7 }, .{ .name = "counter" });
    try cluster.connect(2, 1);
    try cluster.connect(2, 0);
    const id = server.id;
    var threads: [4]std.Thread = undefined;
    var started: usize = 0;
    defer for (threads[0..started]) |t| t.join();
    for (&threads) |*t| {
        t.* = try std.Thread.spawn(.{}, PendingProbe.wait, .{ client, id, &completed });
        started += 1;
    }
    for (0..500) |_| {
        if (received.load(.acquire) == 4) break;
        sleepMs(2);
    }
    try std.testing.expectEqual(4, received.load(.acquire));
    try cluster.disconnect(0, 2);
    for (0..500) |_| {
        if (completed.load(.acquire) == 4) break;
        sleepMs(2);
    }
    try std.testing.expectEqual(4, completed.load(.acquire));
    const req: Counter.Request = .get;
    try std.testing.expectEqual(7, try client.dist.callByName(other.id, "counter", req, i64, 1000, a));
    try cluster.connect(2, 0);
    sleepMs(40);
    try std.testing.expectEqual(4, received.load(.acquire));
}

test "dist: silent authenticated peer expires without TCP EOF" {
    const io = std.testing.io;
    const addr = "127.0.0.1:49644";
    const endpoint = try std.Io.net.IpAddress.parseLiteral(addr);
    var server = try endpoint.listen(io, .{ .reuse_address = true });
    defer server.deinit(io);
    var capture = WireCapture{ .server = &server, .cookie = "test-only", .silent = true };
    const c = try Node.init(std.testing.allocator, io, "heartbeat", .{ .cookie = capture.cookie, .distribution = .{ .heartbeat_ms = 20, .peer_timeout_ms = 150 }, .log_sink = .none });
    defer c.deinit();
    const t = try std.Thread.spawn(.{}, WireCapture.run, .{&capture});
    const id = c.dist.connect(addr) catch |err| {
        t.join();
        return err;
    };
    const result = awaitPeer(c, id, false);
    c.dist.disconnect(id);
    t.join();
    try result;
    try std.testing.expect(capture.verified);
}

const RelationProbe = struct {
    pub const State = struct { downs: u32 = 0, exits: u32 = 0, last: otp.Ref = 0, disconnected: bool = false, killed: bool = false };
    pub const Reply = State;
    pub fn init(_: std.mem.Allocator, _: void) !State {
        return .{};
    }
    pub fn handle_call(st: *State, _: *gen_server.Context, _: Pid, _: otp.Ref, _: void) !gen_server.CallAction(State) {
        return .{ .reply = st.* };
    }
    pub fn handle_down(st: *State, _: *gen_server.Context, _: Pid, ref: otp.Ref, reason: ExitReason) !gen_server.CastAction {
        st.downs += 1;
        st.last = ref;
        st.disconnected = std.mem.eql(u8, reason.msg, "noconnection");
        st.killed = reason.kind == .killed;
        return .ok;
    }
    pub fn handle_exit(st: *State, _: *gen_server.Context, _: Pid, _: ExitReason) !gen_server.CastAction {
        st.exits += 1;
        return .ok;
    }
};
const RelationSrv = gen_server.Server(RelationProbe);
fn awaitRelations(node: *Node, watch: Pid, downs: u32, exits: u32) !RelationProbe.State {
    for (0..500) |_| {
        const got = try RelationSrv.call(node, watch, {}, 1000);
        if (got.downs == downs and got.exits == exits) return got;
        sleepMs(2);
    }
    return error.MissingRelationSignal;
}

const RemoteFixture = struct {
    fn start(n: *Node, bytes: []const u8) !Pid {
        const args = try edf.decode(Counter.Args, n.alloc, bytes);
        return CounterSrv.start(n, args, .{});
    }
    fn allowSpawn(peer: []const u8, _: []const u8) bool {
        return std.mem.eql(u8, peer, "operator");
    }
    fn allowStop(peer: []const u8, _: Pid, brutal: bool) bool {
        return brutal and std.mem.eql(u8, peer, "operator");
    }
    const policy = otp.dist.remote.Policy{ .allow_unencrypted_control = true, .factories = &.{.{ .name = "counter", .start = start }}, .allow_spawn = allowSpawn, .allow_stop = allowStop };
};

test "dist: registered remote spawn, spawnMonitor, spawnLink and independent stop policy" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const addr = "127.0.0.1:49651";
    const server = try Node.init(a, io, "factory", .{ .cookie = "test-only", .listen = addr, .log_sink = .none, .distribution = .{ .remote = RemoteFixture.policy } });
    defer server.deinit();
    const client = try Node.init(a, io, "operator", .{ .cookie = "test-only", .log_sink = .none });
    defer client.deinit();
    const other = try Node.init(a, io, "unauthorized", .{ .cookie = "test-only", .log_sink = .none });
    defer other.deinit();
    const id = try client.dist.connect(addr);
    _ = try other.dist.connect(addr);
    const owner = try RelationSrv.start(client, {}, .{ .trap_exit = true });
    const args = Counter.Args{ .start = 12 };
    var protected_policy = RemoteFixture.policy;
    protected_policy.allow_unencrypted_control = false;
    const protected = try Node.init(a, io, "protected", .{ .cookie = "test-only", .listen = "127.0.0.1:49653", .log_sink = .none, .distribution = .{ .remote = protected_policy } });
    defer protected.deinit();
    _ = try client.dist.connect("127.0.0.1:49653");
    try std.testing.expectError(error.Unauthorized, client.dist.spawn(protected.id, "counter", args, 1000));
    try std.testing.expectEqual(0, protected.snapshot().spawned);
    const before = server.snapshot().spawned;
    try std.testing.expectError(error.Unauthorized, other.dist.spawn(id, "counter", args, 1000));
    try std.testing.expectError(error.Unauthorized, client.dist.spawn(id, "unregistered", args, 1000));
    try std.testing.expectError(error.SpawnFailed, client.dist.spawn(id, "counter", false, 1000));
    try std.testing.expectError(error.NoProcess, client.dist.spawnMonitor(id, Pid.zero, "counter", args, 1000));
    try std.testing.expectEqual(before, server.snapshot().spawned);
    const pid = try client.dist.spawn(id, "counter", args, 1000);
    try std.testing.expectError(error.Unauthorized, other.dist.stop(pid, true, 1000));
    try std.testing.expectError(error.Unauthorized, client.dist.stop(pid, false, 1000));
    const get: Counter.Request = .get;
    var reply = try client.callPayload(runtime.currentPid(client), pid, .{ .bytes = try edf.encode(a, get) }, 1000);
    defer reply.deinit(a);
    try std.testing.expectEqual(12, try edf.decode(i64, a, reply.bytes));
    try client.dist.stop(pid, true, 1000);
    try std.testing.expect(runtime.waitDead(server, pid, 1000));
    try std.testing.expectError(error.NoProcess, client.dist.stop(pid, true, 1000));
    const watched = try client.dist.spawnMonitor(id, owner, "counter", args, 1000);
    const linked = try client.dist.spawnLink(id, owner, "counter", args, 1000);
    try client.dist.stop(watched.pid, true, 1000);
    try client.dist.stop(linked, true, 1000);
    const got = try awaitRelations(client, owner, 1, 1);
    try std.testing.expect(got.killed);
    try std.testing.expectEqual(watched.ref, got.last);
}

test "dist: cancel, unlink, trap_exit, stale DOWN and competing exit/disconnect" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const addr = "127.0.0.1:49652";
    const server = try Node.init(a, io, "relation-server", .{ .cookie = "test-only", .listen = addr, .log_sink = .none });
    defer server.deinit();
    const client = try Node.init(a, io, "relation-client", .{ .cookie = "test-only", .log_sink = .none });
    defer client.deinit();
    const watch = try RelationSrv.start(client, {}, .{ .trap_exit = true });
    const barrier = try CounterSrv.start(server, .{}, .{ .name = "barrier" });
    const get: Counter.Request = .get;
    const id = try client.dist.connect(addr);
    try std.testing.expectError(error.Unauthorized, client.dist.stop(barrier, true, 1000));
    try std.testing.expectError(error.Unauthorized, client.dist.spawn(id, "counter", {}, 1000));
    const cancelled = client.monitor(watch, barrier);
    client.link(watch, barrier);
    client.demonitor(cancelled);
    client.unlink(watch, barrier);
    _ = try client.dist.callByName(id, "barrier", get, i64, 1000, a);
    const target = try CounterSrv.start(server, .{}, .{});
    const ref = client.monitor(watch, target);
    client.link(watch, target);
    client.link(watch, target);
    _ = try client.dist.callByName(id, "barrier", get, i64, 1000, a);
    server.kill(target);
    const got = try awaitRelations(client, watch, 1, 1);
    try std.testing.expect(got.killed and got.last == ref);
    try std.testing.expect(server.dist.signal(.{ .kind = .down, .from = target, .to = watch, .ref = ref }));
    const untrapped = try CounterSrv.start(client, .{}, .{});
    const opposite = try CounterSrv.start(server, .{}, .{});
    client.link(untrapped, opposite);
    const ref2 = client.monitor(watch, barrier);
    _ = try client.dist.callByName(id, "barrier", get, i64, 1000, a);
    server.dist.disconnect(client.id);
    const lost = try awaitRelations(client, watch, 2, 1);
    try std.testing.expect(lost.disconnected and lost.last == ref2);
    try std.testing.expect(runtime.waitDead(client, untrapped, 1000));
    try std.testing.expect(runtime.waitDead(server, opposite, 1000));
    for (0..5) |i| {
        _ = try client.dist.connect(addr);
        const child = try CounterSrv.start(server, .{}, .{});
        const r = client.monitor(watch, child);
        _ = try client.dist.callByName(id, "barrier", get, i64, 1000, a);
        server.kill(child);
        server.dist.disconnect(client.id);
        const final = try awaitRelations(client, watch, @intCast(i + 3), 1);
        try std.testing.expectEqual(r, final.last);
        try awaitPeer(client, id, false);
    }
    sleepMs(30);
    try std.testing.expectEqual(7, (try RelationSrv.call(client, watch, {}, 1000)).downs);
}

test "rpc: ordered mixed outcomes, fanout deadlines, cancellation and late replies" {
    const rpc = otp.rpc;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var cluster = try otp.testing.Cluster.init(a, io, &.{ "rpc-caller", "rpc-server" });
    defer cluster.deinit();
    const n = try cluster.node(0);
    const b = try cluster.node(1);
    try cluster.connect(0, 1);
    const id = b.id;
    const get: Counter.Request = .get;
    _ = try CounterSrv.start(b, .{ .start = 10 }, .{ .name = "counter" });
    _ = try CounterSrv.start(n, .{ .start = 7 }, .{ .name = "counter" });
    try rpc.cast(n, id, "counter", Counter.Msg{ .add_async = 2 });
    const out = try rpc.multicall(n, &.{ id, n.id, id, id +% 1 }, "counter", get, i64, 1000, a);
    defer rpc.freeOutcomes(i64, a, out);
    try std.testing.expectEqual(12, try out[0].result);
    try std.testing.expectEqual(7, try out[1].result);
    try std.testing.expectEqual(12, try out[2].result);
    try std.testing.expectError(error.Transport, out[3].result);
    const empty = try rpc.multicall(n, &.{}, "counter", get, i64, 1000, a);
    defer rpc.freeOutcomes(i64, a, empty);
    try std.testing.expectEqual(0, empty.len);
    try std.testing.expectError(error.InvalidReply, rpc.call(n, id, "counter", get, bool, 1000, a));
    try std.testing.expectError(error.NoProcess, rpc.call(n, id, "missing", get, i64, 1000, a));
    var received = std.atomic.Value(u32).init(0);
    _ = try gen_server.Server(PendingProbe).start(b, &received, .{ .name = "wait" });
    var slow = try rpc.request(n, id, "wait", {}, void, 40);
    defer slow.deinit();
    var fast = try rpc.request(n, id, "counter", get, i64, 1000);
    defer fast.deinit();
    try std.testing.expectEqual(12, try fast.collect(a));
    try std.testing.expectError(error.AlreadyCollected, fast.collect(a));
    sleepMs(70);
    try std.testing.expect(slow.ready());
    try std.testing.expectError(error.Timeout, slow.collect(a));
    for (0..20) |_| {
        var cancelled = try rpc.request(n, id, "counter", get, i64, 1000);
        cancelled.deinit();
        cancelled.deinit();
    }
    try std.testing.expectError(error.NoProcess, rpc.call(n, n.id, "missing", get, i64, 1000, a));
    _ = try CounterSrv.start(b, .{}, .{ .name = "crasher" });
    const crash: Counter.Request = .crash;
    try std.testing.expectError(error.RemoteFailure, rpc.call(n, id, "crasher", crash, i64, 1000, a));
    var pending = try rpc.request(n, id, "wait", {}, void, 2000);
    defer pending.deinit();
    try std.testing.expectEqual(12, try rpc.call(n, id, "counter", get, i64, 1000, a));
    b.dist.disconnect(n.id);
    try std.testing.expectError(error.Transport, pending.collect(a));
    try std.testing.expectError(error.Transport, rpc.cast(n, id, "counter", Counter.Msg.reset));
}

test "rpc: fiber collection yields, returns owned data and times out without blocking local dispatch" {
    const a = std.testing.allocator;
    const n = try makeTestNode(a, "rpc-fiber");
    defer n.deinit();
    const Text = struct {
        pub const State = void;
        pub const Reply = []const u8;
        pub fn init(_: std.mem.Allocator, _: void) !State {}
        pub fn handle_call(_: *void, _: *gen_server.Context, _: Pid, _: otp.Ref, _: void) !gen_server.CallAction(Reply) {
            return .{ .reply = "owned" };
        }
    };
    const Collect = struct {
        pub const State = void;
        pub const Reply = bool;
        pub fn init(_: std.mem.Allocator, _: void) !State {}
        pub fn handle_call(_: *void, ctx: *gen_server.Context, _: Pid, _: otp.Ref, _: void) !gen_server.CallAction(bool) {
            const node = ctx.node;
            const rpc = otp.rpc;
            var req = try rpc.request(node, node.id, "wait", {}, void, 30);
            defer req.deinit();
            const all = try rpc.multicall(node, &.{ node.id, node.id }, "text", {}, []const u8, 1000, node.alloc);
            defer rpc.freeOutcomes([]const u8, node.alloc, all);
            for (all) |entry| if (!std.mem.eql(u8, try entry.result, "owned")) return error.InvalidReply;
            if (req.collect(node.alloc)) |_| return error.UnexpectedReply else |err| return .{ .reply = err == error.Timeout };
        }
    };
    var received = std.atomic.Value(u32).init(0);
    _ = try gen_server.Server(PendingProbe).start(n, &received, .{ .name = "wait" });
    _ = try gen_server.Server(Text).start(n, {}, .{ .name = "text" });
    const Srv = gen_server.Server(Collect);
    const pid = try Srv.start(n, {}, .{});
    try std.testing.expect(try Srv.call(n, pid, {}, 2000));
    try std.testing.expectEqual(1, received.load(.acquire));
}

test "discovery: stable static precedence, provider lifetime, bounded refresh and identity checks" {
    const d = otp.discovery;
    const a = std.testing.allocator;
    const io = std.testing.io;
    const addr = "127.0.0.1:49681";
    const b = try Node.init(a, io, "seed", .{ .cookie = "fixture", .listen = addr, .log_sink = .none });
    defer b.deinit();
    const n = try Node.init(a, io, "client", .{ .cookie = "fixture", .log_sink = .none });
    defer n.deinit();
    const Mock = struct {
        fail: bool = false,
        fn resolve(ctx: *anyopaque, alloc: std.mem.Allocator) ![]const d.Peer {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (self.fail) return error.Unavailable;
            const peers = try alloc.alloc(d.Peer, 2);
            peers[0] = .{ .name = "seed", .address = "invalid" };
            peers[1] = .{ .name = try alloc.dupe(u8, "other"), .address = "invalid" };
            return peers;
        }
    };
    var mock = Mock{};
    var sources = d.Sources{ .peers = &.{ .{ .name = "client", .address = "ignored" }, .{ .name = "seed", .address = addr } }, .provider = .{ .context = &mock, .resolve = Mock.resolve }, .max_candidates = 3 };
    try std.testing.expectError(error.TooManyCandidates, d.refresh(n, sources, a));
    try std.testing.expectError(error.HandshakeFailed, n.dist.connectNamed("wrong", addr));
    try std.testing.expect(!n.dist.connected(b.id));
    sources.max_candidates = 4;
    var connection: u64 = 0;
    for (0..2) |_| {
        const results = try d.refresh(n, sources, a);
        defer a.free(results);
        try std.testing.expectEqual(2, results.len);
        try results[0].result;
        if (results[1].result) |_| return error.UnexpectedDial else |_| {}
        const current = n.dist.session(b.id).?.connection;
        if (connection != 0) try std.testing.expectEqual(connection, current);
        connection = current;
    }
    mock.fail = true;
    try std.testing.expectError(error.Unavailable, d.refresh(n, sources, a));
    const empty = try d.refresh(n, .{}, a);
    defer a.free(empty);
    try std.testing.expectEqual(0, empty.len);
    try std.testing.expect(n.dist.connected(b.id));
}

test "global: export ownership, local collisions, withdrawal and process reuse" {
    const g = otp.global;
    const node = try makeTestNode(std.testing.allocator, "exports");
    defer node.deinit();
    const p = try CounterSrv.start(node, .{}, .{ .name = "private" });
    const q = try CounterSrv.start(node, .{}, .{});
    try std.testing.expectError(error.DirectoryNotStarted, g.register(node, "private", p));
    _ = try g.start(node);
    try std.testing.expectError(error.NameTaken, g.start(node));
    try std.testing.expectError(error.InvalidName, g.register(node, "", p));
    try std.testing.expectError(error.InvalidName, g.register(node, &@as([129]u8, @splat('a')), p));
    try std.testing.expectError(error.InvalidTimeout, g.resolve(node, "private", 0));
    try std.testing.expectError(error.NoProcess, g.register(node, "private", Pid.zero));
    try std.testing.expect((try g.resolve(node, "private", 1000)).winner == null);
    try g.register(node, "private", p);
    try g.register(node, "private", p);
    try std.testing.expectError(error.NameTaken, g.register(node, "private", q));
    try std.testing.expectError(error.NotOwner, g.unregister(node, "private", q));
    try g.unregister(node, "private", p);
    try std.testing.expectEqual(p, node.whereis("private").?);
    try std.testing.expectEqual(0, (try g.resolve(node, "private", 1000)).claims);
    try g.register(node, "private", p);
    node.unregisterName("private");
    try node.registerName(p, "renamed");
    try std.testing.expectEqual(0, (try g.resolve(node, "renamed", 1000)).claims);
    try g.register(node, "renamed", p);
    node.kill(p);
    try std.testing.expect(runtime.waitDead(node, p, 1000));
    _ = try CounterSrv.start(node, .{}, .{ .name = "renamed" });
    try std.testing.expectEqual(0, (try g.resolve(node, "renamed", 1000)).claims);
}

test "global: three-node mesh, deterministic conflict, partition, rejoin and promotion" {
    const g = otp.global;
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var cluster = try otp.testing.Cluster.init(alloc, io, &.{ "global-a", "global-b", "global-c" });
    defer cluster.deinit();
    const a = try cluster.node(0);
    const b = try cluster.node(1);
    const c = try cluster.node(2);
    const addr_b = try cluster.address(1);
    const addr_c = try cluster.address(2);
    _ = try g.start(a);
    _ = try g.start(b);
    const seeds = otp.discovery.Sources{ .peers = &.{ .{ .name = b.name, .address = addr_b }, .{ .name = c.name, .address = addr_c } } };
    const outcomes = try otp.discovery.refresh(a, seeds, alloc);
    defer alloc.free(outcomes);
    for (outcomes) |out| try out.result;
    try std.testing.expectEqual(1, (try g.resolve(a, "svc", 1000)).unavailable);
    _ = try g.start(c);
    try cluster.connect(1, 2);
    const left = try CounterSrv.start(b, .{}, .{});
    const right = try CounterSrv.start(c, .{}, .{});
    try g.register(b, "svc", left);
    try g.register(c, "svc", right);
    const winner = if (b.id < c.id) left else right;
    const backup = if (b.id < c.id) right else left;
    for ([_]*Node{ a, b, c }) |n| {
        const result = try g.resolve(n, "svc", 1000);
        try std.testing.expectEqual(2, result.claims);
        try std.testing.expectEqual(0, result.unavailable);
        try std.testing.expectEqual(winner, result.winner.?);
    }
    a.dist.disconnect(winner.node);
    try std.testing.expectEqual(backup, (try g.resolve(a, "svc", 1000)).winner.?);
    const rejoin = try otp.discovery.refresh(a, seeds, alloc);
    defer alloc.free(rejoin);
    for (rejoin) |out| try out.result;
    try std.testing.expectEqual(winner, (try g.resolve(a, "svc", 1000)).winner.?);
    const owner = if (winner.node == b.id) b else c;
    owner.kill(winner);
    try std.testing.expect(runtime.waitDead(owner, winner, 1000));
    try std.testing.expectEqual(backup, (try g.resolve(a, "svc", 1000)).winner.?);
}

const PgWatcher = struct {
    pub const Msg = otp.pg.Event;
    pub const State = struct { joins: u32 = 0, leaves: u32 = 0, ref: otp.Ref = 0, last: Pid = .zero };
    pub const Reply = State;
    pub fn init(_: std.mem.Allocator, _: void) !State {
        return .{};
    }
    pub fn handle_info(s: *State, _: *gen_server.Context, _: Pid, event: Msg) !gen_server.CastAction {
        if (event.kind == .join) s.joins += event.count else s.leaves += event.count;
        s.last = event.pid;
        s.ref = event.ref;
        return .ok;
    }
    pub fn handle_call(s: *State, _: *gen_server.Context, _: Pid, _: otp.Ref, _: void) !gen_server.CallAction(Reply) {
        return .{ .reply = s.* };
    }
};
const PgWatcherSrv = gen_server.Server(PgWatcher);
fn expectGroup(n: *Node, name: []const u8, pid: Pid, count: usize) !void {
    const a = std.testing.allocator;
    for (0..500) |_| {
        const list = try otp.pg.members(n, name, a);
        defer a.free(list);
        if (list.len == count) {
            for (list) |member| try std.testing.expectEqual(pid, member);
            return;
        }
        sleepMs(2);
    }
    return error.MembershipTimeout;
}

test "pg: atomic subscription, multiplicity, ownership and exit cleanup" {
    const pg = otp.pg;
    const a = std.testing.allocator;
    const n = try makeTestNode(a, "pg-local");
    defer n.deinit();
    const member = try CounterSrv.start(n, .{}, .{});
    const watcher = try PgWatcherSrv.start(n, {}, .{});
    try std.testing.expectError(error.InvalidGroup, pg.join(n, "", member));
    try std.testing.expectError(error.InvalidGroup, pg.join(n, &@as([129]u8, @splat('x')), member));
    try std.testing.expectError(error.NoProcess, pg.join(n, "jobs", Pid.zero));
    try std.testing.expectError(error.NotMember, pg.leave(n, "jobs", member));
    try pg.join(n, "jobs", member);
    const sub = try pg.subscribe(n, "jobs", watcher, a);
    defer a.free(sub.initial);
    try std.testing.expectEqualSlices(Pid, &.{member}, sub.initial);
    try std.testing.expectError(error.NotMember, pg.unsubscribe(n, "jobs", member, sub.ref));
    try pg.join(n, "jobs", member);
    try pg.leave(n, "jobs", member);
    try pg.join(n, "jobs", member);
    try pg.join(n, "other", member);
    try expectGroup(n, "jobs", member, 2);
    n.kill(member);
    try std.testing.expect(runtime.waitDead(n, member, 1000));
    try expectGroup(n, "jobs", member, 0);
    try expectGroup(n, "other", member, 0);
    const state = try PgWatcherSrv.call(n, watcher, {}, 1000);
    try std.testing.expectEqual(2, state.joins);
    try std.testing.expectEqual(3, state.leaves);
    try std.testing.expectEqual(member, state.last);
    try std.testing.expectEqual(sub.ref, state.ref);
    try pg.unsubscribe(n, "jobs", watcher, sub.ref);
    try pg.join(n, "jobs", watcher);
    try std.testing.expectEqual(state, try PgWatcherSrv.call(n, watcher, {}, 1000));
    const sub2 = try pg.subscribe(n, "other", watcher, a);
    defer a.free(sub2.initial);
    n.kill(watcher);
    try std.testing.expect(runtime.waitDead(n, watcher, 1000));
    try std.testing.expectEqual(0, n.pg.groups.count());
}

test "pg: direct peers only, replacement, partition and reconciliation" {
    const pg = otp.pg;
    const a = std.testing.allocator;
    const io = std.testing.io;
    const addr = "127.0.0.1:49685";
    const other = "127.0.0.1:49686";
    const host = try Node.init(a, io, "pg-host", .{ .listen = addr, .cookie = "fixture", .log_sink = .none });
    defer host.deinit();
    const hub = try Node.init(a, io, "pg-hub", .{ .listen = other, .cookie = "fixture", .log_sink = .none });
    defer hub.deinit();
    const leaf = try Node.init(a, io, "pg-leaf", .{ .cookie = "fixture", .log_sink = .none });
    defer leaf.deinit();
    const p = try CounterSrv.start(host, .{}, .{});
    try pg.join(host, "jobs", p);
    try pg.join(host, "jobs", p);
    try std.testing.expectError(error.NoProcess, pg.join(hub, "jobs", p));
    const watcher = try PgWatcherSrv.start(hub, {}, .{});
    const sub = try pg.subscribe(hub, "jobs", watcher, a);
    defer a.free(sub.initial);
    _ = try hub.dist.connect(addr);
    try expectGroup(hub, "jobs", p, 2);
    _ = try leaf.dist.connect(other);
    const local = try pg.localMembers(hub, "jobs", a);
    defer a.free(local);
    try std.testing.expectEqual(0, local.len);
    try pg.leave(host, "jobs", p);
    try expectGroup(hub, "jobs", p, 1);
    try expectGroup(leaf, "jobs", p, 0);
    _ = try hub.dist.connect(addr);
    try awaitPeer(host, hub.id, true);
    const barrier = try CounterSrv.start(host, .{}, .{ .name = "barrier" });
    _ = try hub.dist.callByName(host.id, "barrier", @as(Counter.Request, .get), i64, 1000, a);
    try expectGroup(hub, "jobs", p, 1);
    hub.dist.disconnect(host.id);
    try expectGroup(hub, "jobs", p, 0);
    try pg.leave(host, "jobs", p);
    try pg.join(host, "jobs", barrier);
    _ = try hub.dist.connect(addr);
    try expectGroup(hub, "jobs", barrier, 1);
    host.kill(barrier);
    try expectGroup(hub, "jobs", barrier, 0);
    const state = try PgWatcherSrv.call(hub, watcher, {}, 1000);
    try std.testing.expectEqual(4, state.joins);
    try std.testing.expectEqual(4, state.leaves);
    try std.testing.expectEqual(sub.ref, state.ref);
}

test "pg: bound local and peer membership counts and evict incomplete views" {
    const pg = otp.pg;
    const a = std.testing.allocator;
    const io = std.testing.io;
    const addr = "127.0.0.1:49687";
    const server = try Node.init(a, io, "pg-source", .{ .listen = addr, .cookie = "fixture", .log_sink = .none, .distribution = .{ .max_group_memberships = 2 } });
    defer server.deinit();
    const client = try Node.init(a, io, "pg-limited", .{ .cookie = "fixture", .log_sink = .none, .distribution = .{ .max_group_memberships = 1 } });
    defer client.deinit();
    const pid = try CounterSrv.start(server, .{}, .{});
    _ = try client.dist.connect(addr);
    try pg.join(server, "a", pid);
    try expectGroup(client, "a", pid, 1);
    try pg.join(server, "a", pid);
    try std.testing.expectError(error.GroupLimit, pg.join(server, "b", pid));
    try awaitPeer(client, server.id, false);
    try expectGroup(client, "a", pid, 0);
    try pg.leave(server, "a", pid);
    try pg.join(server, "b", pid);
    server.kill(pid);
    try std.testing.expect(runtime.waitDead(server, pid, 1000));
    try std.testing.expectEqual(0, server.pg.local_count);
}

const distributed_app = otp.distributed_application;
const appDefs = [_]otp.application.App{.{ .name = "singleton" }};
const TestFence = struct {
    dead: ?distributed_app.Host = null,
    fn confirm(raw: *anyopaque, name: []const u8, grant: distributed_app.Grant) !void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (!std.mem.eql(u8, name, "singleton") or self.dead == null or !std.meta.eql(self.dead.?, grant.host)) return error.NotFenced;
    }
};

test "distributed application: partition is not a fence; rejoin, takeover and confirmed failover" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const addr = "127.0.0.1:49691";
    const backup = "127.0.0.1:49692";
    const c = try Node.init(a, io, "coordinator", .{ .cookie = "fixture", .log_sink = .none });
    defer c.deinit();
    const b = try Node.init(a, io, "candidate-b", .{ .cookie = "fixture", .listen = addr, .log_sink = .none });
    defer b.deinit();
    const d = try Node.init(a, io, "candidate-d", .{ .cookie = "fixture", .listen = backup, .log_sink = .none });
    var open = true;
    defer if (open) d.deinit();
    const cfg = distributed_app.Config{ .coordinator = distributed_app.Host.of(c), .applications = &appDefs, .allow_unencrypted_control = true };
    _ = try distributed_app.install(b, cfg);
    _ = try distributed_app.install(d, cfg);
    _ = try c.dist.connect(addr);
    _ = try c.dist.connect(backup);
    const first = distributed_app.Host.of(b);
    const second = distributed_app.Host.of(d);
    var placement = distributed_app.Placement{ .coordinator = c, .name = "singleton", .timeout_ms = 2000 };
    try placement.start(first);
    const initial = placement.owner.?;
    var duplicate = distributed_app.Placement{ .coordinator = c, .name = "singleton" };
    try std.testing.expectError(error.StaleGeneration, duplicate.start(second));
    try std.testing.expect(otp.application.isRunning(b, "singleton"));
    try std.testing.expectError(error.AlreadyAssigned, placement.start(second));
    try std.testing.expectError(error.SameOwner, placement.takeover(first));
    c.dist.disconnect(b.id);
    try std.testing.expectError(error.Unreachable, placement.takeover(second));
    var proof = TestFence{};
    const fence = distributed_app.Fence{ .context = &proof, .confirm = TestFence.confirm };
    try std.testing.expectError(error.NotFenced, placement.failover(initial, second, fence));
    try std.testing.expect(otp.application.isRunning(b, "singleton"));
    try std.testing.expect(!otp.application.isRunning(d, "singleton"));
    _ = try c.dist.connect(addr);
    try placement.takeover(second);
    try std.testing.expect(!otp.application.isRunning(b, "singleton"));
    try std.testing.expect(otp.application.isRunning(d, "singleton"));
    const current = placement.owner.?;
    try std.testing.expectError(error.StaleGeneration, placement.failover(initial, first, fence));
    d.deinit();
    open = false;
    proof.dead = second;
    try placement.failover(current, first, fence);
    try std.testing.expect(otp.application.isRunning(b, "singleton"));
    try std.testing.expect(placement.owner.?.epoch > current.epoch);
    const restarted = try Node.init(a, io, "candidate-d", .{ .cookie = "fixture", .listen = backup, .log_sink = .none });
    defer restarted.deinit();
    _ = try distributed_app.install(restarted, cfg);
    _ = try c.dist.connect(backup);
    try std.testing.expectError(error.Unreachable, placement.takeover(second));
    try std.testing.expect(!otp.application.isRunning(restarted, "singleton"));
    try placement.stop();
    try std.testing.expectError(error.NotAssigned, placement.stop());
}

test "distributed application: deny unencrypted control and wrong coordinator; reject invalid configuration" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const b = try Node.init(a, io, "protected-app", .{ .cookie = "fixture", .listen = "127.0.0.1:49693", .log_sink = .none });
    defer b.deinit();
    const c = try Node.init(a, io, "app-client", .{ .cookie = "fixture", .log_sink = .none });
    defer c.deinit();
    const host = distributed_app.Host.of(b);
    try std.testing.expectError(error.DuplicateApplication, distributed_app.install(b, .{ .coordinator = host, .applications = &.{ appDefs[0], appDefs[0] } }));
    _ = try distributed_app.install(b, .{ .coordinator = distributed_app.Host.of(c), .applications = &appDefs });
    _ = try c.dist.connect("127.0.0.1:49693");
    var remote_placement = distributed_app.Placement{ .coordinator = c, .name = "singleton", .timeout_ms = 1000 };
    try std.testing.expectError(error.Unauthorized, remote_placement.start(host));
    var local_placement = distributed_app.Placement{ .coordinator = b, .name = "singleton", .timeout_ms = 1000 };
    try std.testing.expectError(error.Unauthorized, local_placement.start(host));
    try std.testing.expect(!otp.application.isRunning(b, "singleton"));
}

test "distributed application: reject replay, conflicting starts and unconfirmed drain" {
    const D = distributed_app;
    const n = try makeTestNode(std.testing.allocator, "local-placement");
    defer n.deinit();
    const host = D.Host.of(n);
    const Drain = struct {
        var ready = std.atomic.Value(bool).init(false);
        fn check(_: *Node, _: []const u8) bool {
            return ready.load(.acquire);
        }
    };
    Drain.ready.store(false, .release);
    const cfg = D.Config{ .coordinator = host, .applications = &appDefs, .quiescent = Drain.check };
    _ = try D.install(n, cfg);
    try std.testing.expectError(error.AlreadyInstalled, D.install(n, cfg));
    var p = D.Placement{ .coordinator = n, .name = "absent", .timeout_ms = 1000 };
    try std.testing.expectError(error.UnknownApplication, p.start(host));
    try std.testing.expect(p.owner == null);
    p = .{ .coordinator = n, .name = "singleton", .timeout_ms = 1000 };
    try p.start(host);
    try std.testing.expectError(error.Unconfirmed, p.stop());
    try std.testing.expect(p.uncertain and p.owner != null);
    try std.testing.expectError(error.AlreadyAssigned, p.start(host));
    Drain.ready.store(true, .release);
    try p.stop();
    var stale = D.Placement{ .coordinator = n, .name = "singleton", .timeout_ms = 1000 };
    try std.testing.expectError(error.StaleGeneration, stale.start(host));
    try std.testing.expect(!otp.application.isRunning(n, "singleton"));
    try p.start(host);
    try p.stop();
}

test "distributed application: timed-out start retains its claim until acknowledged stop" {
    const D = distributed_app;
    const a = std.testing.allocator;
    const io = std.testing.io;
    const c = try Node.init(a, io, "timeout-controller", .{ .cookie = "fixture", .log_sink = .none });
    defer c.deinit();
    const addr = "127.0.0.1:49694";
    const b = try Node.init(a, io, "timeout-worker", .{ .cookie = "fixture", .listen = addr, .log_sink = .none });
    defer b.deinit();
    const cfg = D.Config{ .coordinator = D.Host.of(c), .applications = &appDefs, .allow_unencrypted_control = true };
    const agent = try D.install(b, cfg);
    _ = try D.install(c, cfg);
    _ = try c.dist.connect(addr);
    try otp.sys.@"suspend"(b, agent, 1000);
    var placement = D.Placement{ .coordinator = c, .name = "singleton", .timeout_ms = 40 };
    try std.testing.expectError(error.Timeout, placement.start(D.Host.of(b)));
    try std.testing.expect(placement.uncertain and placement.owner != null);
    try std.testing.expectError(error.AlreadyAssigned, placement.start(D.Host.of(c)));
    try otp.sys.@"resume"(b, agent, 1000);
    for (0..500) |_| {
        if (otp.application.isRunning(b, "singleton")) break;
        sleepMs(2);
    }
    try std.testing.expect(otp.application.isRunning(b, "singleton"));
    placement.timeout_ms = 2000;
    try placement.takeover(D.Host.of(c));
    try std.testing.expect(!otp.application.isRunning(b, "singleton"));
    try std.testing.expect(otp.application.isRunning(c, "singleton"));
    try placement.stop();
}

const TestSet = otp.ets.Table([]const u8, i64);
const TableOwner = struct {
    pub const State = void;
    pub const Request = union(enum) { create: otp.ets.Access, write: u64, transfer: struct { id: u64, to: Pid }, drop: u64 };
    pub const Reply = struct { id: u64 = 0, status: enum { ok, denied, missing, same } = .ok };
    pub fn init(_: std.mem.Allocator, _: void) !State {}
    pub fn handle_call(_: *State, ctx: *gen_server.Context, _: Pid, _: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        const result = execute(ctx.node, req) catch |err| return .{ .reply = .{ .status = switch (err) {
            error.AccessDenied => .denied,
            error.NoProcess => .missing,
            error.SameOwner => .same,
            else => return err,
        } } };
        return .{ .reply = result };
    }
    fn execute(node: *Node, req: Request) !Reply {
        switch (req) {
            .create => |access| {
                const t = try TestSet.create(node, .{ .access = access, .max_entries = 2 });
                try t.put("counter", 0);
                return .{ .id = t.id };
            },
            .write => |id| try (TestSet{ .node = node, .id = id }).put("counter", 1),
            .transfer => |r| try (TestSet{ .node = node, .id = r.id }).giveAway(r.to),
            .drop => |id| try (TestSet{ .node = node, .id = id }).drop(),
        }
        return .{};
    }
};
const OwnerServer = gen_server.Server(TableOwner);
fn testSet(node: *Node, owner: Pid, access: otp.ets.Access) !TestSet {
    const reply = try OwnerServer.call(node, owner, .{ .create = access }, 1000);
    return .{ .node = node, .id = reply.id };
}

test "ets: access modes, typed handles, transfer and owner cleanup" {
    const n = try makeTestNode(std.testing.allocator, "tables");
    defer n.deinit();
    const owner = try OwnerServer.start(n, {}, .{});
    const next = try OwnerServer.start(n, {}, .{});
    try std.testing.expectError(error.NotInProcess, TestSet.create(n, .{}));
    const private = try testSet(n, owner, .private);
    const t = try testSet(n, owner, .protected);
    try std.testing.expectError(error.AccessDenied, private.get("counter"));
    try std.testing.expectError(error.AccessDenied, t.put("counter", 4));
    try std.testing.expectError(error.AccessDenied, t.drop());
    const wrong = otp.ets.Table(u32, u32){ .node = n, .id = t.id };
    try std.testing.expectError(error.WrongTableType, wrong.get(0));
    try std.testing.expectEqual(.denied, (try OwnerServer.call(n, next, .{ .write = t.id }, 1000)).status);
    try std.testing.expectEqual(.same, (try OwnerServer.call(n, owner, .{ .transfer = .{ .id = t.id, .to = owner } }, 1000)).status);
    try std.testing.expectEqual(.missing, (try OwnerServer.call(n, owner, .{ .transfer = .{ .id = t.id, .to = Pid.zero } }, 1000)).status);
    try std.testing.expectEqual(.ok, (try OwnerServer.call(n, owner, .{ .transfer = .{ .id = t.id, .to = next } }, 1000)).status);
    try std.testing.expectEqual(.denied, (try OwnerServer.call(n, owner, .{ .drop = t.id }, 1000)).status);
    n.kill(owner);
    try std.testing.expect(runtime.waitDead(n, owner, 1000));
    try std.testing.expectError(error.TableGone, private.count());
    try std.testing.expectEqual(.ok, (try OwnerServer.call(n, next, .{ .write = t.id }, 1000)).status);
    try std.testing.expectEqual(1, (try t.get("counter")).?);
    try std.testing.expectEqual(.ok, (try OwnerServer.call(n, next, .{ .drop = t.id }, 1000)).status);
    try std.testing.expectError(error.TableGone, t.get("counter"));
}

test "ets: copied keys, capacity, replace and overflow are atomic" {
    const n = try makeTestNode(std.testing.allocator, "updates");
    defer n.deinit();
    const owner = try OwnerServer.start(n, {}, .{});
    const t = try testSet(n, owner, .public);
    var key = [_]u8{ 'a', 'b' };
    try std.testing.expect(try t.insertNew(&key, 8));
    key[0] = 'x';
    try std.testing.expectEqual(8, (try t.get("ab")).?);
    try std.testing.expect(!try t.insertNew("ab", 1));
    try std.testing.expectError(error.TableFull, t.put("other", 3));
    try std.testing.expect(!try t.compareExchange("ab", 1, 3));
    try std.testing.expect(try t.compareExchange("ab", 8, 9));
    try std.testing.expectEqual(9, (try t.take("ab")).?);
    try std.testing.expect(try t.take("ab") == null);
    try std.testing.expectError(error.NotFound, t.add("ab", 1));
    try t.put("counter", std.math.maxInt(i64));
    try std.testing.expectError(error.Overflow, t.add("counter", 1));
    try std.testing.expectEqual(std.math.maxInt(i64), (try t.get("counter")).?);
    try t.put("counter", std.math.minInt(i64));
    try std.testing.expectError(error.Overflow, t.add("counter", -1));
    try std.testing.expectEqual(1, try t.count());
}

const TableRace = struct {
    t: TestSet,
    reads: std.atomic.Value(u32) = .init(0),
    gone: std.atomic.Value(u32) = .init(0),
    failed: std.atomic.Value(bool) = .init(false),
    fn increment(self: *TableRace) void {
        for (0..2000) |_| _ = self.t.add("counter", 1) catch return self.failed.store(true, .release);
    }
    fn read(self: *TableRace) void {
        for (0..1000000) |_| {
            const value = self.t.get("counter") catch |err| {
                if (err == error.TableGone) _ = self.gone.fetchAdd(1, .release) else self.failed.store(true, .release);
                return;
            };
            if (value == null or value.? != 8000) return self.failed.store(true, .release);
            _ = self.reads.fetchAdd(1, .release);
        }
    }
    fn run(self: *TableRace, comptime worker: fn (*TableRace) void, owner: ?Pid) !void {
        var threads: [4]std.Thread = undefined;
        var started: usize = 0;
        defer for (threads[0..started]) |t| t.join();
        for (&threads) |*t| {
            t.* = try std.Thread.spawn(.{}, worker, .{self});
            started += 1;
        }
        if (owner) |pid| {
            for (0..500) |_| {
                if (self.reads.load(.acquire) > 100) break;
                sleepMs(1);
            }
            self.t.node.kill(pid);
        }
    }
};
test "ets: concurrent increments and concurrent readers during owner exit" {
    const n = try makeTestNode(std.testing.allocator, "race");
    defer n.deinit();
    const owner = try OwnerServer.start(n, {}, .{});
    var race = TableRace{ .t = try testSet(n, owner, .public) };
    try race.run(TableRace.increment, null);
    try std.testing.expectEqual(8000, (try race.t.get("counter")).?);
    try race.run(TableRace.read, owner);
    try std.testing.expect(!race.failed.load(.acquire));
    try std.testing.expect(race.reads.load(.acquire) > 100);
    try std.testing.expectEqual(4, race.gone.load(.acquire));
}

test "persistent_term: copied inputs, unchanged writes, retired leases and capacity recovery" {
    const n = try Node.init(std.testing.allocator, std.testing.io, "terms", .{ .persistent_term = .{ .max_entries = 1, .max_bytes = 7 }, .log_sink = .none });
    defer n.deinit();
    const cache = &n.persistent_term;
    try std.testing.expect(cache.get("k") == null);
    try std.testing.expectError(error.InvalidKey, cache.put("", "x"));
    var key = [_]u8{'k'};
    var data = [_]u8{ 'o', 'l', 'd' };
    try std.testing.expect(try cache.put(&key, &data));
    key[0] = 'x';
    data[0] = 'x';
    var old = cache.get("k").?;
    defer old.release();
    try std.testing.expect(!try cache.put("k", "old"));
    try std.testing.expectError(error.CacheFull, cache.put("other", ""));
    try std.testing.expectError(error.CacheFull, cache.put("k", "four"));
    try std.testing.expect(try cache.put("k", "new"));
    var current = cache.get("k").?;
    defer current.release();
    try std.testing.expectEqualStrings("new", current.bytes());
    try std.testing.expectEqualStrings("old", old.bytes());
    try std.testing.expectEqual(7, cache.stats().charged_bytes);
    try std.testing.expect(cache.erase("k"));
    try std.testing.expect(!cache.erase("k"));
    try std.testing.expect(cache.get("k") == null);
    try std.testing.expectEqualStrings("new", current.bytes());
    try std.testing.expectEqual(6, cache.stats().charged_bytes);
    old.release();
    old.release();
    current.release();
    try std.testing.expectEqual(0, cache.stats().charged_bytes);
    try std.testing.expectEqual(0, cache.stats().leases);
    try std.testing.expect(try cache.put("k", "123456"));
    try std.testing.expect(try cache.put("k", "abcdef"));
    try std.testing.expect(try cache.put("k", ""));
    var empty = cache.get("k").?;
    defer empty.release();
    try std.testing.expectEqual(0, empty.bytes().len);
}

fn termAllocationTest(a: std.mem.Allocator) !void {
    var cache = otp.persistent_term.Cache.init(a, std.testing.io, .{});
    defer cache.deinit();
    _ = try cache.put("key", "v1");
    var v = cache.get("key").?;
    defer v.release();
    _ = cache.put("key", "v2") catch |err| {
        var still = cache.get("key").?;
        defer still.release();
        try std.testing.expectEqualStrings("v1", still.bytes());
        try std.testing.expectEqual(5, cache.stats().charged_bytes);
        return err;
    };
    try std.testing.expectEqualStrings("v1", v.bytes());
}
test "persistent_term: allocation failures preserve published value" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, termAllocationTest, .{});
}

const TermRace = struct {
    cache: *otp.persistent_term.Cache,
    started: std.atomic.Value(u32) = .init(0),
    stop: std.atomic.Value(bool) = .init(false),
    invalid: std.atomic.Value(bool) = .init(false),
    fn reader(self: *TermRace) void {
        var first = self.cache.get("config").?;
        defer first.release();
        _ = self.started.fetchAdd(1, .release);
        while (!self.stop.load(.acquire)) {
            var v = self.cache.get("config") orelse continue;
            defer v.release();
            const b = v.bytes();
            if (!std.mem.eql(u8, b, "one") and !std.mem.eql(u8, b, "second version")) self.invalid.store(true, .release);
        }
        if (!std.mem.eql(u8, first.bytes(), "one")) self.invalid.store(true, .release);
    }
};
test "persistent_term: concurrent readers retain complete versions during replacement and erase" {
    const n = try makeTestNode(std.testing.allocator, "cache-race");
    defer n.deinit();
    const c = &n.persistent_term;
    _ = try c.put("config", "one");
    var race = TermRace{ .cache = c };
    {
        var threads: [4]std.Thread = undefined;
        var started: usize = 0;
        defer {
            race.stop.store(true, .release);
            for (threads[0..started]) |t| t.join();
        }
        for (&threads) |*t| {
            t.* = try std.Thread.spawn(.{}, TermRace.reader, .{&race});
            started += 1;
        }
        for (0..1000) |_| {
            if (race.started.load(.acquire) == 4) break;
            sleepMs(1);
        }
        try std.testing.expectEqual(4, race.started.load(.acquire));
        for (0..2000) |i| {
            if (i % 7 == 0) _ = c.erase("config");
            _ = try c.put("config", if (i % 2 == 0) "second version" else "one");
        }
        _ = c.erase("config");
        try std.testing.expect(c.stats().charged_bytes >= 3);
    }
    try std.testing.expect(!race.invalid.load(.acquire));
    try std.testing.expectEqual(0, c.stats().charged_bytes);
    try std.testing.expectEqual(0, c.stats().leases);
}

const RegistryWatcher = struct {
    pub const Msg = otp.registry.Event;
    pub const State = struct { history: u64 = 0, ref: otp.Ref = 0, last: Pid = .zero, bytes: usize = 0 };
    pub const Reply = State;
    pub fn init(_: std.mem.Allocator, _: void) !State {
        return .{};
    }
    pub fn handle_info(st: *State, _: *gen_server.Context, _: Pid, event: Msg) !gen_server.CastAction {
        if (!std.mem.eql(u8, event.name, "svc")) return error.WrongName;
        st.history = st.history * 10 + @as(u64, switch (event.kind) {
            .registered => 1,
            .updated => 2,
            .unregistered => 3,
            .exited => 4,
        });
        st.last = event.pid;
        st.ref = event.ref;
        st.bytes += event.metadata.len;
        return .ok;
    }
    pub fn handle_call(st: *State, _: *gen_server.Context, _: Pid, _: otp.Ref, _: void) !gen_server.CallAction(State) {
        return .{ .reply = st.* };
    }
};
const RegistrySrv = gen_server.Server(RegistryWatcher);

test "registry: atomic initial snapshot, legacy paths, replacement and watcher cleanup" {
    const r = otp.registry;
    const a = std.testing.allocator;
    const n = try Node.init(a, std.testing.io, "registry", .{ .registry = .{ .max_metadata_bytes = 4, .max_subscriptions = 1 }, .log_sink = .none });
    defer n.deinit();
    const watcher = try RegistrySrv.start(n, {}, .{});
    var name = [_]u8{ 's', 'v', 'c' };
    const sub = try r.subscribe(n, &name, watcher, a);
    name[0] = 'x';
    try std.testing.expect(sub.initial == null);
    try std.testing.expectError(error.SubscriptionLimit, r.subscribe(n, "other", watcher, a));
    const first = try CounterSrv.start(n, .{}, .{ .name = "svc" });
    const other = try CounterSrv.start(n, .{}, .{});
    try std.testing.expectError(error.NotSubscribed, r.unsubscribe(n, other, sub.ref));
    try std.testing.expectError(error.NotOwner, r.update(n, "svc", other, "x"));
    try std.testing.expectError(error.NotOwner, r.unregister(n, "svc", other));
    try std.testing.expectError(error.NameTaken, r.register(n, "svc", other, "x"));
    try std.testing.expectError(error.NoProcess, n.registerName(.{ .node = n.id +% 1, .id = other.id }, "foreign"));
    try std.testing.expectError(error.NameTooLong, r.register(n, &@as([129]u8, @splat('a')), other, ""));
    var data = [_]u8{ 't', 'e', 's', 't' };
    try r.update(n, "svc", first, &data);
    data[0] = 'x';
    try r.update(n, "svc", first, "test");
    try std.testing.expectError(error.MetadataTooLarge, r.update(n, "svc", first, "large"));
    const snapshot = (try r.lookup(n, "svc", a)).?;
    defer snapshot.deinit(a);
    n.unregisterName("svc");
    try std.testing.expect(try r.lookup(n, "svc", a) == null);
    try r.register(n, "svc", other, "v2");
    n.kill(other);
    try std.testing.expect(runtime.waitDead(n, other, 1000));
    try std.testing.expectEqualStrings("test", snapshot.metadata);
    const observed = try RegistrySrv.call(n, watcher, {}, 1000);
    try std.testing.expectEqual(12314, observed.history);
    try std.testing.expectEqual(12, observed.bytes);
    try std.testing.expectEqual(sub.ref, observed.ref);
    try std.testing.expectEqual(other, observed.last);
    try r.unsubscribe(n, watcher, sub.ref);
    try n.registerName(first, "svc");
    const second = try r.subscribe(n, "svc", watcher, a);
    const initial = second.initial.?;
    defer initial.deinit(a);
    try std.testing.expectEqual(first, initial.pid);
    try std.testing.expectEqual(0, initial.metadata.len);
    try std.testing.expectEqual(observed, try RegistrySrv.call(n, watcher, {}, 1000));
    n.kill(watcher);
    try std.testing.expect(runtime.waitDead(n, watcher, 1000));
    const replacement = try r.subscribe(n, "svc", first, a);
    defer replacement.initial.?.deinit(a);
    try r.unsubscribe(n, first, replacement.ref);
    try r.unregister(n, "svc", first);
    try std.testing.expectError(error.NotRegistered, r.update(n, "svc", first, ""));
}

const RegistryRace = struct {
    node: *Node,
    left: Pid,
    right: Pid,
    ready: std.atomic.Value(u32) = .init(0),
    stop: std.atomic.Value(bool) = .init(false),
    invalid: std.atomic.Value(bool) = .init(false),
    fn read(self: *RegistryRace) void {
        var first = true;
        while (!self.stop.load(.acquire)) {
            const entry = otp.registry.lookup(self.node, "svc", std.testing.allocator) catch return self.invalid.store(true, .release);
            const e = entry orelse continue;
            defer e.deinit(std.testing.allocator);
            const valid = (e.pid.eql(self.left) and std.mem.eql(u8, e.metadata, "left")) or (e.pid.eql(self.right) and std.mem.eql(u8, e.metadata, "right"));
            if (!valid) return self.invalid.store(true, .release);
            if (first) {
                _ = self.ready.fetchAdd(1, .release);
                first = false;
            }
        }
    }
};
test "registry: concurrent snapshots never mix owners and metadata" {
    const n = try makeTestNode(std.testing.allocator, "registry-race");
    defer n.deinit();
    const left = try CounterSrv.start(n, .{}, .{});
    const right = try CounterSrv.start(n, .{}, .{});
    var race = RegistryRace{ .node = n, .left = left, .right = right };
    try otp.registry.register(n, "svc", left, "left");
    var threads: [4]std.Thread = undefined;
    var started: usize = 0;
    {
        defer {
            race.stop.store(true, .release);
            for (threads[0..started]) |t| t.join();
        }
        for (&threads) |*t| {
            t.* = try std.Thread.spawn(.{}, RegistryRace.read, .{&race});
            started += 1;
        }
        for (0..500) |_| {
            if (race.ready.load(.acquire) == 4) break;
            sleepMs(2);
        }
        try std.testing.expectEqual(4, race.ready.load(.acquire));
        for (0..200) |i| {
            const even = i % 2 == 0;
            try otp.registry.unregister(n, "svc", if (even) left else right);
            try otp.registry.register(n, "svc", if (even) right else left, if (even) "right" else "left");
        }
    }
    try std.testing.expect(!race.invalid.load(.acquire));
}

const TestEvents = otp.gen_event.Manager(u32);
const EventTracker = struct {
    pub const State = u32;
    var total = std.atomic.Value(u32).init(0);
    var stopped = std.atomic.Value(u32).init(0);
    pub fn init(_: std.mem.Allocator) !State {
        return 0;
    }
    pub fn handle_event(s: *State, msg: u32) !otp.gen_event.Action {
        s.* += msg;
        total.store(s.*, .release);
        return .keep;
    }
    pub fn terminate(_: *State, _: otp.gen_event.Reason) void {
        _ = stopped.fetchAdd(1, .release);
    }
};
const EventFailure = struct {
    pub const State = u32;
    pub fn init(_: std.mem.Allocator) !State {
        return 0;
    }
    pub fn handle_event(s: *State, msg: u32) !otp.gen_event.Action {
        s.* += 1;
        if (msg == 0) return error.BadEvent;
        if (msg == 99) return .remove;
        return .keep;
    }
};
const EventNotice = struct {
    pub const Msg = otp.gen_event.Notice;
    pub const State = u32;
    pub const Reply = u32;
    pub fn init(_: std.mem.Allocator, _: void) !State {
        return 0;
    }
    pub fn handle_info(s: *State, _: *gen_server.Context, _: Pid, msg: Msg) !gen_server.CastAction {
        s.* = s.* * 10 + @as(u32, if (msg.restarted) 1 else 2);
        return .ok;
    }
    pub fn handle_call(s: *State, _: *gen_server.Context, _: Pid, _: otp.Ref, _: void) !gen_server.CallAction(Reply) {
        return .{ .reply = s.* };
    }
};
const NoticeSrv = gen_server.Server(EventNotice);

test "gen_event: isolated failure, bounded recovery, ordered removal and pub/sub" {
    const n = try makeTestNode(std.testing.allocator, "event-manager");
    defer n.deinit();
    const S = TestEvents.Server;
    const catalog = [_]TestEvents.Handler{ TestEvents.handler(EventFailure, 1), TestEvents.handler(EventTracker, 2) };
    const pid = try S.start(n, &catalog, .{});
    const owner = try NoticeSrv.start(n, {}, .{});
    EventTracker.total.store(0, .release);
    EventTracker.stopped.store(0, .release);
    try std.testing.expectEqual(.unknown, (try S.call(n, pid, .{ .add = 3 }, 1000)).status);
    try std.testing.expectEqual(.no_owner, (try S.call(n, pid, .{ .add_supervised = .{ .id = 1, .owner = pid, .max_restarts = 1 } }, 1000)).status);
    try std.testing.expectEqual(.ok, (try S.call(n, pid, .{ .add_supervised = .{ .id = 1, .owner = owner, .max_restarts = 1 } }, 1000)).status);
    try std.testing.expectEqual(.ok, (try S.call(n, pid, .{ .add = 2 }, 1000)).status);
    try std.testing.expectEqual(.duplicate, (try S.call(n, pid, .{ .add = 2 }, 1000)).status);
    try std.testing.expect(S.cast(n, pid, 5));
    const first = try S.call(n, pid, .{ .notify = 0 }, 1000);
    try std.testing.expectEqual(1, first.stats.restarts);
    try std.testing.expectEqual(2, first.stats.active);
    const last = try S.call(n, pid, .{ .notify = 0 }, 1000);
    try std.testing.expectEqual(1, last.stats.active);
    try std.testing.expectEqual(2, last.stats.failures);
    try std.testing.expectEqual(12, try NoticeSrv.call(n, owner, {}, 1000));
    const token = try otp.events.registerEvent(n, "numbers");
    try otp.events.monitorEvent(n, pid, .{ .node = n.id, .name = "numbers" });
    try otp.events.sendEvent(n, "numbers", token, @as(u32, 7));
    try std.testing.expectEqual(4, (try S.call(n, pid, .stats, 1000)).stats.events);
    try std.testing.expectEqual(12, EventTracker.total.load(.acquire));
    _ = try S.call(n, pid, .{ .add = 1 }, 1000);
    try std.testing.expectEqual(1, (try S.call(n, pid, .{ .notify = 99 }, 1000)).stats.active);
    try std.testing.expectEqual(.unknown, (try S.call(n, pid, .{ .delete = 1 }, 1000)).status);
    _ = try S.call(n, pid, .{ .delete = 2 }, 1000);
    try std.testing.expectEqual(1, EventTracker.stopped.load(.acquire));
    _ = try S.call(n, pid, .{ .add = 2 }, 1000);
    n.kill(pid);
    try std.testing.expect(runtime.waitDead(n, pid, 1000));
    try std.testing.expectEqual(2, EventTracker.stopped.load(.acquire));
}

test "gen_event: owner exit, init errors and failed reinitialization release state once" {
    const n = try makeTestNode(std.testing.allocator, "event-supervision");
    defer n.deinit();
    const F = struct {
        pub const State = []u8;
        var initialized = false;
        pub fn init(a: std.mem.Allocator) !State {
            if (initialized) return error.Unavailable;
            initialized = true;
            return a.alloc(u8, 64);
        }
        pub fn handle_event(_: *State, _: u32) !otp.gen_event.Action {
            return error.CallbackFailed;
        }
        pub fn deinit(s: *State, a: std.mem.Allocator) void {
            a.free(s.*);
        }
    };
    F.initialized = false;
    const S = TestEvents.Server;
    const catalog = [_]TestEvents.Handler{ TestEvents.handler(F, 1), TestEvents.handler(EventFailure, 2) };
    const pid = try S.start(n, &catalog, .{});
    const owner = try NoticeSrv.start(n, {}, .{});
    _ = try S.call(n, pid, .{ .add_supervised = .{ .id = 1, .owner = owner, .max_restarts = 3 } }, 1000);
    const report = try S.call(n, pid, .{ .notify = 1 }, 1000);
    try std.testing.expectEqual(0, report.stats.active);
    try std.testing.expectEqual(0, report.stats.restarts);
    try std.testing.expectEqual(.init_failed, (try S.call(n, pid, .{ .add = 1 }, 1000)).status);
    try std.testing.expectEqual(2, try NoticeSrv.call(n, owner, {}, 1000));
    _ = try S.call(n, pid, .{ .add_supervised = .{ .id = 2, .owner = owner, .max_restarts = 0 } }, 1000);
    n.kill(owner);
    try std.testing.expect(runtime.waitDead(n, owner, 1000));
    try std.testing.expectEqual(0, (try S.call(n, pid, .stats, 1000)).stats.active);
    try std.testing.expectEqual(.no_owner, (try S.call(n, pid, .{ .add_supervised = .{ .id = 2, .owner = owner, .max_restarts = 0 } }, 1000)).status);
}

test "gen_event: catalog validation, local-only changes, zero-size state and manager shutdown" {
    const Stateless = struct {
        pub const State = void;
        pub fn init(_: std.mem.Allocator) !void {}
        pub fn handle_event(_: *void, _: u32) !otp.gen_event.Action {
            return .keep;
        }
    };
    const a = std.testing.allocator;
    const io = std.testing.io;
    const catalog = [_]TestEvents.Handler{TestEvents.handler(Stateless, 1)};
    try std.testing.expectError(error.DuplicateHandler, TestEvents.init(a, &.{ catalog[0], catalog[0] }));
    const addr = "127.0.0.1:49695";
    const n = try Node.init(a, io, "handler-host", .{ .log_sink = .none, .cookie = "fixture", .listen = addr });
    defer n.deinit();
    const client = try Node.init(a, io, "handler-client", .{ .log_sink = .none, .cookie = "fixture" });
    defer client.deinit();
    const owner = try NoticeSrv.start(n, {}, .{});
    const pid = try TestEvents.Server.start(n, &catalog, .{ .name = "events" });
    _ = try client.dist.connect(addr);
    const add: TestEvents.Request = .{ .add = 1 };
    const rejected = try client.dist.callByName(n.id, "events", add, TestEvents.Reply, 1000, a);
    try std.testing.expectEqual(.denied, rejected.status);
    const added = try TestEvents.Server.call(n, pid, .{ .add_supervised = .{ .id = 1, .owner = owner, .max_restarts = 0 } }, 1000);
    try std.testing.expectEqual(.ok, added.status);
    try std.testing.expectEqual(1, (try TestEvents.Server.call(n, pid, .{ .notify = 7 }, 1000)).stats.events);
    n.stop(pid, .shutdown);
    try std.testing.expect(runtime.waitDead(n, pid, 1000));
    try std.testing.expectEqual(2, try NoticeSrv.call(n, owner, {}, 1000));
}

const PoolFixture = struct {
    pub const Task = union(enum) { add: u32, fail, block: *Gate, block_fail: *Gate };
    pub const State = u32;
    pub const Result = u32;
    const Gate = struct {
        started: std.Io.Event = .unset,
        go: std.Io.Event = .unset,
        fn wait(g: *Gate) !void {
            try g.started.waitTimeout(std.testing.io, .{ .duration = .{ .clock = .awake, .raw = .fromMilliseconds(2000) } });
        }
        fn open(g: *Gate) void {
            g.go.set(std.testing.io);
        }
    };
    pub fn init(_: std.mem.Allocator) !State {
        return 0;
    }
    pub fn run(s: *State, task: Task) !Result {
        switch (task) {
            .add => |value| s.* += value,
            .fail => return error.WorkerFailed,
            .block, .block_fail => |gate| {
                gate.started.set(std.testing.io);
                gate.go.waitUncancelable(std.testing.io);
                if (task == .block_fail) return error.WorkerFailed;
            },
        }
        return s.*;
    }
};
const TestWorkers = otp.worker_pool.Pool(PoolFixture);

test "worker_pool: bounded FIFO, overload and zero capacity" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    try std.testing.expectError(error.InvalidOptions, TestWorkers.init(a, io, .{ .workers = 0, .queue_capacity = 1 }));
    try std.testing.expectError(error.InvalidOptions, TestWorkers.init(a, io, .{ .workers = 1, .queue_capacity = std.math.maxInt(usize) }));
    for ([_]usize{ 0, 2 }) |capacity| {
        var gate = PoolFixture.Gate{};
        const p = try TestWorkers.init(a, io, .{ .workers = 1, .queue_capacity = capacity });
        defer p.deinit();
        defer gate.open();
        var running = try p.submit(.{ .block = &gate }, 0);
        defer running.deinit();
        try gate.wait();
        try std.testing.expect(!running.ready());
        var jobs: [2]TestWorkers.Ticket = undefined;
        var submitted: usize = 0;
        defer for (jobs[0..submitted]) |*job| job.deinit();
        for (0..capacity) |i| {
            jobs[i] = try p.submit(.{ .add = @intCast(i + 1) }, 0);
            submitted += 1;
        }
        try std.testing.expectError(error.Overloaded, p.submit(.fail, 0));
        try std.testing.expectEqual(capacity, p.stats().queued);
        try std.testing.expectEqual(1, p.stats().rejected);
        gate.open();
        try std.testing.expectEqual(0, try running.collect());
        try std.testing.expectError(error.AlreadyCollected, running.collect());
        if (capacity == 2) {
            try std.testing.expectEqual(3, try jobs[1].collect());
            try std.testing.expectEqual(1, try jobs[0].collect());
        }
    }
}

test "worker_pool: expired jobs do not run, running timeout keeps capacity until return" {
    var gate = PoolFixture.Gate{};
    const p = try TestWorkers.init(std.testing.allocator, std.testing.io, .{ .workers = 1, .queue_capacity = 1 });
    defer p.deinit();
    defer gate.open();
    var running = try p.submit(.{ .block = &gate }, 100);
    defer running.deinit();
    try gate.wait();
    var expired = try p.submit(.{ .add = 100 }, 15);
    defer expired.deinit();
    try std.testing.expectError(error.Timeout, expired.collect());
    var next = try p.submit(.{ .add = 1 }, 0);
    defer next.deinit();
    try std.testing.expectError(error.Timeout, running.collect());
    try std.testing.expectEqual(1, p.stats().running);
    try std.testing.expectError(error.Overloaded, p.submit(.fail, 0));
    gate.open();
    try std.testing.expectEqual(1, try next.collect());
    try std.testing.expectEqual(2, p.stats().expired);
}

test "worker_pool: error resets state, budget exhaustion cancels backlog without replay" {
    var gate = PoolFixture.Gate{};
    const p = try TestWorkers.init(std.testing.allocator, std.testing.io, .{ .workers = 1, .queue_capacity = 1, .max_restarts = 1 });
    defer p.deinit();
    defer gate.open();
    var initial = try p.submit(.{ .add = 8 }, 0);
    try std.testing.expectEqual(8, try initial.collect());
    var failed = try p.submit(.fail, 0);
    try std.testing.expectError(error.WorkerFailed, failed.collect());
    var fresh = try p.submit(.{ .add = 1 }, 0);
    try std.testing.expectEqual(1, try fresh.collect());
    var fatal = try p.submit(.{ .block_fail = &gate }, 0);
    defer fatal.deinit();
    try gate.wait();
    var pending = try p.submit(.{ .add = 10 }, 0);
    defer pending.deinit();
    gate.open();
    try std.testing.expectError(error.WorkerFailed, fatal.collect());
    try std.testing.expectError(error.NoWorkers, pending.collect());
    try std.testing.expectError(error.NoWorkers, p.submit(.fail, 0));
    try std.testing.expectEqual(1, p.stats().restarts);
    try std.testing.expectEqual(2, p.stats().failed);
    try std.testing.expectEqual(1, p.stats().cancelled);
}

test "worker_pool: two blocked workers, abandoned tickets and concurrent close" {
    var left = PoolFixture.Gate{};
    var right = PoolFixture.Gate{};
    const p = try TestWorkers.init(std.testing.allocator, std.testing.io, .{ .workers = 2, .queue_capacity = 2 });
    defer p.deinit();
    defer left.open();
    defer right.open();
    var one = try p.submit(.{ .block = &left }, 0);
    defer one.deinit();
    var two = try p.submit(.{ .block = &right }, 0);
    defer two.deinit();
    try left.wait();
    try right.wait();
    try std.testing.expectEqual(2, p.stats().running);
    var discard = try p.submit(.fail, 0);
    discard.deinit();
    discard.deinit();
    var pending = try p.submit(.fail, 0);
    defer pending.deinit();
    p.close();
    p.close();
    try std.testing.expectError(error.Closed, pending.collect());
    try std.testing.expectError(error.Closed, p.submit(.fail, 0));
    try std.testing.expectEqual(2, p.stats().cancelled);
    left.open();
    right.open();
    try std.testing.expectEqual(0, try one.collect());
    try std.testing.expectEqual(0, try two.collect());
}

test "worker_pool: admission reclaims expired backlog without collection" {
    var gate = PoolFixture.Gate{};
    const p = try TestWorkers.init(std.testing.allocator, std.testing.io, .{ .workers = 1, .queue_capacity = 2 });
    defer p.deinit();
    defer gate.open();
    var blocked = try p.submit(.{ .block = &gate }, 0);
    defer blocked.deinit();
    try gate.wait();
    var first = try p.submit(.{ .add = 1 }, 0);
    defer first.deinit();
    var stale = try p.submit(.{ .add = 100 }, 10);
    defer stale.deinit();
    sleepMs(30);
    var last = try p.submit(.{ .add = 2 }, 0);
    defer last.deinit();
    try std.testing.expectError(error.Timeout, stale.collect());
    gate.open();
    try std.testing.expectEqual(3, try last.collect());
    try std.testing.expectEqual(1, try first.collect());
}

test "worker_pool: partial initialization and failed restart release state" {
    const F = struct {
        pub const State = []u8;
        pub const Task = void;
        pub const Result = u32;
        var attempts = std.atomic.Value(u32).init(0);
        pub fn init(a: std.mem.Allocator) !State {
            if (attempts.fetchAdd(1, .monotonic) > 0) return error.InitFailed;
            return a.alloc(u8, 8);
        }
        pub fn deinit(s: *State, a: std.mem.Allocator) void {
            a.free(s.*);
        }
        pub fn run(_: *State, _: void) !Result {
            return error.Failed;
        }
    };
    const P = otp.worker_pool.Pool(F);
    const a = std.testing.allocator;
    const io = std.testing.io;
    F.attempts.store(0, .release);
    try std.testing.expectError(error.InitFailed, P.init(a, io, .{ .workers = 2, .queue_capacity = 1 }));
    F.attempts.store(0, .release);
    const p = try P.init(a, io, .{ .workers = 1, .queue_capacity = 1 });
    defer p.deinit();
    var job = try p.submit({}, 0);
    try std.testing.expectError(error.Failed, job.collect());
    for (0..500) |_| {
        if (p.stats().live == 0) break;
        sleepMs(1);
    }
    try std.testing.expectEqual(0, p.stats().live);
    try std.testing.expectError(error.NoWorkers, p.submit({}, 0));
}

test "worker_pool: process fibers never block on pending tickets" {
    const Probe = struct {
        pub const Args = *TestWorkers.Ticket;
        pub const State = Args;
        pub const Reply = bool;
        pub fn init(_: std.mem.Allocator, args: Args) !State {
            return args;
        }
        pub fn handle_call(state: *State, _: *gen_server.Context, _: Pid, _: otp.Ref, _: void) !gen_server.CallAction(bool) {
            if (state.*.collect()) |_| return error.UnexpectedCompletion else |err| return .{ .reply = err == error.WouldBlock };
        }
    };
    const a = std.testing.allocator;
    var gate = PoolFixture.Gate{};
    const p = try TestWorkers.init(a, std.testing.io, .{ .workers = 1, .queue_capacity = 0 });
    defer p.deinit();
    var t = try p.submit(.{ .block = &gate }, 0);
    defer t.deinit();
    defer gate.open();
    try gate.wait();
    const n = try makeTestNode(a, "pool-fiber");
    defer n.deinit();
    const S = gen_server.Server(Probe);
    const pid = try S.start(n, &t, .{});
    try std.testing.expect(try S.call(n, pid, {}, 1000));
    gate.open();
    try std.testing.expectEqual(0, try t.collect());
}

const LogProbe = struct {
    calls: usize = 0,
    fn fail(_: *anyopaque, _: std.Io, _: []const u8) !void {
        return error.Unavailable;
    }
    fn accept(raw: *anyopaque, _: std.Io, line: []const u8) !void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (std.mem.indexOf(u8, line, "[REDACTED]") == null or std.mem.indexOf(u8, line, "sentinel") != null) return error.BadRedaction;
        self.calls += 1;
    }
};
test "log: JSON escaping, redaction, handler isolation and module thresholds" {
    const a = std.testing.allocator;
    var probe = LogProbe{};
    const handlers = [_]otp.log.Handler{ .{ .context = &probe, .write = LogProbe.fail }, .{ .context = &probe, .write = LogProbe.accept, .format = .text, .module = "app", .min_level = .warn } };
    var l = otp.log.Logger.initOptions(a, std.testing.io, .info, .capture, .{ .format = .json, .handlers = &handlers });
    defer l.deinit();
    l.enableRing(1);
    l.debug("hidden", .{});
    l.scoped("app", .info, &.{}, "low", .{});
    l.scoped("other", .warn, &.{}, "different", .{});
    l.scoped("app", .err, &.{ .{ .key = "Access_Token", .value = "sentinel" }, .{ .key = "custom", .value = "sentinel", .sensitive = true }, .{ .key = "note", .value = "a\nb" } }, "quoted \"x\"\n", .{});
    try std.testing.expectEqual(1, probe.calls);
    try std.testing.expectEqual(3, l.stats().handler_errors);
    try std.testing.expectEqual(3, std.mem.countScalar(u8, l.capture.items, '\n'));
    try std.testing.expect(std.mem.indexOf(u8, l.capture.items, "sentinel") == null);
    const line = l.ring.items[0].line;
    const parsed = try std.json.parseFromSlice(std.json.Value, a, line, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings("quoted \"x\"\n", parsed.value.object.get("message").?.string);
    try std.testing.expectEqualStrings("[REDACTED]", parsed.value.object.get("fields").?.array.items[0].object.get("value").?.string);
}
test "log: bounded records, ring growth after wrap and limited snapshot cleanup" {
    const a = std.testing.allocator;
    var l = otp.log.Logger.initOptions(a, std.testing.io, .debug, .capture, .{ .capture_limit = 9 });
    defer l.deinit();
    l.enableRing(2);
    l.info("1", .{});
    l.info("2", .{});
    l.info("3", .{});
    l.enableRing(4);
    l.warn("4", .{});
    l.err("{s}", .{&@as([2049]u8, @splat('x'))});
    l.err("{s}", .{&[_]u8{255}});
    try std.testing.expectEqual(5, l.stats().dropped);
    try std.testing.expectEqualStrings("[info] 1\n", l.capture.items);
    const entries = try l.snapshot(a, .debug, 2);
    defer a.free(entries);
    defer for (entries) |e| a.free(e.line);
    try std.testing.expectEqualStrings("[info] 3", entries[0].line);
    try std.testing.expectEqualStrings("[warn] 4", entries[1].line);
}
test "log: rotation at exact capacity, oversized record and existing path refusal" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = std.testing.io;
    const a = std.testing.allocator;
    var file = otp.log.RotatingFile{ .dir = tmp.dir, .name = "active", .backup = "old", .max_bytes = 18 };
    defer file.close(io);
    var h = file.handler();
    h.format = .text;
    var l = otp.log.Logger.initOptions(a, io, .info, .none, .{ .handlers = &.{h} });
    defer l.deinit();
    for (1..6) |i| l.info("{d}", .{i});
    l.info("too long to fit", .{});
    file.close(io);
    l.info("6", .{});
    try std.testing.expectEqual(2, l.stats().handler_errors);
    const active = try tmp.dir.readFileAlloc(io, "active", a, .limited(18));
    defer a.free(active);
    const old = try tmp.dir.readFileAlloc(io, "old", a, .limited(19));
    defer a.free(old);
    try std.testing.expectEqualStrings("[info] 5\n", active);
    try std.testing.expectEqualStrings("[info] 3\n[info] 4\n", old);
}
test "log: supervisor and application crash reports omit exit details" {
    const a = std.testing.allocator;
    const n = try Node.init(a, std.testing.io, "reports", .{ .log_sink = .capture, .logging = .{ .format = .json }, .log_level = .err });
    defer n.deinit();
    n.log.enableRing(16);
    const args = Counter.Args{};
    var child = supervisor.ChildSpec.worker(Counter, &args);
    child.id = "report-worker";
    const def = application.App{ .name = "reports", .spec = .{ .children = &.{child} } };
    try application.start(n, def);
    const top = application.info(n, def.name).?.top.?;
    const pid = childPidNow(top, child.id) orelse return error.MissingWorker;
    n.stop(pid, ExitReason.crash("sentinel"));
    for (0..500) |_| {
        if (n.snapshot().restarts > 0) break;
        sleepMs(2);
    }
    n.kill(top);
    for (0..500) |_| {
        const lines = try n.log.snapshot(a, .err, 16);
        defer a.free(lines);
        defer for (lines) |line| a.free(line.line);
        var sup = false;
        var app = false;
        for (lines) |line| {
            try std.testing.expect(std.mem.indexOf(u8, line.line, "sentinel") == null);
            if (std.mem.indexOf(u8, line.line, "\"module\":\"supervisor\"") != null) sup = true;
            if (std.mem.indexOf(u8, line.line, "\"module\":\"application\"") != null) app = true;
        }
        if (sup and app) return;
        sleepMs(2);
    }
    return error.MissingReport;
}

test "metrics: inclusive latency bucket edges, overflow and concurrent writers" {
    var h = otp.metrics.Histogram{};
    try std.testing.expectEqual(0, h.snapshot().count);
    for (otp.metrics.bounds_us) |bound| {
        h.observe(bound * 1000);
        h.observe(bound * 1000 + 1);
    }
    const snapshot = h.snapshot();
    for (snapshot.cumulative, 0..) |count, i| try std.testing.expectEqual(i * 2 + 1, count);
    try std.testing.expectEqual(2 * otp.metrics.bounds_us.len, snapshot.count);
    h.observe(std.math.maxInt(u64));
    try std.testing.expectEqual(std.math.maxInt(u64), h.snapshot().sum_ns);
    const Writer = struct {
        fn run(hist: *otp.metrics.Histogram) void {
            for (0..1000) |_| hist.observe(1);
        }
    };
    var concurrent = otp.metrics.Histogram{};
    var threads: [4]std.Thread = undefined;
    var started: usize = 0;
    {
        defer for (threads[0..started]) |t| t.join();
        for (&threads) |*t| {
            t.* = try std.Thread.spawn(.{}, Writer.run, .{&concurrent});
            started += 1;
        }
    }
    const final = concurrent.snapshot();
    try std.testing.expectEqual(4000, final.count);
    try std.testing.expectEqual(4000, final.sum_ns);
    try std.testing.expectEqual(4000, final.cumulative[0]);
}

test "metrics: stable series, mailbox pressure and idle accounting" {
    const a = std.testing.allocator;
    const n = try makeTestNode(a, "private-name");
    defer n.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    n.metrics.incr("never_export_this_label", 1);
    var w = std.Io.Writer.Allocating.init(a);
    defer w.deinit();
    try otp.inspect.prometheus(n, a, &w.writer);
    const text = w.written();
    try std.testing.expect(std.mem.find(u8, text, "never_export_this_label") == null);
    try std.testing.expect(std.mem.find(u8, text, "private-name") == null);
    try std.testing.expect(std.mem.find(u8, text, "otpz_sync_call_duration_seconds_count 0\n") != null);
    try std.testing.expectEqual(otp.metrics.bounds_us.len + 1, std.mem.count(u8, text, "_bucket{"));
    const pid = try CounterSrv.start(n, .{}, .{ .mailbox_max = 2 });
    try otp.sys.@"suspend"(n, pid, 1000);
    try std.testing.expect(CounterSrv.cast(n, pid, .reset));
    try std.testing.expect(CounterSrv.cast(n, pid, .reset));
    sleepMs(10);
    const full = try otp.inspect.nodeInfo(n, arena.allocator());
    try std.testing.expectEqual(1, full.pressure.mailbox_full);
    try std.testing.expectEqual(2, full.pressure.mailbox_peak_depth);
    try std.testing.expect(full.pressure.scheduler_idle_ns > 0);
    n.kill(pid);
    try std.testing.expect(runtime.waitDead(n, pid, 1000));
    const after = try otp.inspect.metricsInfo(n, arena.allocator());
    try std.testing.expectEqual(0, after.pressure.mailbox_full);
    try std.testing.expect(after.pressure.scheduler_busy_ns >= full.pressure.scheduler_busy_ns);
    try std.testing.expect(after.sync_call_latency.count >= 1);
}

test "trace: filtered capture wraps, snapshots do not trace themselves, reset and disable" {
    const a = std.testing.allocator;
    const node = try makeTestNode(a, "trace-filter");
    defer node.deinit();
    const pid = try CounterSrv.start(node, .{}, .{});
    const api = otp.sys;
    try std.testing.expectError(error.InvalidLimit, api.configureTrace(node, pid, .{ .limit = 0 }));
    try std.testing.expectError(error.InvalidLimit, api.configureTrace(node, pid, .{ .limit = 257 }));
    try std.testing.expectError(error.NoProcess, api.configureTrace(node, Pid.zero, .{}));
    try api.configureTrace(node, pid, .{ .kind = .call, .limit = 3, .from = runtime.currentPid(node) });
    for (0..7) |_| {
        try std.testing.expect(CounterSrv.cast(node, pid, .reset));
        _ = try CounterSrv.call(node, pid, .get, 1000);
    }
    const view = try api.traceSnapshot(node, pid, 2, a);
    defer a.free(view.events);
    try std.testing.expectEqual(2, view.events.len);
    try std.testing.expectEqual(6, view.events[0].seq);
    try std.testing.expectEqual(7, view.events[1].seq);
    try std.testing.expectEqual(.call, view.events[1].kind);
    const all = try api.traceSnapshot(node, pid, 256, a);
    defer a.free(all.events);
    try std.testing.expectEqual(3, all.events.len);
    try std.testing.expectEqual(5, all.events[0].seq);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const log = try api.getLog(node, pid, 1000, arena.allocator());
    try std.testing.expectEqual(5, log[0].seq);
    try api.configureTrace(node, pid, .{ .from = pid, .limit = 1 });
    _ = try CounterSrv.call(node, pid, .get, 1000);
    const none = try api.traceSnapshot(node, pid, 1, a);
    defer a.free(none.events);
    try std.testing.expectEqual(0, none.events.len);
    try api.configureTrace(node, pid, null);
    try std.testing.expect(!(try api.traceSnapshot(node, pid, 0, a)).enabled);
    try std.testing.expectEqual(7, view.events[1].seq);
    node.kill(pid);
    try std.testing.expect(runtime.waitDead(node, pid, 1000));
    try std.testing.expectError(error.NoProcess, api.traceSnapshot(node, pid, 1, a));
}

test "diagnostics: fixed routes, invalid limits and path injection" {
    const diag = @import("diag.zig");
    var buf: [128]u8 = undefined;
    try std.testing.expectEqualStrings("/api/trace?pid=42&limit=64", try diag.path(&buf, &.{ "trace", "42" }));
    try std.testing.expectError(error.InvalidLimit, diag.path(&buf, &.{ "trace", "42", "257" }));
    try std.testing.expectError(error.InvalidArguments, diag.path(&buf, &.{ "kill", "42" }));
    try std.testing.expectError(error.InvalidCharacter, diag.path(&buf, &.{ "process", "42&x" }));
}

test "crash dumps: disabled, bounded history, trace teardown and exclusive redacted files" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const dumps = otp.crash_dump;
    try std.testing.expectError(error.InvalidCrashCapacity, Node.init(a, io, "invalid", .{ .crash_capacity = 65 }));
    const disabled = try makeTestNode(a, "disabled");
    defer disabled.deinit();
    const p = try CounterSrv.start(disabled, .{}, .{});
    disabled.kill(p);
    try std.testing.expect(runtime.waitDead(disabled, p, 1000));
    const empty = try dumps.snapshot(disabled, 64, a);
    defer a.free(empty.records);
    try std.testing.expectEqual(0, empty.total);
    const n = try Node.init(a, io, "sentinel-node", .{ .log_sink = .none, .crash_capacity = 2 });
    defer n.deinit();
    try std.testing.expectError(error.InvalidLimit, dumps.snapshot(n, 65, a));
    for (0..4) |i| {
        const pid = try CounterSrv.start(n, .{}, .{ .name = "sentinel-worker" });
        try otp.sys.configureTrace(n, pid, .{});
        if (i == 0) n.stop(pid, .shutdown) else if (i == 2) n.kill(pid) else n.stop(pid, ExitReason.crash("sentinel-reason"));
        try std.testing.expect(runtime.waitDead(n, pid, 1000));
    }
    const view = try dumps.snapshot(n, 64, a);
    defer a.free(view.records);
    try std.testing.expectEqual(3, view.total);
    try std.testing.expectEqual(2, view.records.len);
    try std.testing.expectEqual(2, view.records[0].sequence);
    try std.testing.expectEqual(.killed, view.records[0].reason);
    try std.testing.expectEqual(.crash, view.records[1].reason);
    try std.testing.expectEqual(.exit, view.records[1].last_kind.?);
    const zero = try dumps.snapshot(n, 0, a);
    defer a.free(zero.records);
    try std.testing.expectEqual(0, zero.records.len);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try std.testing.expectError(error.InvalidPath, dumps.writeFile(n, tmp.dir, "../bad", 1));
    try dumps.writeFile(n, tmp.dir, "dump.json", 1);
    try std.testing.expectError(error.PathAlreadyExists, dumps.writeFile(n, tmp.dir, "dump.json", 2));
    const text = try tmp.dir.readFileAlloc(io, "dump.json", a, .limited(dumps.max_bytes + 1));
    defer a.free(text);
    try std.testing.expect(std.mem.find(u8, text, "sentinel") == null);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, text, .{});
    defer parsed.deinit();
    const items = parsed.value.object.get("records").?.array.items;
    try std.testing.expectEqual(1, items.len);
    try std.testing.expectEqual(3, items[0].object.get("sequence").?.integer);
}

test "crash dumps: read-only observer bounds and CLI route" {
    const a = std.testing.allocator;
    const n = try Node.init(a, std.testing.io, "sentinel", .{ .log_sink = .none, .crash_capacity = 1 });
    defer n.deinit();
    const addr = "127.0.0.1:49697";
    const srv = try otp.observer.Server.start(n, .{ .listen = addr, .read_only = true });
    defer srv.deinit();
    const pid = try CounterSrv.start(n, .{}, .{});
    n.stop(pid, ExitReason.crash("sentinel-detail"));
    try std.testing.expect(runtime.waitDead(n, pid, 1000));
    const response = try httpRequest(a, addr, "GET /api/crashes HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer a.free(response);
    try std.testing.expect(std.mem.startsWith(u8, response, "HTTP/1.1 200"));
    try std.testing.expect(std.mem.find(u8, response, "\"reason\":\"crash\"") != null);
    try std.testing.expect(std.mem.find(u8, response, "sentinel") == null);
    const bad = try httpRequest(a, addr, "GET /api/crashes?limit=65 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer a.free(bad);
    try std.testing.expect(std.mem.startsWith(u8, bad, "HTTP/1.1 400"));
    var buf: [128]u8 = undefined;
    try std.testing.expectEqualStrings("/api/crashes", try @import("diag.zig").path(&buf, &.{"crashes"}));
}

const OwnedMigration = struct {
    pub const State = []u8;
    pub const Args = u8;
    pub const Request = enum { read, nested };
    pub const Reply = u8;
    pub const Msg = u8;
    pub fn init(a: std.mem.Allocator, value: Args) !State {
        return a.dupe(u8, &.{value});
    }
    pub fn deinit(s: *State, a: std.mem.Allocator) void {
        a.free(s.*);
    }
    pub fn handle_call(s: *State, ctx: *gen_server.Context, _: Pid, _: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        if (req == .nested) try std.testing.expectError(error.WouldBlock, hotload.changeCode(ctx.node, &.{}, migration_up));
        return .{ .reply = s.*[0] };
    }
    pub fn handle_cast(s: *State, _: *gen_server.Context, n: Msg) !gen_server.CastAction {
        s.*[0] += n;
        return .ok;
    }
    pub fn code_change(a: std.mem.Allocator, m: runtime.Migration, old: *const State) !State {
        if (old.*[0] == 99) return error.Refused;
        if (m.to == 2 and !std.mem.eql(u8, m.extra, "double")) return error.BadExtra;
        return init(a, if (m.to == 2) old.*[0] * 2 else old.*[0] / 2);
    }
};
const OwnedSrv = gen_server.Server(OwnedMigration);
const migration_up = runtime.Migration{ .from = 1, .to = 2, .extra = "double" };
const migration_down = runtime.Migration{ .from = 2, .to = 1 };

fn checkMigrationStatus(n: *Node, p: Pid, version: u64, suspended: bool) !void {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const status = try sys.getStatus(n, p, 1000, arena.allocator());
    try std.testing.expectEqual(version, status.behavior_version);
    try std.testing.expectEqual(suspended, status.suspended);
}

test "hotload: owned rollback, preserved suspension and queued caller across commit" {
    const n = try makeTestNode(std.testing.allocator, "owned-change");
    defer n.deinit();
    const p = try OwnedSrv.start(n, 7, .{ .name = "owned" });
    const bad = try OwnedSrv.start(n, 99, .{});
    try std.testing.expectEqual(7, try OwnedSrv.call(n, p, .nested, 1000));
    try std.testing.expectEqual(99, try OwnedSrv.call(n, bad, .read, 1000));
    try sys.@"suspend"(n, p, 1000);
    try std.testing.expectError(error.Refused, hotload.changeCode(n, &.{ p, bad }, migration_up));
    try checkMigrationStatus(n, p, 1, true);
    try checkMigrationStatus(n, bad, 1, false);
    try sys.@"resume"(n, p, 1000);
    try std.testing.expectEqual(7, try OwnedSrv.call(n, p, .read, 1000));
    try sys.@"suspend"(n, p, 1000);
    try std.testing.expect(OwnedSrv.cast(n, p, 4));
    var pending = try otp.rpc.request(n, n.id, "owned", OwnedMigration.Request.read, u8, 3000);
    defer pending.deinit();
    try hotload.changeCode(n, &.{p}, migration_up);
    try checkMigrationStatus(n, p, 2, true);
    try std.testing.expect(!pending.ready());
    try sys.@"resume"(n, p, 1000);
    try std.testing.expectEqual(18, try pending.collect(std.testing.allocator));
    try hotload.changeCode(n, &.{p}, migration_down);
    try std.testing.expectEqual(9, try OwnedSrv.call(n, p, .read, 1000));
}

test "hotload: invalid batches and preflight errors leave state untouched" {
    const n = try makeTestNode(std.testing.allocator, "change-errors");
    defer n.deinit();
    const p = try OwnedSrv.start(n, 3, .{});
    const other = try CounterSrv.start(n, .{}, .{});
    try checkMigrationStatus(n, p, 1, false);
    const change = hotload.changeCode;
    const fails = std.testing.expectError;
    const large: [hotload.max_change_targets + 1]Pid = @splat(p);
    try fails(error.InvalidBatch, change(n, &.{}, migration_up));
    try fails(error.InvalidBatch, change(n, &large, migration_up));
    try fails(error.DuplicateTarget, change(n, large[1..], migration_up));
    try fails(error.InvalidVersion, change(n, &.{p}, .{ .from = 0, .to = 1 }));
    try fails(error.InvalidVersion, change(n, &.{p}, .{ .from = 1, .to = 0 }));
    try fails(error.InvalidVersion, change(n, &.{p}, .{ .from = 1, .to = 1 }));
    try fails(error.VersionMismatch, change(n, &.{p}, migration_down));
    try fails(error.Unsupported, change(n, &.{ p, other }, migration_up));
    var remote_pid = p;
    remote_pid.node ^= 1;
    try fails(error.NoProcess, change(n, &.{remote_pid}, migration_up));
    n.stop(other, ExitReason.shutdown);
    waitDead(n, other);
    try fails(error.NoProcess, change(n, &.{ p, other }, migration_up));
    try std.testing.expectEqual(3, try OwnedSrv.call(n, p, .read, 1000));
    try checkMigrationStatus(n, p, 1, false);
}

fn stageOwned(a: std.mem.Allocator) !void {
    var live = try OwnedMigration.init(a, 5);
    defer OwnedMigration.deinit(&live, a);
    errdefer std.debug.assert(live[0] == 5);
    const candidate = try OwnedMigration.code_change(a, migration_up, &live);
    const prepared = try runtime.stageState(OwnedMigration, a, &live, candidate);
    prepared.finish(prepared.data, true);
    try std.testing.expectEqual(10, live[0]);
}
test "hotload: owned candidate cleanup at every allocation failure" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, stageOwned, .{});
}

const TimedMigration = struct {
    pub const StateName = enum { idle, armed };
    pub const initial_state: StateName = .idle;
    pub const State = u32;
    pub const Request = enum { arm, read };
    pub const Reply = u32;
    pub fn init(_: std.mem.Allocator, _: void) !State {
        return 0;
    }
    pub fn handle_event(name: StateName, s: *State, _: *gen_statem.Context, e: gen_statem.Event(@This())) !gen_statem.Action(StateName, Reply) {
        switch (e) {
            .call => |c| switch (c.request) {
                .arm => return .{ .state = .armed, .state_timeout_ms = 100, .reply = 0 },
                .read => return .{ .reply = if (name == .armed) s.* else 0 },
            },
            .state_timeout => s.* += 1,
            else => {},
        }
        return .{};
    }
    pub fn code_change(_: std.mem.Allocator, _: runtime.Migration, name: StateName, old: *const State) !State {
        if (name != .armed or old.* != 0) return error.NotArmed;
        return 10;
    }
};
test "hotload: mixed batch preserves active state and pending state timeout" {
    const n = try makeTestNode(std.testing.allocator, "change-timer");
    defer n.deinit();
    const M = gen_statem.Machine(TimedMigration);
    const p = try OwnedSrv.start(n, 4, .{});
    const m = try M.start(n, {}, .{});
    try checkMigrationStatus(n, p, 1, false);
    _ = try M.call(n, m, .arm, 1000);
    try sys.@"suspend"(n, m, 1000);
    try hotload.changeCode(n, &.{ p, m }, migration_up);
    try checkMigrationStatus(n, m, 2, true);
    try checkMigrationStatus(n, p, 2, false);
    try std.testing.expectEqual(8, try OwnedSrv.call(n, p, .read, 1000));
    try sys.@"resume"(n, m, 1000);
    for (0..1000) |_| {
        const value = try M.call(n, m, .read, 1000);
        if (value == 11) return;
        try std.testing.expectEqual(10, value);
        sleepMs(1);
    }
    return error.Timeout;
}

test "hotload: yielded actor and scheduler reentry cannot migrate" {
    const Busy = struct {
        pub const State = SlowWorker.State;
        pub const Args = SlowWorker.Args;
        pub const Request = SlowWorker.Request;
        pub const Reply = SlowWorker.Reply;
        pub const Msg = SlowWorker.Msg;
        pub const init = SlowWorker.init;
        pub const handle_call = SlowWorker.handle_call;
        pub fn handle_cast(s: *State, ctx: *gen_server.Context, _: Msg) !gen_server.CastAction {
            s.shared.started.store(true, .release);
            while (s.shared.started.load(.acquire)) runtime.yield(ctx.node);
            return .ok;
        }
        pub fn code_change(_: std.mem.Allocator, _: runtime.Migration, _: *const State) !State {
            return error.Unsafe;
        }
        fn reenter(n: *Node, _: *anyopaque) void {
            std.testing.expectError(error.WouldBlock, hotload.changeCode(n, &.{}, migration_up)) catch unreachable;
        }
    };
    const n = try makeTestNode(std.testing.allocator, "change-busy");
    defer n.deinit();
    var shared = SlowWorker.Shared{};
    n.runOnScheduler(Busy.reenter, &shared);
    const B = gen_server.Server(Busy);
    const p = try B.start(n, .{ .shared = &shared }, .{});
    try std.testing.expect(B.cast(n, p, .{ .work_ms = 0 }));
    defer shared.started.store(false, .release);
    for (0..1000) |_| {
        if (shared.started.load(.acquire)) break;
        sleepMs(1);
    } else return error.Timeout;
    try std.testing.expectError(error.ProcessBusy, hotload.changeCode(n, &.{p}, migration_up));
}

test "hotload: owned names, immutable version identity and explicit retirement" {
    const n = try makeTestNode(std.testing.allocator, "registry-limits");
    defer n.deinit();
    const fails = std.testing.expectError;
    var name = "live".*;
    try fails(error.ModuleNotLoaded, hotload.softPurge(n, "live"));
    try fails(error.InvalidName, hotload.load(n, "", 1, &hot_v1.vtable));
    try fails(error.InvalidVersion, hotload.load(n, "live", 0, &hot_v1.vtable));
    try hotload.load(n, &name, 1, &hot_v1.vtable);
    const args = HotV1.Args{ .start = 42 };
    const pid = try hotload.start(n, &name, args, .{ .name = "actor" });
    name[0] = 'x';
    try fails(error.NameTaken, hotload.start(n, "live", args, .{ .name = "actor" }));
    try hotload.load(n, "live", 1, &hot_v1.vtable);
    try fails(error.VersionConflict, hotload.load(n, "live", 1, &hot_v2.vtable));
    try std.testing.expect(!try hotload.softPurge(n, "live"));
    try hotload.load(n, "live", 2, &hot_v2.vtable);
    try fails(error.VersionConflict, hotload.load(n, "live", 1, &hot_v1.vtable));
    try fails(error.PurgeRequired, hotload.load(n, "live", 3, &hot_v1.vtable));
    try fails(error.ModuleBusy, hotload.softPurge(n, "live"));
    try std.testing.expectEqual(0, hotload.purge(n, "live"));
    try std.testing.expectEqual(42, try hotload.call(n, pid, @as(HotV1.Request, .get), i64, 1000, n.alloc));
    n.stop(pid, ExitReason.shutdown);
    waitDead(n, pid);
    try fails(error.PurgeRequired, hotload.load(n, "live", 3, &hot_v1.vtable));
    try std.testing.expect(try hotload.softPurge(n, "live"));
    try std.testing.expect(!try hotload.softPurge(n, "live"));
    try hotload.load(n, "live", 1, &hot_v1.vtable);
    try std.testing.expectEqual(0, try hotload.upgrade(n, "live"));
}

test "hotload: refused migration keeps old actor callable and pinned until retry" {
    const Retry = struct {
        var reject = std.atomic.Value(bool).init(true);
        fn migrate(a: std.mem.Allocator, v: u64, bytes: []const u8) ![]u8 {
            if (reject.load(.acquire)) return error.Refused;
            return hot_v2.vtable.code_change.?(a, v, bytes);
        }
    };
    var vt = hot_v2.vtable;
    vt.code_change = Retry.migrate;
    const n = try makeTestNode(std.testing.allocator, "retry-change");
    defer n.deinit();
    const name = "retry";
    try hotload.load(n, name, 1, &hot_v1.vtable);
    const pid = try hotload.start(n, name, HotV1.Args{ .start = 3 }, .{});
    try hotload.load(n, name, 2, &vt);
    try std.testing.expectError(error.Timeout, hotload.upgradeTimeout(n, name, 0));
    try std.testing.expectError(error.Refused, hotload.upgrade(n, name));
    try std.testing.expectError(error.ModuleBusy, hotload.softPurge(n, name));
    try std.testing.expectEqual(3, try hotload.call(n, pid, @as(HotV1.Request, .get), i64, 1000, n.alloc));
    Retry.reject.store(false, .release);
    try std.testing.expectEqual(1, try hotload.upgrade(n, name));
    try std.testing.expectEqual(103, try hotload.call(n, pid, @as(HotV1.Request, .get), i64, 1000, n.alloc));
    try std.testing.expect(try hotload.softPurge(n, name));
    try hotload.load(n, name, 3, &hot_v1.vtable);
    try std.testing.expectError(error.ModuleBusy, hotload.softPurge(n, name));
}

fn registryAllocation(a: std.mem.Allocator) !void {
    var registry = hotload.Registry.init(a, std.testing.io);
    defer registry.deinit();
    try registry.load("one", 1, &hot_v1.vtable);
    try registry.load("one", 2, &hot_v2.vtable);
    try registry.load("two", 1, &hot_v1.vtable);
}
fn snapshotAllocation(a: std.mem.Allocator, n: *Node) !void {
    const mods = try hotload.whichModules(n, a);
    defer a.free(mods);
    defer for (mods) |m| a.free(m.name);
    try std.testing.expectEqual(2, mods.len);
}
test "hotload: registry and snapshot ownership under allocation failure" {
    const ta = std.testing.allocator;
    try std.testing.checkAllAllocationFailures(ta, registryAllocation, .{});
    const n = try makeTestNode(ta, "registry-oom");
    defer n.deinit();
    try hotload.load(n, "one", 1, &hot_v1.vtable);
    try hotload.load(n, "two", 1, &hot_v1.vtable);
    try std.testing.checkAllAllocationFailures(ta, snapshotAllocation, .{n});
}

test "hotload: failed init never leaves a phantom version reference" {
    const Fail = struct {
        fn init(_: *hotload.Ctx, _: ?[]const u8, _: []const u8) ![]u8 {
            return error.BadInit;
        }
    };
    var vt = hot_v1.vtable;
    vt.init = Fail.init;
    const n = try makeTestNode(std.testing.allocator, "failed-init");
    defer n.deinit();
    try hotload.load(n, "fail", 1, &vt);
    for (0..32) |_| {
        const pid = try hotload.start(n, "fail", HotV1.Args{}, .{});
        waitDead(n, pid);
    }
    try hotload.load(n, "fail", 2, &hot_v2.vtable);
    try std.testing.expect(try hotload.softPurge(n, "fail"));
}

test "hotload: concurrent upgrade exclusion, new starts and stale queued changes" {
    const Gate = struct {
        var entered = std.atomic.Value(bool).init(false);
        var release = std.atomic.Value(bool).init(false);
        fn init(ctx: *hotload.Ctx, old: ?[]const u8, args: []const u8) ![]u8 {
            entered.store(true, .release);
            while (!release.load(.acquire)) runtime.yield(ctx.node);
            return hot_v1.vtable.init(ctx, old, args);
        }
        fn run(n: *Node, result: *anyerror!usize) void {
            result.* = hotload.upgradeTimeout(n, "gate", 250);
        }
    };
    var vt = hot_v1.vtable;
    vt.init = Gate.init;
    const n = try makeTestNode(std.testing.allocator, "gate-change");
    defer n.deinit();
    defer Gate.release.store(true, .release);
    try hotload.load(n, "gate", 1, &vt);
    const args = HotV1.Args{ .start = 7 };
    const pid = try hotload.start(n, "gate", args, .{});
    for (0..1000) |_| {
        if (Gate.entered.load(.acquire)) break;
        sleepMs(1);
    } else return error.Timeout;
    try hotload.load(n, "gate", 2, &hot_v2.vtable);
    var result: anyerror!usize = undefined;
    {
        const thread = try std.Thread.spawn(.{}, Gate.run, .{ n, &result });
        defer thread.join();
        for (0..100) |_| {
            const mods = try hotload.whichModules(n, n.alloc);
            defer n.alloc.free(mods);
            defer n.alloc.free(mods[0].name);
            if (mods[0].upgrading) {
                try std.testing.expectEqual(1, mods[0].old_procs);
                break;
            }
            sleepMs(1);
        } else return error.Timeout;
        try std.testing.expectError(error.ModuleBusy, hotload.upgrade(n, "gate"));
        try std.testing.expectError(error.ModuleBusy, hotload.softPurge(n, "gate"));
        const fresh = try hotload.start(n, "gate", args, .{});
        try std.testing.expectEqual(7, try hotload.call(n, fresh, @as(HotV1.Request, .get), i64, 1000, n.alloc));
    }
    try std.testing.expectError(error.Timeout, result);
    Gate.release.store(true, .release);
    try std.testing.expectEqual(7, try hotload.call(n, pid, @as(HotV1.Request, .get), i64, 1000, n.alloc));
    try std.testing.expectEqual(1, try hotload.upgrade(n, "gate"));
    try std.testing.expect(try hotload.softPurge(n, "gate"));
}

const ReleaseStep = otp.release.Step;
fn releaseFixture(name: []const u8, ids: []const Pid) ReleaseStep {
    return .{ .app = .{ .name = name }, .targets = ids, .from = 1, .to = 2 };
}

fn releasePlanAlloc(a: std.mem.Allocator) !void {
    var ids: [5]Pid = undefined;
    for (&ids, 0..) |*pid, i| pid.* = .{ .node = 1, .id = i + 1 };
    var steps = [_]ReleaseStep{
        releaseFixture("api", ids[0..1]),  releaseFixture("right", ids[1..2]),
        releaseFixture("left", ids[2..3]), releaseFixture("db", ids[3..4]),
        releaseFixture("log", ids[4..]),
    };
    steps[0].app.deps = &.{"log"};
    steps[0].app.included = &.{ "left", "right" };
    steps[1].app.deps = &.{"db"};
    steps[2].app.deps = &.{"db"};
    const up = try otp.release.plan(a, &steps, .upgrade);
    defer a.free(up);
    try std.testing.expectEqualSlices(usize, &.{ 4, 3, 2, 1, 0 }, up);
    const down = try otp.release.plan(a, &steps, .downgrade);
    defer a.free(down);
    try std.testing.expectEqualSlices(usize, &.{ 0, 1, 2, 3, 4 }, down);
}

test "release: shared dependencies, included order, exact reverse and allocation unwind" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, releasePlanAlloc, .{});
}

test "release: reject malformed graphs, ambiguous ownership and oversized plans" {
    const a = std.testing.allocator;
    const fails = std.testing.expectError;
    const plan = otp.release.plan;
    var ids: [hotload.max_change_targets]Pid = undefined;
    for (&ids, 0..) |*pid, i| pid.* = .{ .node = 1, .id = i + 1 };
    var steps = [_]ReleaseStep{ releaseFixture("api", ids[0..1]), releaseFixture("db", ids[1..2]) };
    try fails(error.InvalidBatch, plan(a, &.{}, .upgrade));
    steps[0].app.deps = &.{"db"};
    try fails(error.MissingDependency, plan(a, steps[0..1], .upgrade));
    steps[1].app.included = &.{"api"};
    try fails(error.CircularDependency, plan(a, &steps, .downgrade));
    steps[1].app.included = &.{"missing"};
    try fails(error.MissingDependency, plan(a, &steps, .upgrade));
    steps[1].app.included = &.{};
    steps[0].app.included = &.{ "db", "db" };
    try fails(error.AlreadyIncluded, plan(a, &steps, .upgrade));
    steps[0].app.included = &.{};
    steps[1].app.name = "api";
    try fails(error.DuplicateApplication, plan(a, &steps, .upgrade));
    steps[1].app.name = "";
    try fails(error.InvalidName, plan(a, &steps, .upgrade));
    steps[1].app.name = "db";
    steps[1].to = 1;
    try fails(error.InvalidVersion, plan(a, &steps, .downgrade));
    steps[1].to = 2;
    steps[1].targets = &.{};
    try fails(error.InvalidBatch, plan(a, &steps, .upgrade));
    steps[1].targets = ids[0..1];
    try fails(error.DuplicateTarget, plan(a, &steps, .upgrade));
    steps[1].targets = &ids;
    try fails(error.InvalidBatch, plan(a, &steps, .upgrade));
    steps[1].targets = ids[1..];
    const order = try plan(a, &steps, .upgrade);
    defer a.free(order);
    try std.testing.expectEqualSlices(usize, &.{ 1, 0 }, order);
}

const ReleaseProbe = struct {
    const Log = struct { bytes: [16]u8 = undefined, len: usize = 0 };
    pub const Args = struct { log: *Log, id: u8 };
    pub const State = struct { args: Args, version: u64 = 1 };
    pub const Request = enum { read };
    pub const Reply = u64;
    pub fn init(_: std.mem.Allocator, args: Args) !State {
        return .{ .args = args };
    }
    pub fn handle_call(s: *State, _: *gen_server.Context, _: Pid, _: otp.Ref, _: Request) !gen_server.CallAction(Reply) {
        return .{ .reply = s.version };
    }
    pub fn code_change(_: std.mem.Allocator, m: runtime.Migration, old: *const State) !State {
        if (old.version != m.from) return error.BadSource;
        // Test-only instrumentation records preparation even on rollback.
        const log = old.args.log;
        log.bytes[log.len] = old.args.id;
        log.len += 1;
        if (std.mem.eql(u8, m.extra, "reject")) return error.Refused;
        const expected: []const u8 = if (m.to == 1) "down" else "up";
        if (!std.mem.eql(u8, m.extra, expected)) return error.BadExtra;
        return .{ .args = old.args, .version = m.to };
    }
};

test "release: prepare in graph order, preflight every app and roll back either direction" {
    var log = ReleaseProbe.Log{};
    const n = try makeTestNode(std.testing.allocator, "release-atomic");
    defer n.deinit();
    const S = gen_server.Server(ReleaseProbe);
    const api = try S.start(n, .{ .log = &log, .id = 'a' }, .{ .name = "release-api" });
    const db = try S.start(n, .{ .log = &log, .id = 'd' }, .{});
    const replica = try S.start(n, .{ .log = &log, .id = 'r' }, .{});
    try checkMigrationStatus(n, db, 1, false);
    try checkMigrationStatus(n, replica, 1, false);
    try sys.@"suspend"(n, api, 1000);
    var steps = [_]ReleaseStep{
        .{ .app = .{ .name = "api", .deps = &.{"db"} }, .targets = &.{api}, .from = 5, .to = 7, .upgrade_extra = "reject", .downgrade_extra = "down" },
        .{ .app = .{ .name = "db" }, .targets = &.{ db, replica }, .from = 1, .to = 3, .upgrade_extra = "up", .downgrade_extra = "reject" },
    };
    const apply = otp.release.apply;
    try std.testing.expectError(error.VersionMismatch, apply(n, &steps, .upgrade));
    try std.testing.expectEqual(0, log.len);
    steps[0].from = 1;
    try std.testing.expectError(error.Refused, apply(n, &steps, .upgrade));
    try std.testing.expectEqualStrings("dra", log.bytes[0..log.len]);
    try checkMigrationStatus(n, api, 1, true);
    try std.testing.expectEqual(1, try S.call(n, db, .read, 1000));
    try std.testing.expectEqual(1, try S.call(n, replica, .read, 1000));
    var pending = try otp.rpc.request(n, n.id, "release-api", ReleaseProbe.Request.read, u64, 3000);
    defer pending.deinit();
    steps[0].upgrade_extra = "up";
    try apply(n, &steps, .upgrade);
    try std.testing.expectEqualStrings("dradra", log.bytes[0..log.len]);
    try checkMigrationStatus(n, api, 7, true);
    try std.testing.expect(!pending.ready());
    try sys.@"resume"(n, api, 1000);
    try std.testing.expectEqual(7, try pending.collect(n.alloc));
    try std.testing.expectError(error.Refused, apply(n, &steps, .downgrade));
    try std.testing.expectEqualStrings("dradraad", log.bytes[0..log.len]);
    try std.testing.expectEqual(7, try S.call(n, api, .read, 1000));
    try std.testing.expectEqual(3, try S.call(n, db, .read, 1000));
    try checkMigrationStatus(n, replica, 3, false);
    steps[1].downgrade_extra = "down";
    try apply(n, &steps, .downgrade);
    try std.testing.expectEqualStrings("dradraadadr", log.bytes[0..log.len]);
    for ([_]Pid{ api, db, replica }) |pid| {
        try checkMigrationStatus(n, pid, 1, false);
        try std.testing.expectEqual(1, try S.call(n, pid, .read, 1000));
    }
}

const TestLoader = struct {
    opens: usize = 0,
    closes: usize = 0,
    mismatch: bool = false,
    reject: bool = false,
    vt: *const hotload.ModuleVTable = &hot_v1.vtable,

    fn loader(self: *TestLoader) hotload.Loader {
        return .{ .context = self, .acquire = acquire };
    }
    fn acquire(raw: *anyopaque, name: []const u8, vsn: u64) !hotload.LoadedModule {
        const self: *TestLoader = @ptrCast(@alignCast(raw));
        if (self.reject) return error.UntrustedModule;
        self.opens += 1;
        return .{ .name = if (self.mismatch) "wrong" else name, .vsn = vsn, .vt = self.vt, .handle = self, .release = close };
    }
    fn close(raw: *anyopaque) void {
        const self: *TestLoader = @ptrCast(@alignCast(raw));
        self.closes += 1;
        std.debug.assert(self.closes <= self.opens);
    }
};

fn loaderAllocation(a: std.mem.Allocator) !void {
    var host = TestLoader{};
    defer std.debug.assert(host.opens == host.closes);
    var registry = hotload.Registry.init(a, std.testing.io);
    defer registry.deinit();
    try registry.loadWith("one", 1, host.loader());
    try registry.loadWith("one", 2, host.loader());
    try registry.loadWith("two", 1, host.loader());
}

test "hotload: loader leases unwind on allocation failure and rejected installations" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, loaderAllocation, .{});
    var host = TestLoader{};
    {
        const n = try makeTestNode(std.testing.allocator, "loader-ownership");
        defer n.deinit();
        const load = hotload.loadWith;
        const loader = host.loader();
        const fails = std.testing.expectError;
        try fails(error.InvalidVersion, load(n, "one", 0, loader));
        try fails(error.InvalidName, load(n, "", 1, loader));
        host.reject = true;
        try fails(error.UntrustedModule, load(n, "one", 1, loader));
        try std.testing.expectEqual(0, host.opens);
        host.reject = false;
        host.mismatch = true;
        try fails(error.ModuleMismatch, load(n, "one", 1, loader));
        try fails(error.ModuleNotLoaded, hotload.softPurge(n, "one"));
        host.mismatch = false;
        try load(n, "one", 1, loader);
        try load(n, "one", 1, loader);
        try fails(error.VersionConflict, hotload.load(n, "one", 1, host.vt));
        host.vt = &hot_v2.vtable;
        try fails(error.VersionConflict, load(n, "one", 1, loader));
        try load(n, "one", 2, loader);
        try fails(error.PurgeRequired, load(n, "one", 3, loader));
        try std.testing.expectEqual(2, host.opens - host.closes);
        try std.testing.expect(try hotload.softPurge(n, "one"));
        try std.testing.expectEqual(1, host.opens - host.closes);
        const Check = struct {
            fn run(node: *Node, raw: *anyopaque) void {
                const h: *TestLoader = @ptrCast(@alignCast(raw));
                std.testing.expectError(error.WouldBlock, hotload.loadWith(node, "one", 4, h.loader())) catch unreachable;
                std.testing.expectError(error.WouldBlock, hotload.softPurge(node, "one")) catch unreachable;
            }
        };
        try load(n, "one", 3, loader);
        n.runOnScheduler(Check.run, &host);
        try std.testing.expectEqual(2, host.opens - host.closes);
    }
    try std.testing.expectEqual(host.opens, host.closes);
}

const RollingPeer = struct {
    const name = "rolling-service";
    const get: HotV1.Request = .get;
    fn startPeer(cluster: *const otp.testing.Cluster, index: usize, host: *TestLoader) !*Node {
        const n = try cluster.node(index);
        try hotload.loadWith(n, name, 1, host.loader());
        _ = try hotload.start(n, name, HotV1.Args{ .start = 5 }, .{ .name = name });
        try cluster.connect(0, index);
        return n;
    }
    fn read(client: *Node, n: *Node, expected: i64) !void {
        try std.testing.expectEqual(expected, try otp.rpc.call(client, n.id, name, get, i64, 2000, client.alloc));
    }
    fn advance(client: *Node, n: *Node, host: *TestLoader) !void {
        host.vt = &hot_v2.vtable;
        try hotload.loadWith(n, name, 2, host.loader());
        try std.testing.expectError(error.ModuleBusy, hotload.softPurge(n, name));
        try std.testing.expectEqual(0, host.closes);
        const pid = n.whereis(name) orelse return error.NoProcess;
        try sys.@"suspend"(n, pid, 1000);
        var pending = try otp.rpc.request(client, n.id, name, get, i64, 3000);
        defer pending.deinit();
        var arena = std.heap.ArenaAllocator.init(n.alloc);
        defer arena.deinit();
        for (0..500) |_| {
            const status = try sys.getStatus(n, pid, 1000, arena.allocator());
            if (status.mailbox_len != 0) break;
            sleepMs(1);
        } else return error.Timeout;
        try std.testing.expectEqual(1, try hotload.upgrade(n, name));
        try std.testing.expect(try hotload.softPurge(n, name));
        try std.testing.expectEqual(1, host.closes);
        try std.testing.expect(!pending.ready());
        try sys.@"resume"(n, pid, 1000);
        try std.testing.expectEqual(105, try pending.collect(client.alloc));
        try read(client, n, 105);
    }
};

test "release: rolling EDF service upgrades keep live RPC sessions across mixed versions" {
    const R = RollingPeer;
    var first = TestLoader{};
    var second = TestLoader{};
    {
        var cluster = try otp.testing.Cluster.init(std.testing.allocator, std.testing.io, &.{ "roll-client", "roll-a", "roll-b" });
        defer cluster.deinit();
        const c = try cluster.node(0);
        const a = try R.startPeer(&cluster, 1, &first);
        const b = try R.startPeer(&cluster, 2, &second);
        const sa = c.dist.session(a.id);
        const sb = c.dist.session(b.id);
        try R.read(c, a, 5);
        try R.read(c, b, 5);
        try R.advance(c, a, &first);
        second.reject = true;
        try std.testing.expectError(error.UntrustedModule, hotload.loadWith(b, R.name, 2, second.loader()));
        try R.read(c, b, 5);
        const add: HotV1.Request = .{ .add = 2 };
        try std.testing.expectEqual(7, try otp.rpc.call(c, a.id, R.name, add, i64, 2000, c.alloc));
        try R.read(c, a, 307);
        second.reject = false;
        try R.advance(c, b, &second);
        try R.read(c, a, 307);
        try std.testing.expectEqual(sa, c.dist.session(a.id));
        try std.testing.expectEqual(sb, c.dist.session(b.id));
    }
    try std.testing.expectEqual(first.opens, first.closes);
    try std.testing.expectEqual(second.opens, second.closes);
}

test "testing.Cluster: invalid manifests and partial startup release resources" {
    const C = otp.testing.Cluster;
    const a = std.testing.allocator;
    const io = std.testing.io;
    const fails = std.testing.expectError;
    try fails(error.InvalidClusterSize, C.init(a, io, &.{}));
    const oversized: [C.max_nodes + 1][]const u8 = @splat("n");
    try fails(error.InvalidClusterSize, C.init(a, io, &oversized));
    try fails(error.InvalidNodeName, C.init(a, io, &.{""}));
    const long: [65]u8 = @splat('x');
    try fails(error.InvalidNodeName, C.init(a, io, &.{&long}));
    try fails(error.DuplicateNode, C.init(a, io, &.{ "a", "a" }));
    try fails(error.ManagedTransport, C.initWith(a, io, &.{.{ .label = "a", .options = .{ .listen = "127.0.0.1:0" } }}));
    // The second Node.init fails after the first scheduler and listener start.
    try fails(error.InvalidArgument, C.initWith(a, io, &.{ .{ .label = "first" }, .{ .label = "bad", .options = .{ .stack_bytes = 1 } } }));
    var single = try C.init(a, io, &.{long[0..64]});
    defer single.deinit();
    try single.mesh();
    try fails(error.InvalidNodeIndex, single.node(1));
    try fails(error.InvalidNodeIndex, single.address(1));
    try fails(error.InvalidNodeIndex, single.disconnect(0, 1));
    try fails(error.SelfConnection, single.connect(0, 0));
    const Probe = struct {
        fn run(_: *Node, raw: *anyopaque) void {
            const c: *C = @ptrCast(@alignCast(raw));
            std.testing.expectError(error.WouldBlock, c.connect(0, 0)) catch unreachable;
            std.testing.expectError(error.WouldBlock, C.init(c.alloc, c.io, &.{"nested"})) catch unreachable;
        }
    };
    (try single.node(0)).runOnScheduler(Probe.run, &single);
}

test "testing.Cluster: overlapping fixtures isolate identities, listeners and authentication" {
    const C = otp.testing.Cluster;
    const a = std.testing.allocator;
    var first = try C.init(a, std.testing.io, &.{ "client", "service" });
    defer first.deinit();
    const client = try first.node(0);
    const host = try first.node(1);
    try first.connect(0, 1);
    const get: Counter.Request = .get;
    _ = try CounterSrv.start(host, .{ .start = 7 }, .{ .name = "svc" });
    const stale = blk: {
        var second = try C.init(a, std.testing.io, &.{ "client", "service" });
        defer second.deinit();
        const other = try second.node(1);
        try std.testing.expect(other.id != host.id);
        try std.testing.expect(!std.mem.eql(u8, try first.address(1), try second.address(1)));
        try std.testing.expectError(error.HandshakeFailed, client.dist.connectNamed(other.name, try second.address(1)));
        try std.testing.expect(!client.dist.connected(other.id));
        try second.mesh();
        _ = try CounterSrv.start(other, .{ .start = 11 }, .{ .name = "svc" });
        try std.testing.expectEqual(11, try otp.rpc.call(try second.node(0), other.id, "svc", get, i64, 2000, a));
        break :blk other.id;
    };
    try std.testing.expect(runtime.lookupNode(stale) == null);
    try std.testing.expectEqual(7, try otp.rpc.call(client, host.id, "svc", get, i64, 2000, a));
}

test "testing.Cluster: bounded waits, idempotent mesh and isolated link replacement" {
    var c = try otp.testing.Cluster.init(std.testing.allocator, std.testing.io, &.{ "a", "b", "c" });
    defer c.deinit();
    const a = try c.node(0);
    const b = try c.node(1);
    const third = try c.node(2);
    try c.waitLink(0, 1, false, 0);
    try std.testing.expectError(error.Timeout, c.waitLink(0, 1, true, 0));
    try std.testing.expectError(error.Timeout, c.waitLink(0, 1, true, 2));
    try c.mesh();
    const original = a.dist.session(b.id).?.connection;
    const stable = b.dist.session(third.id).?.connection;
    try c.mesh();
    try std.testing.expectEqual(original, a.dist.session(b.id).?.connection);
    try c.disconnect(1, 0);
    try c.disconnect(0, 1);
    try c.waitLink(0, 2, true, 0);
    try c.waitLink(1, 2, true, 0);
    try c.mesh();
    try std.testing.expect(original != a.dist.session(b.id).?.connection);
    try std.testing.expectEqual(stable, b.dist.session(third.id).?.connection);
}

test "manual clock: suspended mailbox, equal deadline order, cancellation and snapshot errors" {
    const n = try Node.init(std.testing.allocator, std.testing.io, "manual-mailbox", .{ .manual_clock = true, .log_sink = .none });
    defer n.deinit();
    const p = try CounterSrv.start(n, .{}, .{});
    try sys.@"suspend"(n, p, 1000);
    const probe = otp.testing.snapshot;
    const initial = try probe(n, p);
    try initial.expectMailbox(0);
    try initial.expectTimers(0, null);
    try std.testing.expectEqual(0, initial.now_ms.?);
    try std.testing.expectError(error.NoProcess, probe(n, Pid.zero));
    try std.testing.expectError(error.NoMailbox, (try probe(n, null)).expectMailbox(0));
    try std.testing.expectError(error.UnexpectedMailboxDepth, initial.expectMailbox(1));
    try std.testing.expectError(error.UnexpectedTimerCount, initial.expectTimers(1, null));
    try std.testing.expectError(error.UnexpectedDeadline, initial.expectTimers(0, 1));
    const target = runtime.SendTarget{ .pid = p };
    _ = try n.sendAfter(10, target, Counter.Msg{ .add_async = 10 });
    const canceled = try n.sendAfter(10, target, Counter.Msg{ .add_async = 100 });
    _ = try n.sendAfter(10, target, @as(Counter.Msg, .reset));
    _ = try n.sendAfter(10, target, Counter.Msg{ .add_async = 3 });
    try std.testing.expect(n.cancelTimer(canceled));
    try n.advanceClock(9);
    const before = try probe(n, p);
    try before.expectMailbox(0);
    try before.expectTimers(3, 1);
    try std.testing.expectEqual(3, before.sends);
    try n.advanceClock(1);
    const after = try probe(n, p);
    try after.expectTimers(0, null);
    try after.expectMailbox(3);
    try std.testing.expect(after.payload_bytes.? > 0);
    try sys.@"resume"(n, p, 1000);
    try std.testing.expectEqual(3, try CounterSrv.call(n, p, .get, 1000));
    try (try probe(n, p)).expectMailbox(0);
}

test "manual clock: independent nodes, async RPC deadline, overflow and scheduler guard" {
    var c = try otp.testing.Cluster.initWith(std.testing.allocator, std.testing.io, &.{
        .{ .label = "manual", .options = .{ .manual_clock = true, .log_sink = .none } },
        .{ .label = "real" },
    });
    defer c.deinit();
    const n = try c.node(0);
    const real = try c.node(1);
    try std.testing.expectError(error.RealClock, real.advanceClock(1));
    try std.testing.expect((try otp.testing.snapshot(real, null)).now_ms == null);
    const Probe = struct {
        fn run(node: *Node, _: *anyopaque) void {
            std.testing.expectError(error.WouldBlock, node.advanceClock(0)) catch unreachable;
        }
    };
    n.runOnScheduler(Probe.run, n);
    const p = try CounterSrv.start(n, .{}, .{ .name = "parked" });
    try sys.@"suspend"(n, p, 1000);
    var r = try otp.rpc.request(n, n.id, "parked", @as(Counter.Request, .get), i64, 25);
    defer r.deinit();
    try n.advanceClock(24);
    try (try otp.testing.snapshot(n, p)).expectTimers(1, 1);
    try std.testing.expect(!r.ready());
    try n.advanceClock(1);
    try std.testing.expect(r.ready());
    try std.testing.expectError(error.Timeout, r.collect(n.alloc));
    try sys.@"resume"(n, p, 1000);
    try std.testing.expectEqual(0, try CounterSrv.call(n, p, .get, 1000));
    try n.advanceClock(std.math.maxInt(u64) - 25);
    try std.testing.expectError(error.ClockOverflow, n.advanceClock(1));
    try n.advanceClock(0);
    try std.testing.expectEqual(std.math.maxInt(u64), (try otp.testing.snapshot(n, null)).now_ms.?);
}

test "manual clock: cooperative sleep wakes at deadline and shutdown drains parked fibers" {
    const Sleeper = struct {
        pub const State = u32;
        pub const Msg = u64;
        pub const Request = enum { read };
        pub const Reply = u32;
        pub fn init(_: std.mem.Allocator, _: void) !State {
            return 0;
        }
        pub fn handle_cast(s: *State, ctx: *gen_server.Context, ms: Msg) !gen_server.CastAction {
            runtime.sleep(ctx.node, ms);
            s.* += 1;
            return .ok;
        }
        pub fn handle_call(s: *State, _: *gen_server.Context, _: Pid, _: otp.Ref, _: Request) !gen_server.CallAction(Reply) {
            return .{ .reply = s.* };
        }
    };
    const S = gen_server.Server(Sleeper);
    const n = try Node.init(std.testing.allocator, std.testing.io, "manual-sleep", .{ .manual_clock = true, .log_sink = .none });
    defer n.deinit();
    const p = try S.start(n, {}, .{});
    for ([_]u64{ 10, 60000 }) |ms| {
        try std.testing.expect(S.cast(n, p, ms));
        for (0..1000) |_| {
            if ((try otp.testing.snapshot(n, p)).timers == 1) break;
        } else return error.NotParked;
        try n.advanceClock(ms - 1);
        try (try otp.testing.snapshot(n, p)).expectTimers(1, 1);
        if (ms == 10) {
            try n.advanceClock(1);
            try std.testing.expectEqual(1, try S.call(n, p, .read, 1000));
        }
    }
    _ = try n.startNamedTimer("pending", 50, .{ .pid = p }, @as(u64, 1));
    try (try otp.testing.snapshot(n, p)).expectTimers(2, 1);
}

test "manual clock: skipped messages do not extend selective receive deadline" {
    const n = try Node.init(std.testing.allocator, std.testing.io, "manual-select", .{ .manual_clock = true, .log_sink = .none });
    defer n.deinit();
    const p = try Inc2SelectorSrv.start(n, {}, .{});
    try std.testing.expect(Inc2SelectorSrv.cast(n, p, .{ .trigger = .{ .timeout_ms = 50 } }));
    for (0..1000) |_| {
        if ((try otp.testing.snapshot(n, p)).waiting_select) break;
    } else return error.NotParked;
    try n.advanceClock(40);
    try std.testing.expect(Inc2SelectorSrv.cast(n, p, .note));
    for (0..1000) |_| {
        const view = try otp.testing.snapshot(n, p);
        if (view.waiting_select and view.mailbox == 1) {
            try view.expectTimers(1, 10);
            break;
        }
    } else return error.NotParked;
    try n.advanceClock(10);
    const result = try Inc2SelectorSrv.call(n, p, .status, 1000);
    try std.testing.expectEqual(1, result.timeouts);
    try std.testing.expectEqual(1, result.skipped);
    try (try otp.testing.snapshot(n, p)).expectTimers(0, null);
}

test "faults: opt-in, validation, exact matching and one-shot delayed delivery" {
    const f = otp.testing;
    const fails = std.testing.expectError;
    const plain = try makeTestNode(std.testing.allocator, "faults-disabled");
    defer plain.deinit();
    try fails(error.FaultsDisabled, f.inject(plain, null));
    try fails(error.FaultsDisabled, f.crash(plain, Pid.zero, 100));
    try fails(error.FaultsDisabled, plain.dist.isolate(1, true));
    var cluster = try f.Cluster.initWith(std.testing.allocator, std.testing.io, &.{.{ .label = "faults", .options = .{ .manual_clock = true, .log_sink = .none } }});
    defer cluster.deinit();
    const n = try cluster.node(0);
    const p = try CounterSrv.start(n, .{}, .{});
    const other = try CounterSrv.start(n, .{}, .{});
    try fails(error.NoProcess, f.inject(n, .{ .target = Pid.zero, .kind = .send, .action = .drop }));
    try fails(error.InvalidCount, f.inject(n, .{ .target = p, .kind = .cast, .action = .drop, .remaining = 0 }));
    try fails(error.InvalidDelay, f.inject(n, .{ .target = p, .kind = .cast, .action = .{ .delay_ms = 0 } }));
    const before = n.snapshot().drops;
    try f.inject(n, .{ .target = p, .kind = .cast, .action = .drop, .remaining = 2 });
    try std.testing.expect(CounterSrv.cast(n, other, .{ .add_async = 1 }));
    try std.testing.expect(runtime.send(p, Counter.Msg{ .add_async = 2 }));
    try std.testing.expect(CounterSrv.cast(n, p, .{ .add_async = 100 }));
    try std.testing.expectEqual(2, try CounterSrv.call(n, p, .get, 1000));
    try std.testing.expectEqual(1, (try f.snapshot(n, p)).fault_remaining);
    try std.testing.expect(CounterSrv.cast(n, p, .reset));
    try std.testing.expect(CounterSrv.cast(n, p, .{ .add_async = 3 }));
    try std.testing.expectEqual(5, try CounterSrv.call(n, p, .get, 1000));
    try std.testing.expectEqual(1, try CounterSrv.call(n, other, .get, 1000));
    try std.testing.expectEqual(before + 2, n.snapshot().drops);
    try f.inject(n, .{ .target = p, .kind = .send, .action = .{ .delay_ms = 10 } });
    try std.testing.expect(runtime.send(p, Counter.Msg{ .add_async = 7 }));
    try f.inject(n, .{ .target = p, .kind = .send, .action = .drop });
    try n.advanceClock(9);
    const snapshot = try f.snapshot(n, p);
    try snapshot.expectMailbox(0);
    try snapshot.expectTimers(1, 1);
    try std.testing.expectEqual(1, snapshot.delayed);
    try n.advanceClock(1);
    try std.testing.expectEqual(12, try CounterSrv.call(n, p, .get, 1000));
    try std.testing.expectEqual(1, (try f.snapshot(n, p)).fault_remaining);
    try f.inject(n, null);
    try std.testing.expectEqual(0, (try f.snapshot(n, p)).fault_remaining);
}

test "faults: bounded delayed queue, target exit and teardown discard payloads" {
    const f = otp.testing;
    const n = try Node.init(std.testing.allocator, std.testing.io, "fault-cap", .{ .manual_clock = true, .test_faults = true, .log_sink = .none });
    defer n.deinit();
    const p = try CounterSrv.start(n, .{}, .{});
    try f.inject(n, .{ .target = p, .kind = .cast, .remaining = Node.max_delayed_messages + 1, .action = .{ .delay_ms = 100 } });
    for (0..Node.max_delayed_messages) |_| try std.testing.expect(CounterSrv.cast(n, p, .{ .add_async = 1 }));
    try std.testing.expect(!CounterSrv.cast(n, p, .{ .add_async = 1 }));
    const full = try f.snapshot(n, p);
    try std.testing.expectEqual(Node.max_delayed_messages, full.delayed);
    try std.testing.expectEqual(1, full.fault_remaining);
    try f.crash(n, p, 2000);
    const empty = try f.snapshot(n, null);
    try empty.expectTimers(0, null);
    try std.testing.expectEqual(0, empty.delayed);
    try std.testing.expectEqual(0, empty.fault_remaining);
    try std.testing.expectError(error.NoProcess, f.crash(n, p, 2000));
    const next = try CounterSrv.start(n, .{}, .{});
    try f.inject(n, .{ .target = next, .kind = .cast, .action = .{ .delay_ms = 60000 } });
    try std.testing.expect(CounterSrv.cast(n, next, .{ .add_async = 123 }));
}

test "faults: partition prevents redial in both directions, isolates RPC and heals" {
    const f = otp.testing;
    var c = try f.Cluster.initWith(std.testing.allocator, std.testing.io, &.{
        .{ .label = "client", .options = .{ .log_sink = .none, .distribution = .{ .reconnect = true } } },
        .{ .label = "host", .options = .{ .manual_clock = true, .log_sink = .none } },
        .{ .label = "other" },
    });
    defer c.deinit();
    const a = try c.node(0);
    const b = try c.node(1);
    const other = try c.node(2);
    try c.mesh();
    const old = a.dist.session(b.id).?.connection;
    const stable = a.dist.session(other.id).?.connection;
    const p = try CounterSrv.start(b, .{ .start = 4 }, .{ .name = "svc" });
    const get: Counter.Request = .get;
    try f.inject(b, .{ .target = p, .kind = .cast, .action = .{ .delay_ms = 5 } });
    try otp.rpc.cast(a, b.id, "svc", Counter.Msg{ .add_async = 9 });
    try std.testing.expectEqual(4, try otp.rpc.call(a, b.id, "svc", get, i64, 2000, a.alloc));
    try std.testing.expectEqual(1, (try f.snapshot(b, p)).delayed);
    try c.partition(0, 1);
    try c.partition(1, 0);
    try std.testing.expectError(error.Partitioned, c.connect(0, 1));
    try std.testing.expectError(error.Partitioned, c.connect(1, 0));
    try std.testing.expectError(error.Transport, otp.rpc.call(a, b.id, "svc", get, i64, 1000, a.alloc));
    try b.advanceClock(5);
    try std.testing.expectEqual(13, try otp.rpc.call(other, b.id, "svc", get, i64, 2000, other.alloc));
    try c.waitLink(0, 1, false, 0);
    try c.heal(0, 1);
    try std.testing.expect(old != a.dist.session(b.id).?.connection);
    try std.testing.expectEqual(stable, a.dist.session(other.id).?.connection);
    try std.testing.expectEqual(13, try otp.rpc.call(a, b.id, "svc", get, i64, 2000, a.alloc));
}

test "faults: restart observes supervisor policy and never transfers delayed work" {
    const f = otp.testing;
    const args = Counter.Args{ .start = 8 };
    var child = supervisor.ChildSpec.worker(Counter, &args);
    child.id = "worker";
    var once = child;
    once.id = "once";
    once.restart = .temporary;
    const children = [_]supervisor.ChildSpec{ child, once };
    const n = try Node.init(std.testing.allocator, std.testing.io, "fault-restart", .{ .manual_clock = true, .test_faults = true, .log_sink = .none });
    defer n.deinit();
    const sup = try supervisor.Sup.start(n, .{ .strategy = .one_for_one, .children = &children }, .{});
    const first = childPidNow(sup, "worker").?;
    const temp = childPidNow(sup, "once").?;
    const unrelated = try CounterSrv.start(n, .{}, .{});
    try std.testing.expectError(error.NotChild, f.restart(n, sup, unrelated, 100));
    try std.testing.expect(n.isAlive(unrelated));
    try f.inject(n, .{ .target = first, .kind = .cast, .action = .{ .delay_ms = 100 } });
    try std.testing.expect(CounterSrv.cast(n, first, .{ .add_async = 99 }));
    const replacement = try f.restart(n, sup, first, 2000);
    try std.testing.expect(!n.isAlive(first));
    try std.testing.expectEqual(replacement, childPidNow(sup, "worker").?);
    try n.advanceClock(100);
    try std.testing.expectEqual(8, try CounterSrv.call(n, replacement, .get, 1000));
    try std.testing.expectError(error.Timeout, f.restart(n, sup, temp, 30));
    try std.testing.expect(!n.isAlive(temp));
    try std.testing.expect(childPidNow(sup, "once") == null);
}

test "seeded lifecycle: actor model, fault recovery and resource balance" {
    for ([_]u64{ 0, 42, std.math.maxInt(u64) }) |seed| try @import("scenarios.zig").lifecycle(seed, 48);
}

test "seeded EDF: generated typed, borrowed and tree round trips" {
    try @import("scenarios.zig").codec(42, 128);
}

test "dist: cancel idle accept on immediate and repeated listener teardown" {
    const labels = [_][]const u8{ "first", "second" };
    for (0..16) |i| {
        var cluster = try otp.testing.Cluster.init(std.testing.allocator, std.testing.io, &labels);
        defer cluster.deinit();
        if (i % 2 == 0) {
            try cluster.connect(0, 1);
            try cluster.disconnect(0, 1);
        }
    }
}

const PipelineCount = struct {
    pub const Task = i32;
    pub const State = u32;
    pub const Result = u32;
    pub fn init(_: std.mem.Allocator) !State {
        return 0;
    }
    pub fn run(count: *State, input: Task) !?Result {
        if (input < 0) return null;
        count.* += 1;
        return @as(u32, @intCast(input)) + count.*;
    }
};
const PipelineSum = struct {
    pub const Task = u32;
    pub const State = u64;
    pub const Result = u64;
    pub fn init(_: std.mem.Allocator) !State {
        return 0;
    }
    pub fn run(sum: *State, input: Task) !?Result {
        if (input == 99) return error.StageRejected;
        sum.* += input;
        return sum.*;
    }
};

test "pipeline: typed composition, filtering, FIFO and downstream failure reset the chain" {
    const P = otp.pipeline.Pipeline(&.{ PipelineCount, PipelineSum });
    const p = try P.init(std.testing.allocator, std.testing.io, .{ .workers = 1, .queue_capacity = 5, .max_restarts = 1 });
    defer p.deinit();
    var tickets: [6]P.Ticket = undefined;
    var submitted: usize = 0;
    defer for (tickets[0..submitted]) |*ticket| ticket.deinit();
    for ([_]i32{ 2, -1, 5, 96, 0, 1 }, &tickets) |value, *ticket| {
        ticket.* = try p.submit(value, 0);
        submitted += 1;
    }
    // Collect in reverse: submission order, not ticket order, drives state.
    try std.testing.expectEqual(4, (try tickets[5].collect()).?);
    try std.testing.expectEqual(1, (try tickets[4].collect()).?);
    try std.testing.expectError(error.StageRejected, tickets[3].collect());
    try std.testing.expectEqual(10, (try tickets[2].collect()).?);
    try std.testing.expect((try tickets[1].collect()) == null);
    try std.testing.expectEqual(3, (try tickets[0].collect()).?);
    try std.testing.expectError(error.AlreadyCollected, tickets[0].collect());
    const stats = p.stats();
    try std.testing.expectEqual(1, stats.restarts);
    try std.testing.expectEqual(1, stats.failed);
    try std.testing.expectEqual(5, stats.completed);
}

const PipelineGate = struct {
    pub const Task = *PoolFixture.Gate;
    pub const Result = u32;
    pub const State = u32;
    pub fn init(_: std.mem.Allocator) !State {
        return 0;
    }
    pub fn run(count: *State, gate: Task) !?Result {
        gate.started.set(std.testing.io);
        gate.go.waitUncancelable(std.testing.io);
        count.* += 1;
        return count.*;
    }
};

test "pipeline: independent workers, overload, scheduler guard and close" {
    const P = otp.pipeline.Pipeline(&.{ PipelineGate, PipelineSum });
    var left = PoolFixture.Gate{};
    var right = PoolFixture.Gate{};
    const p = try P.init(std.testing.allocator, std.testing.io, .{ .workers = 2, .queue_capacity = 1 });
    defer p.deinit();
    defer left.open();
    defer right.open();
    var first = try p.submit(&left, 0);
    defer first.deinit();
    var second = try p.submit(&right, 0);
    defer second.deinit();
    try left.wait();
    try right.wait();
    var queued = try p.submit(&right, 0);
    defer queued.deinit();
    try std.testing.expectError(error.Overloaded, p.submit(&right, 0));
    const Probe = struct {
        fn run(_: *Node, raw: *anyopaque) void {
            const ticket: *P.Ticket = @ptrCast(@alignCast(raw));
            std.testing.expectError(error.WouldBlock, ticket.collect()) catch unreachable;
        }
    };
    const n = try makeTestNode(std.testing.allocator, "pipeline-guard");
    defer n.deinit();
    n.runOnScheduler(Probe.run, &first);
    try std.testing.expect(!first.ready());
    p.close();
    try std.testing.expectError(error.Closed, queued.collect());
    try std.testing.expectError(error.Closed, p.submit(&left, 0));
    left.open();
    right.open();
    try std.testing.expectEqual(1, (try first.collect()).?);
    try std.testing.expectEqual(1, (try second.collect()).?);
    try std.testing.expectEqual(1, p.stats().cancelled);
}

test "pipeline: expiration between stages skips downstream work without restart" {
    const P = otp.pipeline.Pipeline(&.{ PipelineGate, PipelineSum });
    var gate = PoolFixture.Gate{};
    const p = try P.init(std.testing.allocator, std.testing.io, .{ .workers = 1, .queue_capacity = 1 });
    defer p.deinit();
    defer gate.open();
    var timed = try p.submit(&gate, 100);
    defer timed.deinit();
    try gate.wait();
    try std.testing.expectError(error.Timeout, timed.collect());
    var after = try p.submit(&gate, 0);
    defer after.deinit();
    gate.open();
    // Stage one finished both jobs; the sum must include only the second.
    try std.testing.expectEqual(2, (try after.collect()).?);
    try std.testing.expectEqual(1, p.stats().expired);
    try std.testing.expectEqual(0, p.stats().restarts);
}

test "pipeline: partial init unwinds owned stages in reverse and single-stage tickets can be discarded" {
    const Owned = struct {
        pub const Task = u32;
        pub const Result = u32;
        pub const State = []u8;
        var live: u8 = 0;
        pub fn init(a: std.mem.Allocator) !State {
            const buf = try a.alloc(u8, 1);
            live += 1;
            buf[0] = live;
            return buf;
        }
        pub fn deinit(s: *State, a: std.mem.Allocator) void {
            std.debug.assert(s.*[0] == live);
            live -= 1;
            a.free(s.*);
        }
        pub fn run(_: *State, v: Task) !?Result {
            return v;
        }
    };
    const Fail = struct {
        pub const Task = u32;
        pub const State = void;
        pub const Result = u32;
        pub fn init(_: std.mem.Allocator) !State {
            return error.InitFailed;
        }
        pub fn run(_: *State, v: Task) !?Result {
            return v;
        }
    };
    const Broken = otp.pipeline.Pipeline(&.{ Owned, Owned, Fail });
    try std.testing.expectError(error.InitFailed, Broken.init(std.testing.allocator, std.testing.io, .{ .workers = 1, .queue_capacity = 0 }));
    try std.testing.expectEqual(0, Owned.live);
    const Single = otp.pipeline.Pipeline(&.{Owned});
    {
        const p = try Single.init(std.testing.allocator, std.testing.io, .{ .workers = 1, .queue_capacity = 1 });
        defer p.deinit();
        var dropped = try p.submit(1, 0);
        dropped.deinit();
        var next = try p.submit(7, 0);
        defer next.deinit();
        try std.testing.expectEqual(7, (try next.collect()).?);
        try std.testing.expectEqual(2, p.stats().completed);
    }
    try std.testing.expectEqual(0, Owned.live);
}

const SagaProbe = struct {
    const Flow = otp.saga.Saga(@This());
    fail_at: ?u8 = null,
    fail_undo: bool = false,
    trace: [otp.saga.max_steps * 2]u8 = undefined,
    len: usize = 0,
    fn record(self: *SagaProbe, id: u8) void {
        self.trace[self.len] = id;
        self.len += 1;
    }
    fn step(comptime id: u8) Flow.Step {
        const Op = struct {
            fn apply(p: *SagaProbe) !void {
                p.record(id);
                if (p.fail_at == id) return error.ForwardFailed;
            }
            fn compensate(p: *SagaProbe) !void {
                p.record(id + 100);
                if (p.fail_undo) return if (id == 0) error.ReleaseFailed else error.RefundFailed;
            }
        };
        return .{ .name = std.fmt.comptimePrint("step-{d}", .{id}), .apply = Op.apply, .compensate = Op.compensate };
    }
    const plan = blk: {
        @setEvalBranchQuota(50000);
        var all: [otp.saga.max_steps]Flow.Step = undefined;
        for (&all, 0..) |*slot, i| slot.* = step(@intCast(i));
        break :blk all;
    };
};

test "saga: invalid plans have no effects, including a duplicate at the end" {
    const S = SagaProbe;
    var p = S{};
    try std.testing.expectError(error.InvalidStepCount, S.Flow.run(&p, &.{}));
    const large: [otp.saga.max_steps + 1]S.Flow.Step = @splat(S.plan[0]);
    try std.testing.expectError(error.InvalidStepCount, S.Flow.run(&p, &large));
    var steps = S.plan;
    steps[steps.len - 1].name = "";
    try std.testing.expectError(error.InvalidName, S.Flow.run(&p, &steps));
    steps[steps.len - 1].name = steps[0].name;
    try std.testing.expectError(error.DuplicateStep, S.Flow.run(&p, &steps));
    try std.testing.expectEqual(0, p.len);
}

test "saga: full commit and reverse compensation at every failure position" {
    const S = SagaProbe;
    var ok = S{};
    const committed = try S.Flow.run(&ok, &S.plan);
    try std.testing.expect(committed.status() == .committed);
    try std.testing.expectEqual(S.plan.len, committed.completed);
    try std.testing.expectEqual(0, committed.compensated);
    try std.testing.expectEqual(S.plan.len, ok.len);
    for (0..S.plan.len) |i| {
        try std.testing.expectEqual(i, ok.trace[i]);
        var p = S{ .fail_at = @intCast(i) };
        const report = try S.Flow.run(&p, &S.plan);
        try std.testing.expect(report.status() == .compensated);
        try std.testing.expectEqual(i, report.failure.?.index);
        try std.testing.expect(report.failure.?.cause == error.ForwardFailed);
        try std.testing.expectEqual(i, report.completed);
        try std.testing.expectEqual(i, report.compensated);
        try std.testing.expectEqual(0, report.compensationFailures().len);
        try std.testing.expectEqual(2 * i + 1, p.len);
        for (0..i + 1) |j| try std.testing.expectEqual(j, p.trace[j]);
        for (0..i) |j| try std.testing.expectEqual(100 + i - 1 - j, p.trace[i + 1 + j]);
    }
}

test "saga: preserve primary error and every failed compensation in attempt order" {
    const S = SagaProbe;
    var p = S{ .fail_at = S.plan.len - 1, .fail_undo = true };
    const report = try S.Flow.run(&p, &S.plan);
    try std.testing.expect(report.status() == .incomplete);
    try std.testing.expect(report.failure.?.cause == error.ForwardFailed);
    try std.testing.expectEqual(0, report.compensated);
    try std.testing.expectEqual(S.plan.len - 1, report.compensationFailures().len);
    for (report.compensationFailures(), 0..) |failure, i| {
        try std.testing.expectEqual(S.plan.len - 2 - i, failure.index);
        if (failure.index == 0) try std.testing.expect(failure.cause == error.ReleaseFailed) else try std.testing.expect(failure.cause == error.RefundFailed);
    }
}

test "saga: concurrent callers share immutable steps, not receipts or failure state" {
    const Runner = struct {
        fn run(p: *SagaProbe) void {
            const report = SagaProbe.Flow.run(p, &SagaProbe.plan) catch unreachable;
            if (p.fail_at == null) std.debug.assert(report.status() == .committed) else std.debug.assert(report.status() == .compensated);
        }
    };
    var first = SagaProbe{ .fail_at = 2 };
    var second = SagaProbe{};
    const thread = try std.Thread.spawn(.{}, Runner.run, .{&first});
    Runner.run(&second);
    thread.join();
    try std.testing.expectEqualSlices(u8, &.{ 0, 1, 2, 101, 100 }, first.trace[0..first.len]);
    try std.testing.expectEqual(SagaProbe.plan.len, second.len);
}

test "saga: failed refund does not prevent releasing a reservation through an actor" {
    const Order = struct {
        node: *Node,
        inventory: Pid,
        receipt: ?i64 = null,
        fn reserve(o: *@This()) !void {
            o.receipt = try CounterSrv.call(o.node, o.inventory, .{ .add = -1 }, 1000);
        }
        fn release(o: *@This()) !void {
            if (o.receipt == null) return error.NoReceipt;
            _ = try CounterSrv.call(o.node, o.inventory, .{ .add = 1 }, 1000);
            o.receipt = null;
        }
        fn charge(_: *@This()) !void {}
        fn refund(_: *@This()) !void {
            return error.RefundPending;
        }
        fn ship(_: *@This()) !void {
            return error.Rejected;
        }
        fn cancel(_: *@This()) !void {
            return error.UnexpectedCancellation;
        }
    };
    const n = try makeTestNode(std.testing.allocator, "saga-order");
    defer n.deinit();
    var order = Order{ .node = n, .inventory = try CounterSrv.start(n, .{ .start = 10 }, .{}) };
    const report = try otp.saga.Saga(Order).run(&order, &.{
        .{ .name = "reserve", .apply = Order.reserve, .compensate = Order.release },
        .{ .name = "charge", .apply = Order.charge, .compensate = Order.refund },
        .{ .name = "ship", .apply = Order.ship, .compensate = Order.cancel },
    });
    try std.testing.expect(report.status() == .incomplete);
    try std.testing.expect(report.failure.?.cause == error.Rejected);
    try std.testing.expectEqual(1, report.compensated);
    try std.testing.expectEqual(1, report.compensationFailures().len);
    try std.testing.expectEqual(1, report.compensationFailures()[0].index);
    try std.testing.expect(report.compensationFailures()[0].cause == error.RefundPending);
    try std.testing.expect(order.receipt == null);
    try std.testing.expectEqual(10, try CounterSrv.call(n, order.inventory, .get, 1000));
}

const JsonUpdate = struct {
    pid: Pid,
    label: []const u8,
    count: u64,
    mode: enum { ready, busy },
    samples: []const i32,
    note: ?[]const u8 = null,
};
const json_update =
    \\{"mode":"ready","label":"ok","pid":"<0.3.99>","count":"9007199254740993","samples":[-2,0,9],"note":"snow \u2603"}
;

test "json: owned input survives overwrite, borrowed strings alias only when unescaped" {
    const a = std.testing.allocator;
    var input = json_update.*;
    const owned = try otp.json.decode(JsonUpdate, a, &input);
    defer owned.deinit();
    {
        const borrowed = try otp.json.decodeBorrowed(JsonUpdate, a, &input);
        defer borrowed.deinit();
        try std.testing.expectEqualDeep(owned.value, borrowed.value);
        const start = @intFromPtr(&input);
        const label = @intFromPtr(borrowed.value.label.ptr);
        try std.testing.expect(label >= start and label < start + input.len);
        try std.testing.expectEqualStrings("snow ☃", borrowed.value.note.?);
    }
    @memset(&input, 0);
    try std.testing.expectEqualStrings("ok", owned.value.label);
    try std.testing.expectEqualStrings("snow ☃", owned.value.note.?);
    try std.testing.expectEqualSlices(i32, &.{ -2, 0, 9 }, owned.value.samples);
}

test "json: external document to EDF and back preserves PID, text and wide integers" {
    const a = std.testing.allocator;
    const doc = try otp.json.decode(JsonUpdate, a, json_update);
    defer doc.deinit();
    try std.testing.expectEqual(Pid{ .node = 3, .id = 99 }, doc.value.pid);
    try std.testing.expectEqual(9007199254740993, doc.value.count);
    const wire = try otp.edf.encode(a, doc.value);
    defer a.free(wire);
    const decoded = try otp.edf.decode(JsonUpdate, a, wire);
    defer otp.edf.deinit(JsonUpdate, a, decoded);
    const text = try otp.json.encode(a, decoded);
    defer a.free(text);
    const external = try std.json.parseFromSlice(std.json.Value, a, text, .{});
    defer external.deinit();
    const fields = external.value.object;
    try std.testing.expectEqualStrings("<0.3.99>", fields.get("pid").?.string);
    try std.testing.expectEqualStrings("9007199254740993", fields.get("count").?.string);
    const again = try otp.json.decodeBorrowed(JsonUpdate, a, text);
    defer again.deinit();
    try std.testing.expectEqualDeep(doc.value, again.value);
}

test "json: numeric boundaries, canonical PID syntax and observer compatibility" {
    const a = std.testing.allocator;
    const nums = [_]i64{ std.math.minInt(i64), -(1 << 53), -(1 << 53) + 1, 0, (1 << 53) - 1, 1 << 53, std.math.maxInt(i64) };
    const text = try otp.json.encode(a, nums);
    defer a.free(text);
    const parsed = try otp.json.decode([nums.len]i64, a, text);
    defer parsed.deinit();
    try std.testing.expectEqualDeep(nums, parsed.value);
    const external = try std.json.parseFromSlice(std.json.Value, a, text, .{});
    defer external.deinit();
    for (external.value.array.items, 0..) |v, i| {
        if (i >= 2 and i <= 4) try std.testing.expect(v == .integer) else try std.testing.expect(v == .string);
    }
    for ([_]Pid{ Pid.zero, .{ .node = std.math.maxInt(u32), .id = std.math.maxInt(u64) } }) |pid| {
        const bytes = try otp.json.encode(a, pid);
        defer a.free(bytes);
        const back = try otp.json.decode(Pid, a, bytes);
        defer back.deinit();
        try std.testing.expectEqual(pid, back.value);
    }
    for ([_][]const u8{ "\"<1.2.3>\"", "\"<0.01.2>\"", "\"<0.1.-1>\"", "\"<0.1.2.3>\"", "\"<0.4294967296.2>\"", "\"<0.1.18446744073709551616>\"", "{}", "[]", "null" }) |bad| {
        if (otp.json.decode(Pid, a, bad)) |unexpected| {
            unexpected.deinit();
            return error.ExpectedInvalidPid;
        } else |_| {}
    }
}

test "json: strict fields, invalid syntax, nonfinite output and document limits" {
    const a = std.testing.allocator;
    const T = struct { value: u8 };
    try std.testing.expectError(error.DuplicateField, otp.json.decode(T, a, "{\"value\":1,\"value\":2}"));
    try std.testing.expectError(error.UnknownField, otp.json.decodeBorrowed(T, a, "{\"extra\":1}"));
    try std.testing.expectError(error.MissingField, otp.json.decode(T, a, "{}"));
    try std.testing.expectError(error.SyntaxError, otp.json.decode(T, a, "{\"value\":1}{}"));
    try std.testing.expectError(error.Overflow, otp.json.decode(u8, a, "256"));
    try std.testing.expectError(error.InvalidJson, otp.json.encode(a, std.math.inf(f64)));
    const buf = try a.alloc(u8, otp.json.max_document_bytes + 1);
    defer a.free(buf);
    @memset(buf, ' ');
    buf[0] = '1';
    const exact = try otp.json.decode(u8, a, buf[0..otp.json.max_document_bytes]);
    defer exact.deinit();
    try std.testing.expectEqual(1, exact.value);
    try std.testing.expectError(error.DocumentTooLarge, otp.json.decode(u8, a, buf));
    try std.testing.expectError(error.DocumentTooLarge, otp.json.decodeBorrowed(u8, a, buf));
    try std.testing.expectError(error.DocumentTooLarge, otp.json.encode(a, buf));
}

fn jsonAllocations(a: std.mem.Allocator) !void {
    const doc = try otp.json.decode(JsonUpdate, a, json_update);
    defer doc.deinit();
    const bytes = try otp.json.encode(a, doc.value);
    defer a.free(bytes);
    const borrowed = try otp.json.decodeBorrowed(JsonUpdate, a, bytes);
    defer borrowed.deinit();
    try std.testing.expectEqualDeep(doc.value, borrowed.value);
}
test "json: clean up every partial allocation" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, jsonAllocations, .{});
}

const starter = @import("new.zig");

test "new: reject traversal, keywords and reserved names before filesystem changes" {
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const io = std.testing.io;
    const long: [65]u8 = @splat('a');
    for ([_][]const u8{ "", ".", "..", "../escape", "dir/file", "a\\b", "/tmp", "a b", "2app", "App", "test", "zig-out", "otpz", "con", "lpt1", "a\x00b", &long }) |bad| {
        try std.testing.expectError(error.InvalidProjectName, starter.generate(tmp.dir, io, bad));
    }
    var iter = tmp.dir.iterate();
    try std.testing.expect(try iter.next(io) == null);
    try starter.generate(tmp.dir, io, long[0..64]);
}

test "new: publish a complete offline starter and preserve existing files and directories" {
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const a = std.testing.allocator;
    const io = std.testing.io;
    try starter.generate(tmp.dir, io, "demo-app");
    const manifest = try tmp.dir.readFileAlloc(io, "demo-app/build.zig.zon", a, .limited(1024));
    defer a.free(manifest);
    try std.testing.expect(std.mem.find(u8, manifest, ".name = .demo_app,") != null);
    try std.testing.expect(std.mem.find(u8, manifest, ".path = \"..\"") != null);
    for ([_][]const u8{ "demo-app/build.zig", "demo-app/src/main.zig", "demo-app/src/pipeline.zig", "demo-app/README.md", "demo-app/.gitignore" }) |path| {
        const data = try tmp.dir.readFileAlloc(io, path, a, .limited(8192));
        defer a.free(data);
        try std.testing.expect(data.len > 0);
    }
    try tmp.dir.writeFile(io, .{ .sub_path = "demo-app/src/main.zig", .data = "custom" });
    try tmp.dir.writeFile(io, .{ .sub_path = "regular", .data = "custom" });
    try tmp.dir.createDir(io, "empty", .default_dir);
    for ([_][]const u8{ "demo-app", "regular", "empty" }) |existing| {
        try std.testing.expectError(error.PathAlreadyExists, starter.generate(tmp.dir, io, existing));
    }
    for ([_][]const u8{ "demo-app/src/main.zig", "regular" }) |path| {
        const data = try tmp.dir.readFileAlloc(io, path, a, .limited(32));
        defer a.free(data);
        try std.testing.expectEqualStrings("custom", data);
    }
    var iter = tmp.dir.iterate();
    var count: usize = 0;
    while (try iter.next(io)) |_| count += 1;
    try std.testing.expectEqual(3, count);
}

test "new: concurrent attempts publish exactly one starter" {
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const Attempt = struct {
        dir: std.Io.Dir,
        result: anyerror!void = undefined,
        fn run(self: *@This()) void {
            self.result = starter.generate(self.dir, std.testing.io, "shared");
        }
    };
    var left = Attempt{ .dir = tmp.dir };
    var right = Attempt{ .dir = tmp.dir };
    const t = try std.Thread.spawn(.{}, Attempt.run, .{&left});
    right.run();
    t.join();
    if (left.result) |_| {
        try std.testing.expectError(error.PathAlreadyExists, right.result);
    } else |err| {
        try std.testing.expect(err == error.PathAlreadyExists);
        try right.result;
    }
    var iter = tmp.dir.iterate();
    try std.testing.expectEqualStrings("shared", (try iter.next(std.testing.io)).?.name);
    try std.testing.expect(try iter.next(std.testing.io) == null);
}

const ProfileReply = struct {
    pub const State = [8192]u8;
    pub const Request = struct { len: u16, byte: u8, delay: u32 = 0 };
    pub const Reply = []const u8;
    pub fn init(_: std.mem.Allocator, _: void) !State {
        return @splat(0);
    }
    pub fn handle_call(s: *State, ctx: *gen_server.Context, _: Pid, _: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        if (req.delay != 0) runtime.sleep(ctx.node, req.delay);
        const data = s[0..req.len];
        @memset(data, req.byte);
        return .{ .reply = data };
    }
};
const ProfileSrv = gen_server.Server(ProfileReply);

test "runtime: local reply scratch boundary, retained decoded values and late replies" {
    const n = try makeTestNode(std.testing.allocator, "reply-boundaries");
    defer n.deinit();
    const p = try ProfileSrv.start(n, {}, .{ .name = "svc" });
    const held = try ProfileSrv.call(n, p, .{ .len = 58, .byte = 13 }, 1000);
    defer n.alloc.free(held);
    try std.testing.expectEqual(64, try otp.edf.encodedSize(held));
    for ([_]u16{ 0, 1, 57, 58, 59, 256, 8192 }) |len| {
        const bytes = try ProfileSrv.call(n, p, .{ .len = len, .byte = 42 }, 1000);
        defer n.alloc.free(bytes);
        try std.testing.expectEqual(len, bytes.len);
        try std.testing.expect(std.mem.allEqual(u8, bytes, 42));
    }
    try std.testing.expectError(error.Timeout, ProfileSrv.call(n, p, .{ .len = 12, .byte = 1, .delay = 25 }, 1));
    var req = try otp.rpc.request(n, n.id, "svc", ProfileReply.Request{ .len = 9, .byte = 3 }, []const u8, 2000);
    defer req.deinit();
    const reply = try req.collect(n.alloc);
    defer n.alloc.free(reply);
    try std.testing.expectEqual(9, reply.len);
    try std.testing.expect(std.mem.allEqual(u8, reply, 3));
    try std.testing.expect(std.mem.allEqual(u8, held, 13));
    try std.testing.expectEqual(0, (try otp.testing.snapshot(n, p)).pending_calls);
}

test "runtime: concurrent external callers retain independent reply storage" {
    const Caller = struct {
        node: *Node,
        pid: Pid,
        byte: u8,
        result: anyerror!void = undefined,
        fn run(self: *@This()) void {
            self.result = self.check();
        }
        fn check(self: *@This()) !void {
            for (0..128) |i| {
                const len: u16 = if (i % 2 == 0) 58 else 59;
                const bytes = try ProfileSrv.call(self.node, self.pid, .{ .len = len, .byte = self.byte }, 2000);
                defer self.node.alloc.free(bytes);
                try std.testing.expectEqual(len, bytes.len);
                try std.testing.expect(std.mem.allEqual(u8, bytes, self.byte));
            }
        }
    };
    const n = try makeTestNode(std.testing.allocator, "reply-concurrency");
    defer n.deinit();
    const p = try ProfileSrv.start(n, {}, .{});
    var callers: [4]Caller = undefined;
    var threads: [4]std.Thread = undefined;
    var started: usize = 0;
    {
        defer for (threads[0..started]) |thread| thread.join();
        for (&callers, &threads, 1..) |*caller, *thread, i| {
            caller.* = .{ .node = n, .pid = p, .byte = @intCast(i) };
            thread.* = try std.Thread.spawn(.{}, Caller.run, .{caller});
            started += 1;
        }
    }
    for (callers) |caller| try caller.result;
    try std.testing.expectEqual(0, (try otp.testing.snapshot(n, p)).pending_calls);
}
