const std = @import("std");
const otp = @import("otpz");
const runtime = otp.runtime;
const gen_server = otp.gen_server;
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
        pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: void) !gen_server.CallAction(u32) {
            _ = state;
            _ = ctx;
            _ = from;
            _ = ref;
            _ = req;
            sleepMs(200);
            return .{ .reply = 1 };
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


// ---------------------------------------------------------------------------
// Application tests
// ---------------------------------------------------------------------------

const application = otp.application;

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
    defer {
        for (apps) |ai| {
            ta.free(ai.name);
            ta.free(ai.description);
            ta.free(ai.version);
        }
        ta.free(apps);
    }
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

