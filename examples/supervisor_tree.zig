//! Supervisor tree example.
//!
//!   root (one_for_one)
//!   ├── top_worker   (gen_server counter)
//!   └── sub_sup      (rest_for_one)
//!       ├── inner_a  (gen_server counter)
//!       └── inner_b  (gen_server counter)
//!
//! plus a separate one_for_one supervisor ("pool_sup") with dynamic children
//! addressed by id (startDynamicChild / terminateChildById / restartChild /
//! deleteChild). Shows which_children / count_children, strategy-specific
//! restarts and by-id dynamic child management.
const std = @import("std");
const otp = @import("otpz");
const gen_server = otp.gen_server;
const supervisor = otp.supervisor;
const Node = otp.Node;
const Pid = otp.Pid;
const ExitReason = otp.ExitReason;

const Worker = struct {
    pub const State = struct { n: i64 = 0 };
    pub const Args = struct { start: i64 = 0 };
    pub const Request = union(enum) { add: i64, get, crash };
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
};
const WorkerSrv = gen_server.Server(Worker);

fn sleepMs(io: std.Io, ms: u64) void {
    std.Io.sleep(io, .fromMilliseconds(@intCast(ms)), .awake) catch {};
}

fn waitDead(node: *Node, pid: Pid) void {
    var i: usize = 0;
    while (node.isAlive(pid) and i < 2000) : (i += 1) sleepMs(node.io, 1);
}

fn freeInfos(alloc: std.mem.Allocator, infos: []supervisor.ChildInfo) void {
    for (infos) |ci| alloc.free(ci.id);
    alloc.free(infos);
}

fn childPid(alloc: std.mem.Allocator, sup: Pid, id: []const u8) ?Pid {
    const infos = supervisor.whichChildren(sup, alloc, 1000) catch return null;
    defer freeInfos(alloc, infos);
    for (infos) |ci| {
        if (std.mem.eql(u8, ci.id, id)) return ci.pid;
    }
    return null;
}

fn waitNewChild(node: *Node, alloc: std.mem.Allocator, sup: Pid, id: []const u8, old: Pid) !Pid {
    var i: usize = 0;
    while (i < 2000) : (i += 1) {
        if (childPid(alloc, sup, id)) |p| {
            if (!p.eql(old)) return p;
        }
        sleepMs(node.io, 1);
    }
    return error.TimeoutWaitingForChild;
}

pub fn main(init: std.process.Init) !void {
    var gpa_state: std.heap.SafeAllocator = .init(init.gpa, .{});
    defer {
        _ = gpa_state.deinit();
    }
    const alloc = gpa_state.allocator();
    const io = init.io;

    const node = try Node.init(alloc, io, "tree@127.0.0.1", .{ .log_sink = .none });
    defer node.deinit();

    // ---- inner sub-supervisor: rest_for_one over two workers --------------
    const a_ga = Worker.Args{ .start = 10 };
    var ga = supervisor.ChildSpec.worker(Worker, &a_ga);
    ga.id = "inner_a";
    const a_gb = Worker.Args{ .start = 20 };
    var gb = supervisor.ChildSpec.worker(Worker, &a_gb);
    gb.id = "inner_b";
    const inner_children = [_]supervisor.ChildSpec{ ga, gb };
    var inner_spec = supervisor.Spec{
        .strategy = .rest_for_one,
        .max_restarts = 5,
        .max_seconds = 5,
        .children = &inner_children,
    };

    // ---- root: one_for_one over a worker and the sub-supervisor ----------
    const a_top = Worker.Args{ .start = 1 };
    var top_c = supervisor.ChildSpec.worker(Worker, &a_top);
    top_c.id = "top_worker";
    var sub = supervisor.ChildSpec.supervisor(&inner_spec);
    sub.id = "sub_sup";
    const root_children = [_]supervisor.ChildSpec{ top_c, sub };
    const root_spec = supervisor.Spec{
        .strategy = .one_for_one,
        .max_restarts = 5,
        .max_seconds = 5,
        .children = &root_children,
    };
    const root = try supervisor.Sup.start(node, root_spec, .{ .name = "root" });

    const root_counts = try supervisor.countChildren(root, 1000);
    std.debug.print("root: specs={d} active={d} supervisors={d} workers={d}\n", .{
        root_counts.specs, root_counts.active, root_counts.supervisors, root_counts.workers,
    });

    const root_infos = try supervisor.whichChildren(root, alloc, 1000);
    defer freeInfos(alloc, root_infos);

    var top_worker: Pid = Pid.zero;
    var sub_sup: Pid = Pid.zero;
    std.debug.print("root children:", .{});
    for (root_infos) |ci| {
        std.debug.print(" {s}={?}", .{ ci.id, ci.pid });
        if (std.mem.eql(u8, ci.id, "top_worker")) top_worker = ci.pid.?;
        if (std.mem.eql(u8, ci.id, "sub_sup")) sub_sup = ci.pid.?;
    }
    std.debug.print("\n", .{});

    // Crash inner_a: rest_for_one restarts inner_a and inner_b, not top_worker.
    const inner_infos = try supervisor.whichChildren(sub_sup, alloc, 1000);
    defer freeInfos(alloc, inner_infos);
    const inner_a = childPid(alloc, sub_sup, "inner_a").?;
    const inner_b = childPid(alloc, sub_sup, "inner_b").?;
    const crash_req: Worker.Request = .crash;
    _ = WorkerSrv.call(node, inner_a, crash_req, 1000) catch {};
    waitDead(node, inner_a);
    waitDead(node, inner_b);
    const inner_a2 = try waitNewChild(node, alloc, sub_sup, "inner_a", inner_a);
    const inner_b2 = try waitNewChild(node, alloc, sub_sup, "inner_b", inner_b);
    const get_req: Worker.Request = .get;
    std.debug.print("rest_for_one: inner_a {}->{} value={d}, inner_b {}->{} value={d}\n", .{
        inner_a, inner_a2, try WorkerSrv.call(node, inner_a2, get_req, 1000),
        inner_b, inner_b2, try WorkerSrv.call(node, inner_b2, get_req, 1000),
    });
    std.debug.print("top_worker survived: {} value={d}\n", .{
        node.isAlive(top_worker), try WorkerSrv.call(node, top_worker, get_req, 1000),
    });

    // Crash the sub-supervisor: root restarts it and its whole subtree.
    node.stop(sub_sup, ExitReason.crash("sub supervisor down"));
    waitDead(node, sub_sup);
    const sub_sup2 = try waitNewChild(node, alloc, root, "sub_sup", sub_sup);
    const inner_a3 = childPid(alloc, sub_sup2, "inner_a") orelse return error.MissingChild;
    std.debug.print("nested restart: sub_sup {}->{}, fresh inner_a={d}\n", .{
        sub_sup, sub_sup2, try WorkerSrv.call(node, inner_a3, get_req, 1000),
    });

    // ---- dynamic children addressed by id ---------------------------------
    const pool_children = [_]supervisor.ChildSpec{};
    const pool_spec = supervisor.Spec{
        .strategy = .one_for_one,
        .max_restarts = 5,
        .max_seconds = 5,
        .children = &pool_children,
    };
    const pool = try supervisor.Sup.start(node, pool_spec, .{ .name = "pool_sup" });

    var a_pool1 = Worker.Args{ .start = 100 };
    var pool_s1 = supervisor.ChildSpec.worker(Worker, &a_pool1);
    pool_s1.id = "pool_a";
    const d1 = try supervisor.startDynamicChild(node, pool, pool_s1, 1000);
    var a_pool2 = Worker.Args{ .start = 200 };
    var pool_s2 = supervisor.ChildSpec.worker(Worker, &a_pool2);
    pool_s2.id = "pool_b";
    pool_s2.shutdown_ms = 100;
    const d2 = try supervisor.startDynamicChild(node, pool, pool_s2, 1000);
    const pool_counts = try supervisor.countChildren(pool, 1000);
    std.debug.print("pool: {d} dynamic children active (pool_a={}, pool_b={}, value={d})\n", .{
        pool_counts.active, d1, d2, try WorkerSrv.call(node, d1, get_req, 1000),
    });

    // Crashing a dynamic child restarts it in place under the same id.
    _ = WorkerSrv.call(node, d1, crash_req, 1000) catch {};
    waitDead(node, d1);
    const d1_new = try waitNewChild(node, alloc, pool, "pool_a", d1);
    std.debug.print("pool restart: pool_a {}->{}\n", .{ d1, d1_new });

    // terminateChildById keeps the slot paused; restartChild reuses its spec.
    try supervisor.terminateChildById(node, pool, "pool_b", 1000);
    const d2_new = try supervisor.restartChild(node, pool, "pool_b", 1000);
    std.debug.print("pool restartChild: pool_b {}->{} value={d}\n", .{
        d2, d2_new, try WorkerSrv.call(node, d2_new, get_req, 1000),
    });

    // deleteChild removes an inactive slot for good.
    try supervisor.terminateChildById(node, pool, "pool_b", 1000);
    try supervisor.deleteChild(node, pool, "pool_b", 1000);
    const pool_counts2 = try supervisor.countChildren(pool, 1000);
    std.debug.print("pool after deleteChild: active={d} specs={d}\n", .{
        pool_counts2.active, pool_counts2.specs,
    });

    node.stop(pool, ExitReason.shutdown);
    waitDead(node, pool);
    node.stop(root, ExitReason.shutdown);
    waitDead(node, root);
    std.debug.print("shutdown complete: root alive={} pool alive={}\n", .{
        node.isAlive(root), node.isAlive(pool),
    });
}
