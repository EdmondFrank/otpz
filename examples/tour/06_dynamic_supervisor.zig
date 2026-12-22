//! Tour 06 — dynamic supervisors.
//!
//! A `one_for_one` supervisor starts empty; workers are added on demand with
//! `startDynamicChild`, addressed by id, and removed with
//! `terminateChildById`/`deleteChild`. A crashed permanent child is restarted
//! under the same id with fresh state, and `restartChild` brings a paused slot
//! back without deleting it. A second supervisor uses
//! `auto_shutdown = .any_significant`: terminating its significant child takes
//! the whole supervisor down with reason `shutdown`.
const std = @import("std");
const otp = @import("otpz");
const gen_server = otp.gen_server;
const supervisor = otp.supervisor;
const Node = otp.Node;
const Pid = otp.Pid;
const ExitReason = otp.ExitReason;

const Job = struct {
    pub const State = struct { id: u32, jobs: u32 = 0 };
    pub const Args = struct { id: u32 };
    pub const Request = union(enum) { run: u32, status, crash };
    pub const Reply = struct { id: u32, jobs: u32 };

    pub fn init(alloc: std.mem.Allocator, args: Args) !State {
        _ = alloc;
        return .{ .id = args.id };
    }

    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, req: Request) !gen_server.CallAction(Reply) {
        _ = ctx;
        _ = from;
        _ = ref;
        switch (req) {
            .run => |n| {
                state.jobs += n;
                return .{ .reply = .{ .id = state.id, .jobs = state.jobs } };
            },
            .status => return .{ .reply = .{ .id = state.id, .jobs = state.jobs } },
            .crash => return error.Boom,
        }
    }
};
const JobSrv = gen_server.Server(Job);

const Watcher = struct {
    pub const State = struct {
        downs: u32 = 0,
        from: Pid = Pid.zero,
        kind: ExitReason.Kind = .normal,
    };
    pub const Request = union(enum) { report };
    pub const Reply = struct { downs: u32, from: Pid, kind: ExitReason.Kind };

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
            .report => return .{ .reply = .{ .downs = state.downs, .from = state.from, .kind = state.kind } },
        }
    }

    pub fn handle_down(state: *State, ctx: *gen_server.Context, from: Pid, ref: otp.Ref, reason: ExitReason) !gen_server.CastAction {
        _ = ctx;
        _ = ref;
        state.downs += 1;
        state.from = from;
        state.kind = reason.kind;
        return .ok;
    }
};
const WatcherSrv = gen_server.Server(Watcher);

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

fn waitChildPid(node: *Node, alloc: std.mem.Allocator, sup: Pid, id: []const u8, old: ?Pid, timeout_ms: u64) !Pid {
    var waited: u64 = 0;
    while (waited <= timeout_ms) : (waited += 5) {
        if (childPid(alloc, sup, id)) |proc| {
            if (old == null or !proc.eql(old.?)) return proc;
        }
        sleepMs(node.io, 5);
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

    const node = try Node.init(alloc, io, "tour06@127.0.0.1:49506", .{
        .log_level = .info,
        .log_sink = .stderr,
    });
    defer node.deinit();

    // ---- a pool supervisor that starts with no children -------------------
    const no_children = [_]supervisor.ChildSpec{};
    const pool_spec = supervisor.Spec{
        .strategy = .one_for_one,
        .max_restarts = 5,
        .max_seconds = 5,
        .children = &no_children,
    };
    const pool = try supervisor.Sup.start(node, pool_spec, .{ .name = "pool" });
    node.log.info("pool supervisor {f} started (one_for_one, empty)", .{pool});

    var a1 = Job.Args{ .id = 1 };
    var s1 = supervisor.ChildSpec.worker(Job, &a1);
    s1.id = "job-1";
    s1.shutdown_ms = 100;
    const j1 = try supervisor.startDynamicChild(node, pool, s1, 1000);

    var a2 = Job.Args{ .id = 2 };
    var s2 = supervisor.ChildSpec.worker(Job, &a2);
    s2.id = "job-2";
    const j2 = try supervisor.startDynamicChild(node, pool, s2, 1000);

    const run1: Job.Request = .{ .run = 3 };
    const r1 = try JobSrv.call(node, j1, run1, 1000);
    const run2: Job.Request = .{ .run = 5 };
    const r2 = try JobSrv.call(node, j2, run2, 1000);
    node.log.info("job-1 handled {d}, job-2 handled {d}", .{ r1.jobs, r2.jobs });

    const infos = try supervisor.whichChildren(pool, alloc, 1000);
    defer freeInfos(alloc, infos);
    for (infos) |ci| {
        const cpid = ci.pid orelse continue;
        const cst = try JobSrv.call(node, cpid, Job.Request.status, 1000);
        node.log.info("child {s}: pid={f} dynamic={} shutdown_ms={d}, jobs={d}", .{
            ci.id, cpid, ci.dynamic, ci.shutdown_ms, cst.jobs,
        });
    }
    const counts = try supervisor.countChildren(pool, 1000);
    node.log.info("pool: specs={d} active={d}", .{ counts.specs, counts.active });

    // Ids are unique: adding another "job-1" is rejected.
    if (supervisor.startDynamicChild(node, pool, s1, 1000)) |_| {
        return error.DuplicateAccepted;
    } else |err| {
        node.log.info("duplicate id rejected: {s}", .{@errorName(err)});
    }

    // A permanent child that crashes is restarted in place under its id.
    const crash_req: Job.Request = .crash;
    _ = JobSrv.call(node, j1, crash_req, 1000) catch {};
    waitDead(node, j1);
    const j1b = try waitChildPid(node, alloc, pool, "job-1", j1, 2000);
    const st = try JobSrv.call(node, j1b, Job.Request.status, 1000);
    node.log.info("job-1 crashed and restarted as {f}: jobs={d} (state reset)", .{ j1b, st.jobs });

    // Terminate by id keeps the slot paused; restartChild reuses its spec.
    try supervisor.terminateChildById(node, pool, "job-2", 1000);
    node.log.info("job-2 terminated by id: alive={}", .{node.isAlive(j2)});
    const j2b = try supervisor.restartChild(node, pool, "job-2", 1000);
    const run2b: Job.Request = .{ .run = 1 };
    const r2b = try JobSrv.call(node, j2b, run2b, 1000);
    node.log.info("job-2 restarted as {f}: jobs={d}", .{ j2b, r2b.jobs });

    // deleteChild only accepts an inactive slot.
    if (supervisor.deleteChild(node, pool, "job-2", 1000)) |_| {
        return error.DeleteRunningAccepted;
    } else |err| {
        node.log.info("delete of running child rejected: {s}", .{@errorName(err)});
    }
    try supervisor.terminateChildById(node, pool, "job-2", 1000);
    try supervisor.deleteChild(node, pool, "job-2", 1000);
    const counts2 = try supervisor.countChildren(pool, 1000);
    node.log.info("after deleteChild: specs={d} active={d}", .{ counts2.specs, counts2.active });

    // ---- auto_shutdown: terminating the significant child stops the sup ---
    const watcher = try WatcherSrv.start(node, {}, .{ .name = "watch" });
    var sa = Job.Args{ .id = 10 };
    var sig = supervisor.ChildSpec.worker(Job, &sa);
    sig.id = "lock";
    sig.significant = true;
    var oa = Job.Args{ .id = 11 };
    var other = supervisor.ChildSpec.worker(Job, &oa);
    other.id = "helper";
    const auto_children = [_]supervisor.ChildSpec{ sig, other };
    const auto_spec = supervisor.Spec{
        .strategy = .one_for_one,
        .auto_shutdown = .any_significant,
        .children = &auto_children,
    };
    const auto_sup = try supervisor.Sup.start(node, auto_spec, .{ .name = "auto_sup" });
    _ = node.monitor(watcher, auto_sup);
    const lock = try waitChildPid(node, alloc, auto_sup, "lock", null, 2000);
    const helper = try waitChildPid(node, alloc, auto_sup, "helper", null, 2000);
    node.log.info("auto supervisor started: lock={f} (significant), helper={f}", .{ lock, helper });

    try supervisor.terminateChildById(node, auto_sup, "lock", 1000);
    waitDead(node, auto_sup);
    waitDead(node, helper);

    const report_req: Watcher.Request = .report;
    var downs: u32 = 0;
    var tries: usize = 0;
    while (downs == 0 and tries < 2000) : (tries += 1) {
        sleepMs(io, 1);
        const rep = try WatcherSrv.call(node, watcher, report_req, 1000);
        downs = rep.downs;
        if (downs > 0) {
            node.log.info("auto_shutdown fired: supervisor alive={}, helper alive={}, reason={s}", .{
                node.isAlive(auto_sup), node.isAlive(helper), @tagName(rep.kind),
            });
        }
    }
    if (downs == 0) return error.NoDownReport;

    node.stop(watcher, ExitReason.shutdown);
    waitDead(node, watcher);
    node.stop(pool, ExitReason.shutdown);
    waitDead(node, pool);
    node.log.info("tour 06 done", .{});
}
