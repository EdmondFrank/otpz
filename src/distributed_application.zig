//! Single-coordinator application placement. No election or lease expiry.
//! All lifecycle changes for a managed app must go through the same Placement.
const std = @import("std");
const runtime = @import("runtime.zig");
const app = @import("application.zig");
const server = @import("gen_server.zig");
const rpc = @import("rpc.zig");
const Node = runtime.Node;
const service = "$otpz_applications_v1";

pub const Host = struct {
    id: u32,
    incarnation: u64,

    pub fn of(node: *Node) Host {
        return .{ .id = node.id, .incarnation = node.incarnation };
    }
    fn matches(self: Host, node: *Node) bool {
        if (node.id == self.id) return self.incarnation == node.incarnation;
        const peer = node.dist.session(self.id) orelse return false;
        return peer.incarnation == self.incarnation;
    }
};

pub const Config = struct {
    coordinator: Host,
    /// Definitions and hook contexts are borrowed for the node's lifetime.
    applications: []const app.App,
    /// Required for nontrivial workloads: confirm workers and external writes
    /// have drained. A dead top supervisor alone cannot establish this.
    quiescent: ?*const fn (*Node, []const u8) bool = null,
    shutdown_ms: u32 = 5000,
    allow_unencrypted_control: bool = false,
};

const Record = struct {
    epoch: u64 = 0,
    top: ?runtime.Pid = null,
    status: Status = .stopped,
};
const Status = enum { running, stopped, denied, stale, unknown, uncertain };
const Command = struct {
    name: []const u8,
    incarnation: u64,
    epoch: u64,
    action: enum { start, stop },
};
const Agent = struct {
    pub const State = struct { config: Config, records: []Record };
    pub const Args = State;
    pub const Request = Command;
    pub const Reply = Status;

    pub fn init(_: std.mem.Allocator, args: Args) !State {
        return args;
    }
    pub fn deinit(state: *State, alloc: std.mem.Allocator) void {
        alloc.free(state.records);
    }

    pub fn handle_call(state: *State, ctx: *server.Context, from: runtime.Pid, _: runtime.Ref, cmd: Command) !server.CallAction(Status) {
        return .{ .reply = execute(state, ctx.node, from, cmd) };
    }
    fn execute(state: *State, node: *Node, from: runtime.Pid, cmd: Command) Status {
        const config = state.config;
        if (from.node != config.coordinator.id or !config.coordinator.matches(node)) return .denied;
        if (from.node != node.id and node.options.distribution.tls == null and !config.allow_unencrypted_control) return .denied;
        if (cmd.incarnation != node.incarnation or cmd.epoch == 0) return .stale;
        for (config.applications, state.records) |definition, *record| {
            if (!std.mem.eql(u8, definition.name, cmd.name)) continue;
            if (cmd.epoch < record.epoch) return .stale;
            if (cmd.epoch == record.epoch) {
                if (cmd.action == .start and record.status == .running) {
                    if (!node.isAlive(record.top.?)) return .uncertain;
                    return .running;
                }
                if (cmd.action == .stop and record.status == .stopped) return .stopped;
                return .stale;
            }
            // Record the generation before any yielding operation. A stop is
            // also a tombstone for an earlier, possibly delayed start.
            record.epoch = cmd.epoch;
            const info = app.info(node, cmd.name);
            if (cmd.action == .start) {
                if (record.status != .stopped or (info != null and info.?.state != .loaded)) return .uncertain;
                record.status = .uncertain;
                app.start(node, definition) catch return .uncertain;
                const started = app.info(node, cmd.name) orelse return .uncertain;
                const top = started.top orelse return .uncertain;
                if (started.state != .running or !node.isAlive(top)) return .uncertain;
                record.* = .{ .epoch = cmd.epoch, .status = .running, .top = top };
                return .running;
            }
            if (info) |current| {
                if (current.state != .loaded) {
                    const top = record.top orelse return .uncertain;
                    if (current.state != .running or current.top == null or !current.top.?.eql(top)) return .uncertain;
                    app.stop(node, cmd.name, config.shutdown_ms) catch return .uncertain;
                }
            }
            if (record.top) |top| if (node.isAlive(top)) return .uncertain;
            if (app.isRunning(node, cmd.name)) return .uncertain;
            if (config.quiescent) |check| if (!check(node, cmd.name)) return .uncertain;
            record.* = .{ .epoch = cmd.epoch };
            return .stopped;
        }
        return .unknown;
    }
};

/// Install one fixed allowlist on a candidate node. No executable code or
/// application definition is ever supplied by a remote caller.
pub fn install(node: *Node, config: Config) !runtime.Pid {
    if (config.shutdown_ms == 0 or config.coordinator.incarnation == 0) return error.InvalidConfig;
    for (config.applications, 0..) |def, i| {
        if (def.name.len == 0 or def.name.len > 128 or def.included.len != 0) return error.InvalidConfig;
        if (config.quiescent == null and (def.spec.children.len != 0 or def.hooks.start != null or def.phases.len != 0)) return error.QuiescenceRequired;
        for (config.applications[0..i]) |prev| if (std.mem.eql(u8, prev.name, def.name)) return error.DuplicateApplication;
    }
    // Never reset the epoch journal under the same node incarnation.
    if (node.application_agent_installed.swap(true, .acq_rel)) return error.AlreadyInstalled;
    errdefer node.application_agent_installed.store(false, .release);
    const records = try node.alloc.alloc(Record, config.applications.len);
    errdefer node.alloc.free(records);
    @memset(records, .{});
    return server.Server(Agent).start(node, .{ .config = config, .records = records }, .{ .name = service, .stack_bytes = 256 * 1024 });
}

pub const Grant = struct { host: Host, epoch: u64 };
/// Return success only after preventing this exact owner from executing,
/// including any delayed start. A timeout or a missing session is not proof.
pub const Fence = struct {
    context: *anyopaque,
    confirm: *const fn (*anyopaque, []const u8, Grant) anyerror!void,
};

pub const Placement = struct {
    coordinator: *Node,
    name: []const u8,
    timeout_ms: u32 = 10000,
    epoch: u64 = 0,
    owner: ?Grant = null,
    uncertain: bool = false,
    revision: u64 = 0,
    busy: std.atomic.Value(bool) = .init(false),

    fn enter(self: *Placement) !void {
        if (self.timeout_ms == 0 or self.name.len == 0 or self.name.len > 128) return error.InvalidConfig;
        if (self.busy.swap(true, .acq_rel)) return error.Busy;
        errdefer self.busy.store(false, .release);
        // Reject a second coordinator handle, including stale copies. Only
        // reserve the revision under the mutex; RPC may yield the fiber.
        const n = self.coordinator;
        n.placement_mu.lockUncancelable(n.io);
        defer n.placement_mu.unlock(n.io);
        if (n.placement_revisions.getPtr(self.name)) |current| {
            if (current.* != self.revision) return error.StaleGeneration;
            if (current.* == std.math.maxInt(u64)) return error.EpochExhausted;
            current.* += 1;
            self.revision = current.*;
        } else {
            if (self.revision != 0) return error.StaleGeneration;
            const key = try n.alloc.dupe(u8, self.name);
            errdefer n.alloc.free(key);
            try n.placement_revisions.put(n.alloc, key, 1);
            self.revision = 1;
        }
    }
    fn next(self: *Placement) !u64 {
        if (self.epoch == std.math.maxInt(u64)) return error.EpochExhausted;
        self.epoch += 1;
        return self.epoch;
    }
    fn send(self: *Placement, host: Host, cmd: Command) !Status {
        if (!host.matches(self.coordinator)) return error.Unreachable;
        const result = try rpc.call(self.coordinator, host.id, service, cmd, Status, self.timeout_ms, self.coordinator.alloc);
        return switch (result) {
            .denied => error.Unauthorized,
            .unknown => error.UnknownApplication,
            .stale => error.StaleGeneration,
            .uncertain => error.Unconfirmed,
            else => result,
        };
    }
    fn acquire(self: *Placement, host: Host) !void {
        if (self.owner != null) return error.AlreadyAssigned;
        if (!host.matches(self.coordinator)) return error.Unreachable;
        const epoch = try self.next();
        // Even an RPC timeout can mean the start happened. Keep the claim
        // until a later stop acknowledgement or an authoritative fence.
        self.owner = .{ .host = host, .epoch = epoch };
        self.uncertain = true;
        const status = self.send(host, .{ .name = self.name, .incarnation = host.incarnation, .epoch = epoch, .action = .start }) catch |err| {
            if (err == error.Unauthorized or err == error.UnknownApplication) {
                self.owner = null;
                self.uncertain = false;
            }
            return err;
        };
        if (status != .running) return error.Unconfirmed;
        self.uncertain = false;
    }
    fn release(self: *Placement) !void {
        const grant = self.owner orelse return error.NotAssigned;
        const epoch = try self.next();
        self.uncertain = true;
        const status = try self.send(grant.host, .{ .name = self.name, .incarnation = grant.host.incarnation, .epoch = epoch, .action = .stop });
        if (status != .stopped) return error.Unconfirmed;
        self.owner = null;
        self.uncertain = false;
    }
    pub fn start(self: *Placement, host: Host) !void {
        try self.enter();
        defer self.busy.store(false, .release);
        try self.acquire(host);
    }
    pub fn stop(self: *Placement) !void {
        try self.enter();
        defer self.busy.store(false, .release);
        try self.release();
    }
    pub fn takeover(self: *Placement, destination: Host) !void {
        try self.enter();
        defer self.busy.store(false, .release);
        const old = self.owner orelse return error.NotAssigned;
        if (old.host.id == destination.id) return error.SameOwner;
        if (!destination.matches(self.coordinator)) return error.Unreachable;
        try self.release();
        try self.acquire(destination);
    }
    pub fn failover(self: *Placement, expected: Grant, destination: Host, fence: Fence) !void {
        try self.enter();
        defer self.busy.store(false, .release);
        const old = self.owner orelse return error.NotAssigned;
        if (!std.meta.eql(old, expected)) return error.StaleGeneration;
        if (std.meta.eql(old.host, destination)) return error.SameOwner;
        if (!destination.matches(self.coordinator)) return error.Unreachable;
        try fence.confirm(fence.context, self.name, old);
        self.owner = null;
        self.uncertain = false;
        try self.acquire(destination);
    }
};
