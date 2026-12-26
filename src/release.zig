//! Dependency-ordered local releases over typed behaviour state. The caller
//! supplies the application graph and actor membership, not native code.
const std = @import("std");
const application = @import("application.zig");
const hotload = @import("hotload.zig");
const runtime = @import("runtime.zig");
const Pid = @import("types.zig").Pid;

pub const Direction = enum { upgrade, downgrade };
pub const Step = struct {
    app: application.App,
    targets: []const Pid,
    from: u64,
    to: u64,
    upgrade_extra: []const u8 = "",
    downgrade_extra: []const u8 = "",

    fn migration(self: *const Step, direction: Direction) runtime.Migration {
        return switch (direction) {
            .upgrade => .{ .from = self.from, .to = self.to, .extra = self.upgrade_extra },
            .downgrade => .{ .from = self.to, .to = self.from, .extra = self.downgrade_extra },
        };
    }
};

/// Validate the manifest without contacting a node. Free the returned step
/// indices with `alloc.free`. Actor liveness and versions are checked at apply.
pub fn plan(alloc: std.mem.Allocator, steps: []const Step, direction: Direction) ![]usize {
    // The shared dependency walk is recursive; keep it off actor stacks.
    if (runtime.inScheduler()) return error.WouldBlock;
    if (steps.len == 0 or steps.len > hotload.max_change_targets) return error.InvalidBatch;
    const apps = try alloc.alloc(application.App, steps.len);
    defer alloc.free(apps);
    var seen: [hotload.max_change_targets]Pid = undefined;
    var count: usize = 0;
    for (steps, apps) |*step, *app| {
        if (step.targets.len == 0 or step.targets.len > seen.len - count) return error.InvalidBatch;
        if (step.from == 0 or step.to == 0 or step.from == step.to) return error.InvalidVersion;
        for (step.targets) |pid| {
            for (seen[0..count]) |prior| if (prior.eql(pid)) return error.DuplicateTarget;
            seen[count] = pid;
            count += 1;
        }
        app.* = step.app;
    }
    const indices = try application.releaseOrder(alloc, apps);
    if (direction == .downgrade) std.mem.reverse(usize, indices);
    return indices;
}

/// Borrow the manifest through return. Re-plan every time so a stale preview
/// cannot bypass graph validation. All groups commit in one scheduler turn.
pub fn apply(node: *runtime.Node, steps: []const Step, direction: Direction) !void {
    const indices = try plan(node.alloc, steps, direction);
    defer node.alloc.free(indices);
    const groups = try node.alloc.alloc(hotload.ChangeGroup, indices.len);
    defer node.alloc.free(groups);
    for (indices, groups) |idx, *group| {
        const step = &steps[idx];
        group.* = .{ .ids = step.targets, .change = step.migration(direction) };
    }
    try hotload.changeGroups(node, groups);
}
