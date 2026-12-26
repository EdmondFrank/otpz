//! Ordered, stateful handlers in one gen_server. Only local calls can change
//! the handler set; function pointers never cross the message boundary.
const std = @import("std");
const runtime = @import("runtime.zig");
const gs = @import("gen_server.zig");
const types = @import("types.zig");
const Allocator = std.mem.Allocator;
const Pid = runtime.Pid;

pub const Action = enum { keep, remove };
pub const Reason = enum { removed, failed, owner_down, shutdown };
pub const Notice = struct { id: u32, reason: Reason, restarted: bool };
pub const Stats = struct { active: u32 = 0, events: u64 = 0, failures: u64 = 0, restarts: u64 = 0 };

pub fn Manager(comptime E: type) type {
    return struct {
        const Self = @This();
        pub const EventMsg = E;
        pub const Msg = E;
        pub const Handler = struct {
            id: u32,
            create: *const fn (Allocator) anyerror!*anyopaque,
            dispatch: *const fn (*anyopaque, E) anyerror!Action,
            destroy: *const fn (*anyopaque, Allocator, Reason) void,
        };
        pub fn handler(comptime Impl: type, id: u32) Handler {
            const Adapter = struct {
                // A real allocation even for void/empty handler state.
                const Box = struct { state: Impl.State, marker: u8 = 0 };
                fn create(a: Allocator) anyerror!*anyopaque {
                    const state = try a.create(Box);
                    errdefer a.destroy(state);
                    state.* = .{ .state = try Impl.init(a) };
                    return @ptrCast(state);
                }
                fn dispatch(raw: *anyopaque, event: E) anyerror!Action {
                    const box: *Box = @ptrCast(@alignCast(raw));
                    return Impl.handle_event(&box.state, event);
                }
                fn destroy(raw: *anyopaque, a: Allocator, reason: Reason) void {
                    const box: *Box = @ptrCast(@alignCast(raw));
                    const state = &box.state;
                    if (@hasDecl(Impl, "terminate")) Impl.terminate(state, reason);
                    if (@hasDecl(Impl, "deinit")) Impl.deinit(state, a);
                    a.destroy(box);
                }
            };
            return .{ .id = id, .create = Adapter.create, .dispatch = Adapter.dispatch, .destroy = Adapter.destroy };
        }
        /// Borrowed catalog, stable for the lifetime of the manager and any
        /// supervisor restart. Entries are inactive until explicitly added.
        pub const Args = []const Handler;
        pub const Request = union(enum) {
            add: u32,
            add_supervised: struct { id: u32, owner: Pid, max_restarts: u16 },
            delete: u32,
            notify: E,
            stats,
        };
        pub const Reply = struct {
            status: enum { ok, unknown, duplicate, init_failed, no_owner, denied } = .ok,
            stats: Stats,
        };
        const Slot = struct { spec: Handler, data: *anyopaque, owner: ?Pid = null, ref: runtime.Ref = 0, remaining: u16 = 0 };
        pub const State = struct {
            alloc: Allocator,
            catalog: Args,
            slots: std.ArrayList(Slot) = .empty,
            stats: Stats = .{},

            fn find(s: *State, id: u32) ?usize {
                for (s.slots.items, 0..) |slot, i| if (slot.spec.id == id) return i;
                return null;
            }
            fn add(s: *State, ctx: *gs.Context, id: u32, owner: ?Pid, budget: u16) @FieldType(Reply, "status") {
                if (s.find(id) != null) return .duplicate;
                if (owner) |pid| if (pid.eql(ctx.selfPid()) or !ctx.node.isAlive(pid)) return .no_owner;
                for (s.catalog) |spec| {
                    if (spec.id != id) continue;
                    s.slots.ensureUnusedCapacity(s.alloc, 1) catch return .init_failed;
                    const data = spec.create(s.alloc) catch return .init_failed;
                    const ref = if (owner) |pid| ctx.monitor(pid) else 0;
                    s.slots.appendAssumeCapacity(.{ .spec = spec, .data = data, .owner = owner, .ref = ref, .remaining = budget });
                    s.stats.active += 1;
                    return .ok;
                }
                return .unknown;
            }
            fn remove(s: *State, ctx: *gs.Context, i: usize, reason: Reason) void {
                const slot = s.slots.orderedRemove(i);
                s.stats.active -= 1;
                if (slot.ref != 0 and reason != .owner_down) ctx.demonitor(slot.ref);
                slot.spec.destroy(slot.data, s.alloc, reason);
                if (slot.owner) |pid| if (reason != .owner_down) {
                    _ = ctx.send(pid, Notice{ .id = slot.spec.id, .reason = reason, .restarted = false });
                };
            }
            fn dispatch(s: *State, ctx: *gs.Context, event: E) void {
                s.stats.events +|= 1;
                var i: usize = 0;
                while (i < s.slots.items.len) {
                    const slot = &s.slots.items[i];
                    const action = slot.spec.dispatch(slot.data, event) catch {
                        s.stats.failures +|= 1;
                        if (slot.remaining > 0 and ctx.node.isAlive(slot.owner.?)) {
                            slot.remaining -= 1;
                            slot.spec.destroy(slot.data, s.alloc, .failed);
                            if (slot.spec.create(s.alloc)) |fresh| {
                                slot.data = fresh;
                                s.stats.restarts +|= 1;
                                _ = ctx.send(slot.owner.?, Notice{ .id = slot.spec.id, .reason = .failed, .restarted = true });
                                i += 1;
                            } else |_| {
                                const failed = s.slots.orderedRemove(i);
                                s.stats.active -= 1;
                                ctx.demonitor(failed.ref);
                                _ = ctx.send(failed.owner.?, Notice{ .id = failed.spec.id, .reason = .failed, .restarted = false });
                            }
                        } else s.remove(ctx, i, .failed);
                        continue;
                    };
                    if (action == .remove) s.remove(ctx, i, .removed) else i += 1;
                }
            }
        };
        pub fn init(a: Allocator, catalog: Args) !State {
            for (catalog, 0..) |spec, i| for (catalog[0..i]) |other| {
                if (spec.id == other.id) return error.DuplicateHandler;
            };
            return .{ .alloc = a, .catalog = catalog };
        }
        pub fn handle_call(s: *State, ctx: *gs.Context, from: Pid, _: runtime.Ref, req: Request) !gs.CallAction(Reply) {
            if (from.node != ctx.node.id) return .{ .reply = .{ .status = .denied, .stats = .{} } };
            var status: @FieldType(Reply, "status") = .ok;
            switch (req) {
                .add => |id| status = s.add(ctx, id, null, 0),
                .add_supervised => |v| status = s.add(ctx, v.id, v.owner, v.max_restarts),
                .delete => |id| if (s.find(id)) |i| {
                    s.remove(ctx, i, .removed);
                } else {
                    status = .unknown;
                },
                .notify => |event| s.dispatch(ctx, event),
                .stats => {},
            }
            return .{ .reply = .{ .status = status, .stats = s.stats } };
        }
        pub fn handle_cast(s: *State, ctx: *gs.Context, event: E) !gs.CastAction {
            s.dispatch(ctx, event);
            return .ok;
        }
        pub fn handle_event(s: *State, ctx: *gs.Context, _: Pid, _: types.Event, _: i64, event: E) !gs.CastAction {
            return handle_cast(s, ctx, event);
        }
        pub fn handle_down(s: *State, ctx: *gs.Context, from: Pid, ref: runtime.Ref, _: types.ExitReason) !gs.CastAction {
            for (s.slots.items, 0..) |slot, i| {
                if (slot.ref == ref and slot.owner != null and slot.owner.?.eql(from)) {
                    s.remove(ctx, i, .owner_down);
                    break;
                }
            }
            return .ok;
        }
        pub fn terminate(s: *State, _: types.ExitReason) void {
            for (s.slots.items) |slot| {
                slot.spec.destroy(slot.data, s.alloc, .shutdown);
                if (slot.owner) |pid| _ = runtime.send(pid, Notice{ .id = slot.spec.id, .reason = .shutdown, .restarted = false });
            }
            s.slots.clearRetainingCapacity();
        }
        pub fn deinit(s: *State, a: Allocator) void {
            for (s.slots.items) |slot| slot.spec.destroy(slot.data, a, .shutdown);
            s.slots.deinit(a);
        }
        pub const Server = gs.Server(Self);
    };
}
