//! Tour 05 — gen_statem.
//!
//! A traffic light is a typed state machine: red -> green -> yellow -> red.
//! Transitions are driven by `state_timeout` (re-armed after each transition),
//! `hurry` arms an `event_timeout` that fires unless another event arrives
//! first, and `enter`/`terminate` callbacks trace the lifecycle.
const std = @import("std");
const otp = @import("otpz");
const gen_statem = otp.gen_statem;
const runtime = otp.runtime;
const Node = otp.Node;
const Pid = otp.Pid;
const ExitReason = otp.ExitReason;

const Light = struct {
    pub const StateName = enum { red, green, yellow };
    pub const State = struct {
        phase_ms: u32 = 0,
        cycles: u32 = 0,
    };
    pub const Args = struct {
        start_ms: u32 = 400,
    };
    pub const Request = union(enum) { hurry, status };
    pub const Msg = void;
    pub const Reply = struct { state: StateName, cycles: u32 };
    pub const initial_state: StateName = .red;

    pub fn init(alloc: std.mem.Allocator, args: Args) !State {
        _ = alloc;
        return .{ .phase_ms = args.start_ms };
    }

    pub fn enter(state: StateName, old: ?StateName, data: *State, ctx: *gen_statem.Context) !void {
        _ = data;
        if (old) |o| {
            ctx.log("light {s} -> {s}", .{ @tagName(o), @tagName(state) });
        } else {
            ctx.log("light starts in {s}", .{@tagName(state)});
        }
    }

    pub fn terminate(state: StateName, data: *State, reason: ExitReason) void {
        _ = data;
        std.debug.print("light stopped in {s} ({f})\n", .{ @tagName(state), reason });
    }

    pub fn handle_event(state: StateName, data: *State, ctx: *gen_statem.Context, event: gen_statem.Event(@This())) !gen_statem.Action(StateName, Reply) {
        _ = ctx;
        switch (event) {
            .call => |c| switch (c.request) {
                .status => return .{ .reply = .{ .state = state, .cycles = data.cycles } },
                // Hurry the current phase: if no event arrives within 50 ms,
                // the event timeout advances the light.
                .hurry => return .{ .event_timeout_ms = 50, .reply = .{ .state = state, .cycles = data.cycles } },
            },
            .state_timeout, .event_timeout => {
                const next: StateName = switch (state) {
                    .red => .green,
                    .green => .yellow,
                    .yellow => .red,
                };
                if (next == .red) data.cycles += 1;
                return .{ .state = next, .state_timeout_ms = data.phase_ms };
            },
            .cast => return .{},
            .info => return .{},
            .down => return .{},
            .exit => return .{},
            .continue_ => return .{},
        }
        return .{};
    }
};
const LightMachine = gen_statem.Machine(Light);

pub fn main(init: std.process.Init) !void {
    var gpa_state: std.heap.SafeAllocator = .init(init.gpa, .{});
    defer {
        _ = gpa_state.deinit();
    }
    const alloc = gpa_state.allocator();
    const io = init.io;

    const node = try Node.init(alloc, io, "tour05@127.0.0.1:49505", .{
        .log_level = .info,
        .log_sink = .stderr,
    });
    defer node.deinit();

    const pid = try LightMachine.start(node, .{ .start_ms = 60 }, .{ .name = "light" });
    const light = node.whereis("light") orelse return error.LightNotRegistered;

    const hurry_req: Light.Request = .hurry;
    _ = try LightMachine.call(node, light, hurry_req, 1000);
    runtime.sleep(node, 260);

    const status_req: Light.Request = .status;
    const st = try LightMachine.call(node, light, status_req, 1000);
    node.log.info("light is {s} after {d} full cycle(s)", .{ @tagName(st.state), st.cycles });

    node.stop(pid, ExitReason.shutdown);
    _ = runtime.waitDead(node, pid, 1000);
    node.log.info("tour 05 done", .{});
}
