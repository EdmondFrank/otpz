//! Filter readings before updating a running total. One worker preserves order.
const std = @import("std");
const otp = @import("otpz");

const Positive = struct {
    pub const Task = i32;
    pub const Result = u32;
    pub const State = void;
    pub fn init(_: std.mem.Allocator) !State {}
    pub fn run(_: *State, reading: Task) !?Result {
        if (reading <= 0) return null;
        return @intCast(reading);
    }
};
const Sum = struct {
    pub const Task = u32;
    pub const Result = u64;
    pub const State = u64;
    pub fn init(_: std.mem.Allocator) !State {
        return 0;
    }
    pub fn run(total: *State, value: Task) !?Result {
        total.* = try std.math.add(u64, total.*, value);
        return total.*;
    }
};

pub fn main(init: std.process.Init) !void {
    const Readings = otp.pipeline.Pipeline(&.{ Positive, Sum });
    const readings = try Readings.init(init.gpa, init.io, .{ .workers = 1, .queue_capacity = 2 });
    defer readings.deinit();
    var tickets: [3]Readings.Ticket = undefined;
    var submitted: usize = 0;
    defer for (tickets[0..submitted]) |*ticket| ticket.deinit();
    for ([_]i32{ 3, -1, 5 }, &tickets) |reading, *ticket| {
        ticket.* = try readings.submit(reading, 1000);
        submitted += 1;
    }
    for (&tickets) |*ticket| {
        if (try ticket.collect()) |total| {
            std.debug.print("total: {d}\n", .{total});
        } else std.debug.print("filtered\n", .{});
    }
}
