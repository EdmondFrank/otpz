//! Local synchronous sagas. The caller owns the plan and all receipts in
//! its context. Only a successful forward return registers a compensation.
const std = @import("std");

pub const max_steps = 32;

pub const Failure = struct {
    index: usize,
    cause: anyerror,
};

pub const Report = struct {
    pub const Status = enum { committed, compensated, incomplete };

    completed: usize = 0,
    failure: ?Failure = null,
    compensated: usize = 0,
    failures: [max_steps]Failure = undefined,
    failure_count: usize = 0,

    pub fn status(self: *const Report) Status {
        if (self.failure == null) return .committed;
        return if (self.failure_count == 0) .compensated else .incomplete;
    }

    /// In attempted order. The returned slice borrows this report.
    pub fn compensationFailures(self: *const Report) []const Failure {
        return self.failures[0..self.failure_count];
    }
};

pub fn Saga(comptime Context: type) type {
    return struct {
        pub const Step = struct {
            name: []const u8,
            apply: *const fn (*Context) anyerror!void,
            compensate: *const fn (*Context) anyerror!void,
        };

        /// Invalid plans return an error before any effects. Execution errors
        /// are values in the report: always inspect status() after try.
        pub fn run(ctx: *Context, steps: []const Step) !Report {
            if (steps.len == 0 or steps.len > max_steps) return error.InvalidStepCount;
            for (steps, 0..) |step, i| {
                if (step.name.len == 0) return error.InvalidName;
                for (steps[0..i]) |prior| {
                    if (std.mem.eql(u8, prior.name, step.name)) return error.DuplicateStep;
                }
            }
            var report = Report{};
            for (steps, 0..) |step, i| {
                step.apply(ctx) catch |err| {
                    report.failure = .{ .index = i, .cause = err };
                    var remaining = i;
                    while (remaining != 0) {
                        remaining -= 1;
                        steps[remaining].compensate(ctx) catch |cause| {
                            report.failures[report.failure_count] = .{ .index = remaining, .cause = cause };
                            report.failure_count += 1;
                            continue;
                        };
                        report.compensated += 1;
                    }
                    break;
                };
                report.completed += 1;
            }
            return report;
        }
    };
}
