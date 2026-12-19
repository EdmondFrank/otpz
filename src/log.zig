//! Structured, level-filtered logger with stderr / in-memory capture sinks.
const std = @import("std");
const Allocator = std.mem.Allocator;

pub const Level = enum(u8) {
    debug = 0,
    info = 1,
    warn = 2,
    err = 3,

    pub fn label(self: Level) []const u8 {
        return switch (self) {
            .debug => "debug",
            .info => "info",
            .warn => "warn",
            .err => "error",
        };
    }
};

pub const Sink = enum { stderr, capture, none };

pub const Field = struct { key: []const u8, value: []const u8 };

pub const Logger = struct {
    alloc: Allocator,
    io: std.Io,
    level: Level = .info,
    sink: Sink = .stderr,
    mu: std.Io.Mutex = .init,
    capture: std.ArrayList(u8) = .empty,

    pub fn init(alloc: Allocator, io: std.Io, level: Level, sink: Sink) Logger {
        return .{ .alloc = alloc, .io = io, .level = level, .sink = sink };
    }

    pub fn deinit(self: *Logger) void {
        self.capture.deinit(self.alloc);
    }

    pub fn log(self: *Logger, level: Level, comptime fmt: []const u8, args: anytype) void {
        self.logFields(level, &.{}, fmt, args);
    }

    pub fn logFields(self: *Logger, level: Level, fields: []const Field, comptime fmt: []const u8, args: anytype) void {
        if (@intFromEnum(level) < @intFromEnum(self.level)) return;
        var buf: [2048]u8 = undefined;
        var used: usize = 0;
        const head = std.fmt.bufPrint(buf[used..], "[{s}] ", .{level.label()}) catch return;
        used += head.len;
        const body = std.fmt.bufPrint(buf[used..], fmt, args) catch blk: {
            break :blk buf[used..];
        };
        used += body.len;
        for (fields) |f| {
            const extra = std.fmt.bufPrint(buf[used..], " {s}={s}", .{ f.key, f.value }) catch break;
            used += extra.len;
        }
        const nl = std.fmt.bufPrint(buf[used..], "\n", .{}) catch return;
        used += nl.len;
        const line = buf[0..used];

        self.mu.lockUncancelable(self.io);
        defer self.mu.unlock(self.io);
        switch (self.sink) {
            .stderr => std.Io.File.stderr().writeStreamingAll(self.io, line) catch {},
            .capture => self.capture.appendSlice(self.alloc, line) catch {},
            .none => {},
        }
    }

    pub fn debug(self: *Logger, comptime fmt: []const u8, args: anytype) void {
        self.log(.debug, fmt, args);
    }
    pub fn info(self: *Logger, comptime fmt: []const u8, args: anytype) void {
        self.log(.info, fmt, args);
    }
    pub fn warn(self: *Logger, comptime fmt: []const u8, args: anytype) void {
        self.log(.warn, fmt, args);
    }
    pub fn err(self: *Logger, comptime fmt: []const u8, args: anytype) void {
        self.log(.err, fmt, args);
    }
};
