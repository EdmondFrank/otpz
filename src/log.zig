//! Structured, level-filtered logger with stderr / in-memory capture sinks and
//! an optional bounded ring buffer exposed to the observer.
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

    pub fn parse(text: []const u8) ?Level {
        if (std.mem.eql(u8, text, "debug")) return .debug;
        if (std.mem.eql(u8, text, "info")) return .info;
        if (std.mem.eql(u8, text, "warn") or std.mem.eql(u8, text, "warning")) return .warn;
        if (std.mem.eql(u8, text, "err") or std.mem.eql(u8, text, "error")) return .err;
        return null;
    }
};

pub const Sink = enum { stderr, capture, none };

pub const Field = struct { key: []const u8, value: []const u8 };

/// One retained log line in the ring buffer.
pub const Entry = struct {
    timestamp_ms: i64,
    level: Level,
    line: []const u8,
};

pub const Logger = struct {
    alloc: Allocator,
    io: std.Io,
    level: Level = .info,
    sink: Sink = .stderr,
    mu: std.Io.Mutex = .init,
    capture: std.ArrayList(u8) = .empty,
    ring: std.ArrayList(Entry) = .empty,
    ring_head: usize = 0,
    ring_cap: usize = 0,

    pub fn init(alloc: Allocator, io: std.Io, level: Level, sink: Sink) Logger {
        return .{ .alloc = alloc, .io = io, .level = level, .sink = sink };
    }

    pub fn deinit(self: *Logger) void {
        self.mu.lockUncancelable(self.io);
        defer self.mu.unlock(self.io);
        for (self.ring.items) |e| self.alloc.free(e.line);
        self.ring.deinit(self.alloc);
        self.ring_cap = 0;
        self.ring_head = 0;
        self.capture.deinit(self.alloc);
    }

    /// Enable (or grow) the in-memory log ring buffer.
    pub fn enableRing(self: *Logger, capacity: u32) void {
        if (capacity == 0) return;
        self.mu.lockUncancelable(self.io);
        defer self.mu.unlock(self.io);
        if (capacity > self.ring_cap) self.ring_cap = capacity;
    }

    /// Disable the ring buffer and free its retained lines.
    pub fn disableRing(self: *Logger) void {
        self.mu.lockUncancelable(self.io);
        defer self.mu.unlock(self.io);
        for (self.ring.items) |e| self.alloc.free(e.line);
        self.ring.clearRetainingCapacity();
        self.ring_head = 0;
        self.ring_cap = 0;
    }

    pub fn setLevel(self: *Logger, level: Level) void {
        self.mu.lockUncancelable(self.io);
        defer self.mu.unlock(self.io);
        self.level = level;
    }

    pub fn getLevel(self: *Logger) Level {
        self.mu.lockUncancelable(self.io);
        defer self.mu.unlock(self.io);
        return self.level;
    }

    pub fn log(self: *Logger, level: Level, comptime fmt: []const u8, args: anytype) void {
        self.logFields(level, &.{}, fmt, args);
    }

    pub fn logFields(self: *Logger, level: Level, fields: []const Field, comptime fmt: []const u8, args: anytype) void {
        if (@backingInt(level) < @backingInt(self.level)) return;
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
        const ts_ms: i64 = @intCast(@divTrunc(std.Io.Timestamp.now(self.io, .awake).nanoseconds, 1_000_000));

        self.mu.lockUncancelable(self.io);
        defer self.mu.unlock(self.io);
        if (self.ring_cap > 0) self.ringAppendLocked(ts_ms, level, line);
        switch (self.sink) {
            .stderr => std.Io.File.stderr().writeStreamingAll(self.io, line) catch {},
            .capture => self.capture.appendSlice(self.alloc, line) catch {},
            .none => {},
        }
    }

    fn ringAppendLocked(self: *Logger, ts_ms: i64, level: Level, line: []const u8) void {
        const trimmed = std.mem.trimEnd(u8, line, "\n");
        const copy = self.alloc.dupe(u8, trimmed) catch return;
        if (self.ring.items.len < self.ring_cap) {
            self.ring.append(self.alloc, .{ .timestamp_ms = ts_ms, .level = level, .line = copy }) catch {
                self.alloc.free(copy);
            };
        } else {
            const idx = self.ring_head;
            self.alloc.free(self.ring.items[idx].line);
            self.ring.items[idx] = .{ .timestamp_ms = ts_ms, .level = level, .line = copy };
            self.ring_head = (idx + 1) % self.ring_cap;
        }
    }

    /// Copy retained log entries at or above `min_level`, newest `limit`
    /// entries, into `alloc` (caller frees the slice and line strings).
    pub fn snapshot(self: *Logger, alloc: Allocator, min_level: Level, limit: usize) ![]Entry {
        self.mu.lockUncancelable(self.io);
        defer self.mu.unlock(self.io);
        const total = self.ring.items.len;
        var out: std.ArrayList(Entry) = .empty;
        errdefer out.deinit(alloc);
        if (limit == 0) return out.toOwnedSlice(alloc);
        var i: usize = 0;
        while (i < total) : (i += 1) {
            const idx = if (total < self.ring_cap) i else (self.ring_head + i) % self.ring_cap;
            const e = self.ring.items[idx];
            if (@backingInt(e.level) < @backingInt(min_level)) continue;
            try out.append(alloc, .{
                .timestamp_ms = e.timestamp_ms,
                .level = e.level,
                .line = try alloc.dupe(u8, e.line),
            });
        }
        if (out.items.len > limit) {
            const drop = out.items.len - limit;
            const tail = try alloc.alloc(Entry, limit);
            @memcpy(tail, out.items[drop..]);
            out.deinit(alloc);
            return tail;
        }
        return out.toOwnedSlice(alloc);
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
