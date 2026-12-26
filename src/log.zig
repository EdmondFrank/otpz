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

pub const Field = struct { key: []const u8, value: []const u8, sensitive: bool = false };

pub const Format = enum { text, json };
/// Callbacks run serially under the logger lock. Borrow the line only for the
/// call; do not reenter the logger or yield the calling process.
pub const Handler = struct {
    context: *anyopaque,
    write: *const fn (*anyopaque, std.Io, []const u8) anyerror!void,
    min_level: Level = .debug,
    module: ?[]const u8 = null,
    format: Format = .json,
};
pub const Options = struct {
    format: Format = .text,
    handlers: []const Handler = &.{},
    capture_limit: usize = 1024 * 1024,
};
pub const Stats = struct { dropped: u64 = 0, handler_errors: u64 = 0 };

/// Dedicated directory, single writer. Keep one previous generation. Never
/// open an existing active path for writing or follow a pre-existing link.
pub const RotatingFile = struct {
    dir: std.Io.Dir,
    name: []const u8,
    backup: []const u8,
    max_bytes: usize,
    file: ?std.Io.File = null,
    size: usize = 0,

    pub fn handler(self: *RotatingFile) Handler {
        return .{ .context = self, .write = write };
    }
    pub fn close(self: *RotatingFile, io: std.Io) void {
        if (self.file) |file| file.close(io);
        self.file = null;
    }
    fn valid(name: []const u8) bool {
        return name.len != 0 and !std.mem.eql(u8, name, ".") and !std.mem.eql(u8, name, "..") and std.mem.indexOfAny(u8, name, "/\\\x00") == null;
    }
    fn write(raw: *anyopaque, io: std.Io, line: []const u8) !void {
        const self: *RotatingFile = @ptrCast(@alignCast(raw));
        if (line.len > self.max_bytes) return error.RecordTooLarge;
        if (self.file != null and line.len > self.max_bytes - self.size) {
            try self.dir.rename(self.name, self.dir, self.backup, io);
            self.close(io);
        }
        if (self.file == null) {
            if (!valid(self.name) or !valid(self.backup) or std.mem.eql(u8, self.name, self.backup)) return error.InvalidPath;
            self.file = try self.dir.createFile(io, self.name, .{ .exclusive = true, .permissions = .fromMode(0o600) });
            self.size = 0;
        }
        self.file.?.writePositionalAll(io, line, self.size) catch |err| {
            self.file.?.setLength(io, self.size) catch self.close(io);
            return err;
        };
        self.size += line.len;
    }
};

const Pair = struct { key: []const u8, value: []const u8 };
const Scratch = struct {
    message: [2048]u8 = undefined,
    fields: [32]Pair = undefined,
    text: [4096]u8 = undefined,
    json: [4096]u8 = undefined,
};
fn sensitive(key: []const u8) bool {
    for ([_][]const u8{ "password", "passwd", "secret", "token", "cookie", "authorization", "api_key", "api-key", "apikey", "private_key", "credential" }) |word| {
        if (std.ascii.findIgnoreCase(key, word) != null) return true;
    }
    return false;
}
fn encode(s: *Scratch, format: Format, ts: i64, level: Level, module: []const u8, message: []const u8, fields: []const Pair) ![]const u8 {
    var w = std.Io.Writer.fixed(if (format == .json) &s.json else &s.text);
    switch (format) {
        .json => try std.json.Stringify.value(.{ .timestamp_ms = ts, .level = level.label(), .module = module, .message = message, .fields = fields }, .{}, &w),
        .text => {
            try w.print("[{s}] ", .{level.label()});
            if (module.len != 0) try w.print("[{s}] ", .{module});
            try w.writeAll(message);
            for (fields) |f| try w.print(" {s}={s}", .{ f.key, f.value });
            for (w.buffered()) |*b| if (b.* < 32) {
                b.* = ' ';
            };
        },
    }
    try w.writeByte('\n');
    return w.buffered();
}

/// One retained log line in the ring buffer.
pub const Entry = struct {
    timestamp_ms: i64,
    level: Level,
    line: []const u8,
};

pub const Logger = struct {
    alloc: Allocator,
    io: std.Io,
    level: std.atomic.Value(u8) = .init(@backingInt(Level.info)),
    options: Options = .{},
    counters: Stats = .{},
    scratch: ?*Scratch = null,
    sink: Sink = .stderr,
    mu: std.Io.Mutex = .init,
    capture: std.ArrayList(u8) = .empty,
    ring: std.ArrayList(Entry) = .empty,
    ring_head: usize = 0,
    ring_cap: usize = 0,

    pub fn init(alloc: Allocator, io: std.Io, level: Level, sink: Sink) Logger {
        return initOptions(alloc, io, level, sink, .{});
    }
    pub fn initOptions(alloc: Allocator, io: std.Io, level: Level, sink: Sink, options: Options) Logger {
        return .{ .alloc = alloc, .io = io, .level = .init(@backingInt(level)), .sink = sink, .options = options };
    }
    pub fn stats(self: *Logger) Stats {
        self.mu.lockUncancelable(self.io);
        defer self.mu.unlock(self.io);
        return self.counters;
    }

    pub fn deinit(self: *Logger) void {
        self.mu.lockUncancelable(self.io);
        defer self.mu.unlock(self.io);
        for (self.ring.items) |e| self.alloc.free(e.line);
        self.ring.deinit(self.alloc);
        self.ring_cap = 0;
        self.ring_head = 0;
        self.capture.deinit(self.alloc);
        if (self.scratch) |scratch| self.alloc.destroy(scratch);
    }

    /// Enable (or grow) the in-memory log ring buffer.
    pub fn enableRing(self: *Logger, capacity: u32) void {
        if (capacity == 0) return;
        self.mu.lockUncancelable(self.io);
        defer self.mu.unlock(self.io);
        if (capacity > self.ring_cap) {
            if (self.ring_head != 0) {
                std.mem.rotate(Entry, self.ring.items, self.ring_head);
                self.ring_head = 0;
            }
            self.ring_cap = capacity;
        }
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
        self.level.store(@backingInt(level), .release);
    }
    pub fn getLevel(self: *Logger) Level {
        return @fromBackingInt(self.level.load(.acquire));
    }

    pub fn log(self: *Logger, level: Level, comptime fmt: []const u8, args: anytype) void {
        self.logFields(level, &.{}, fmt, args);
    }

    pub fn logFields(self: *Logger, level: Level, fields: []const Field, comptime fmt: []const u8, args: anytype) void {
        self.scoped("", level, fields, fmt, args);
    }
    pub fn scoped(self: *Logger, module: []const u8, level: Level, fields: []const Field, comptime fmt: []const u8, args: anytype) void {
        if (@backingInt(level) < self.level.load(.acquire)) return;
        self.mu.lockUncancelable(self.io);
        defer self.mu.unlock(self.io);
        if (self.sink == .none and self.ring_cap == 0 and self.options.handlers.len == 0) return;
        self.emit(module, level, fields, fmt, args) catch {
            self.counters.dropped +|= 1;
        };
    }
    fn emit(self: *Logger, module: []const u8, level: Level, fields: []const Field, comptime fmt: []const u8, args: anytype) !void {
        if (self.scratch == null) self.scratch = try self.alloc.create(Scratch);
        const s = self.scratch.?;
        if (fields.len > s.fields.len or !std.unicode.utf8ValidateSlice(module)) return error.InvalidRecord;
        const message = try std.fmt.bufPrint(&s.message, fmt, args);
        if (!std.unicode.utf8ValidateSlice(message)) return error.InvalidRecord;
        for (fields, 0..) |f, i| {
            const value = if (f.sensitive or sensitive(f.key)) "[REDACTED]" else f.value;
            if (!std.unicode.utf8ValidateSlice(f.key) or !std.unicode.utf8ValidateSlice(value)) return error.InvalidRecord;
            s.fields[i] = .{ .key = f.key, .value = value };
        }
        const ts: i64 = @intCast(@divTrunc(std.Io.Timestamp.now(self.io, .real).nanoseconds, 1_000_000));
        var lines: [2]?[]const u8 = .{ null, null };
        if (self.sink != .none or self.ring_cap != 0) {
            const line = try encode(s, self.options.format, ts, level, module, message, s.fields[0..fields.len]);
            lines[@backingInt(self.options.format)] = line;
            if (self.ring_cap != 0) self.ringAppendLocked(ts, level, line);
            switch (self.sink) {
                .stderr => std.Io.File.stderr().writeStreamingAll(self.io, line) catch {
                    self.counters.handler_errors +|= 1;
                },
                .capture => if (line.len <= self.options.capture_limit -| self.capture.items.len) {
                    self.capture.appendSlice(self.alloc, line) catch {
                        self.counters.dropped +|= 1;
                    };
                } else {
                    self.counters.dropped +|= 1;
                },
                .none => {},
            }
        }
        for (self.options.handlers) |h| {
            if (@backingInt(level) < @backingInt(h.min_level)) continue;
            if (h.module) |m| if (!std.mem.eql(u8, m, module)) continue;
            const idx = @backingInt(h.format);
            if (lines[idx] == null) lines[idx] = encode(s, h.format, ts, level, module, message, s.fields[0..fields.len]) catch {
                self.counters.dropped +|= 1;
                continue;
            };
            h.write(h.context, self.io, lines[idx].?) catch {
                self.counters.handler_errors +|= 1;
            };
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
        var count: usize = 0;
        for (self.ring.items) |e| if (@backingInt(e.level) >= @backingInt(min_level)) {
            count += 1;
        };
        const out = try alloc.alloc(Entry, @min(count, limit));
        var remaining = out.len;
        errdefer {
            for (out[remaining..]) |e| alloc.free(e.line);
            alloc.free(out);
        }
        var i = total;
        while (remaining != 0) {
            i -= 1;
            const e = self.ring.items[(self.ring_head + i) % total];
            if (@backingInt(e.level) < @backingInt(min_level)) continue;
            const line = try alloc.dupe(u8, e.line);
            remaining -= 1;
            out[remaining] = .{ .level = e.level, .timestamp_ms = e.timestamp_ms, .line = line };
        }
        return out;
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
