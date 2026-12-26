//! Core vocabulary for the OTP port: Pid, Ref, ExitReason, Envelope.
const std = @import("std");
const Allocator = std.mem.Allocator;

/// Registered-name type. Atoms are byte strings borrowed from static or
/// node-owned memory; never freed through this alias.
pub const Atom = []const u8;

/// Process identifier: `node` is the 32-bit node id (hash of the node name),
/// `id` is a per-node monotonically increasing process counter.
pub const Pid = struct {
    node: u32 = 0,
    id: u64 = 0,

    pub const zero: Pid = .{ .node = 0, .id = 0 };

    pub fn eql(a: Pid, b: Pid) bool {
        return a.node == b.node and a.id == b.id;
    }

    pub fn format(self: Pid, w: *std.Io.Writer) std.Io.Writer.Error!void {
        try w.print("<0.{d}.{d}>", .{ self.node, self.id });
    }

    /// Read the same canonical <0.node.id> form emitted by the observer.
    pub fn jsonParse(alloc: std.mem.Allocator, source: anytype, options: std.json.ParseOptions) std.json.ParseError(@TypeOf(source.*))!Pid {
        if (try source.peekNextTokenType() != .string) return error.UnexpectedToken;
        const text = try std.json.innerParse([]const u8, alloc, source, options);
        if (text.len < 7 or text.len > 35 or !std.mem.startsWith(u8, text, "<0.") or text[text.len - 1] != '>') return error.UnexpectedToken;
        const parts = text[3 .. text.len - 1];
        const dot = std.mem.findScalar(u8, parts, '.') orelse return error.UnexpectedToken;
        const node = parts[0..dot];
        const id = parts[dot + 1 ..];
        for ([_][]const u8{ node, id }) |digits| {
            if (digits.len == 0 or (digits.len > 1 and digits[0] == '0')) return error.InvalidNumber;
            for (digits) |ch| if (!std.ascii.isDigit(ch)) return error.InvalidNumber;
        }
        return .{
            .node = std.fmt.parseInt(u32, node, 10) catch return error.InvalidNumber,
            .id = std.fmt.parseInt(u64, id, 10) catch return error.InvalidNumber,
        };
    }

    /// JSON representation used by the observer API: the pid string.
    pub fn jsonStringify(self: Pid, jws: anytype) !void {
        try jws.print("\"<0.{d}.{d}>\"", .{ self.node, self.id });
    }
};

/// Unique reference used to correlate calls, monitors and timers.
pub const Ref = u64;

/// Why a process stopped. Normal-ish reasons (normal, shutdown, shutdown_reason)
/// do not trigger restarts for `transient` children; `crash` and `killed` do.
pub const ExitReason = struct {
    kind: Kind = .normal,
    msg: []const u8 = "",
    owned: bool = false,

    pub const Kind = enum(u8) {
        normal = 0,
        shutdown = 1,
        shutdown_reason = 2,
        crash = 3,
        killed = 4,

        pub fn name(self: Kind) []const u8 {
            return switch (self) {
                .normal => "normal",
                .shutdown => "shutdown",
                .shutdown_reason => "shutdown_reason",
                .crash => "crash",
                .killed => "killed",
            };
        }
    };

    pub const normal: ExitReason = .{ .kind = .normal };
    pub const shutdown: ExitReason = .{ .kind = .shutdown };
    pub const killed: ExitReason = .{ .kind = .killed };

    pub fn crash(msg: []const u8) ExitReason {
        return .{ .kind = .crash, .msg = msg };
    }

    pub fn isAbnormal(self: ExitReason) bool {
        return self.kind == .crash or self.kind == .killed;
    }

    /// Deep-copy when the message is dynamically allocated. Owned results must
    /// be released with `deinit`.
    pub fn dupe(self: ExitReason, alloc: Allocator) Allocator.Error!ExitReason {
        var out = self;
        if (self.msg.len > 0) {
            out.msg = try alloc.dupe(u8, self.msg);
            out.owned = true;
        }
        return out;
    }

    pub fn deinit(self: *ExitReason, alloc: Allocator) void {
        if (self.owned and self.msg.len > 0) alloc.free(self.msg);
        self.* = .{};
    }

    pub fn format(self: ExitReason, w: *std.Io.Writer) std.Io.Writer.Error!void {
        try w.print("{s}", .{self.kind.name()});
        if (self.msg.len > 0) try w.print(":{s}", .{self.msg});
    }
};

/// Message payload. Every message crosses EDF serialization, so local and
/// remote delivery share one representation.
pub const Payload = union(enum) {
    none,
    bytes: []u8,

    pub fn deinit(self: *Payload, alloc: Allocator) void {
        switch (self.*) {
            .none => {},
            .bytes => |b| alloc.free(b),
        }
        self.* = .none;
    }
};

pub const MsgKind = enum(u8) {
    send = 0,
    cast = 1,
    call = 2,
    reply = 3,
    exit = 4,
    down = 5,
    stop = 6,
    system = 7,
    event = 8,
};

/// Mailbox delivery priority. Messages are delivered highest priority first
/// (`max`, `high`, `normal`, `low`), FIFO within each priority.
pub const MessagePriority = enum(u8) {
    low = 0,
    normal = 1,
    high = 2,
    max = 3,

    pub const count: usize = 4;

    pub fn idx(self: MessagePriority) usize {
        return @backingInt(self);
    }

    pub fn name(self: MessagePriority) []const u8 {
        return @tagName(self);
    }
};

/// Event identity: `node` is the 32-bit id of the node that owns/registered
/// the event and `name` is the registered event name.
pub const Event = struct {
    node: u32 = 0,
    name: []const u8 = "",

    pub fn eql(a: Event, b: Event) bool {
        return a.node == b.node and std.mem.eql(u8, a.name, b.name);
    }
};

/// Wire payload of an event delivery: event metadata plus the publisher's
/// message. Producer and subscriber payload structs may differ as long as the
/// EDF field names (`event`, `timestamp`, `message`) match.
pub fn EventEnvelope(comptime T: type) type {
    return struct {
        event: Event,
        timestamp: i64,
        message: T,
    };
}

pub const Envelope = struct {
    kind: MsgKind,
    from: Pid = Pid.zero,
    to: Pid = Pid.zero,
    ref: Ref = 0,
    priority: MessagePriority = .normal,
    payload: Payload = .none,
    reason: ExitReason = .{},
    err: u8 = 0,

    pub fn deinit(self: *Envelope, alloc: Allocator) void {
        self.payload.deinit(alloc);
        self.reason.deinit(alloc);
        self.* = .{ .kind = .system };
    }
};
