//! EDF — Ergo-style Data Format codec (v1).
//!
//! Wire layout: 1 version byte (0x01) followed by a tagged value tree.
//! All integers/floats/lengths are little-endian.
//!
//!  0x00 nil         0x01 false       0x02 true
//!  0x03 int (i64)   0x04 uint (u64)  0x05 float (f64)
//!  0x06 string      (u32 len + utf8) 0x07 binary (u32 len + bytes)
//!  0x08 atom        (u16 len + bytes)
//!  0x09 pid         (u32 node + u64 id)   0x0A ref (u64)
//!  0x0B list        (u32 count + values)
//!  0x0C map         (u32 count + (u32 key_len + key + value)*)
//!  0x0D enum        (u16 len + field name)
//!  0x0E union       (u16 len + tag name + value)
//!
//! Zig mapping: ints -> int/uint, floats -> float, bool, ?T -> nil | list[1],
//! []u8/[]const u8 -> string, other slices/arrays -> list, structs as maps of
//! field name -> value, enums as enum names, tagged unions as {tag, payload},
//! otpz.types.Pid/Ref with their own tags.
const std = @import("std");
const Allocator = std.mem.Allocator;
const types = @import("types.zig");
const Pid = types.Pid;
const Ref = types.Ref;

pub const version: u8 = 0x01;

pub const Tag = enum(u8) {
    nil = 0x00,
    bool_false = 0x01,
    bool_true = 0x02,
    int = 0x03,
    uint = 0x04,
    float = 0x05,
    string = 0x06,
    binary = 0x07,
    atom = 0x08,
    pid = 0x09,
    ref = 0x0A,
    list = 0x0B,
    map = 0x0C,
    enum_value = 0x0D,
    union_value = 0x0E,
};

pub const Error = error{
    InvalidEDF,
    UnexpectedEOF,
    InvalidEnum,
    InvalidUnion,
    MissingField,
    OutOfMemory,
};

pub const Entry = struct { key: []const u8, value: Value };
pub const UnionValue = struct { tag: []const u8, payload: *Value };

pub const Value = union(enum) {
    nil,
    boolean: bool,
    int: i64,
    uint: u64,
    float: f64,
    string: []const u8,
    binary: []const u8,
    atom: []const u8,
    pid: Pid,
    ref: Ref,
    list: []Value,
    map: []Entry,
    enum_value: []const u8,
    union_value: UnionValue,

    pub fn get(self: Value, key: []const u8) ?Value {
        switch (self) {
            .map => |entries| {
                for (entries) |e| {
                    if (std.mem.eql(u8, e.key, key)) return e.value;
                }
                return null;
            },
            else => return null,
        }
    }
};

// ---------------------------------------------------------------------------
// Encoding
// ---------------------------------------------------------------------------

const Sink = struct {
    alloc: Allocator,
    buf: std.ArrayList(u8) = .empty,

    fn byte(self: *Sink, b: u8) !void {
        try self.buf.append(self.alloc, b);
    }
    fn raw(self: *Sink, b: []const u8) !void {
        try self.buf.appendSlice(self.alloc, b);
    }
    fn intLe(self: *Sink, comptime T: type, v: T) !void {
        var tmp: [@sizeOf(T)]u8 = undefined;
        std.mem.writeInt(T, &tmp, v, .little);
        try self.raw(&tmp);
    }
    fn u16le(self: *Sink, v: u16) !void {
        try self.intLe(u16, v);
    }
    fn u32le(self: *Sink, v: u32) !void {
        try self.intLe(u32, v);
    }
    fn str16(self: *Sink, s: []const u8) !void {
        if (s.len > std.math.maxInt(u16)) return error.InvalidEDF;
        try self.u16le(@intCast(s.len));
        try self.raw(s);
    }
    fn str32(self: *Sink, s: []const u8) !void {
        try self.u32le(@intCast(s.len));
        try self.raw(s);
    }
};

fn writeName(s: *Sink, comptime T: type, v: T) !void {
    if (T == Pid) {
        try s.byte(@intFromEnum(Tag.pid));
        try s.u32le(v.node);
        try s.intLe(u64, v.id);
        return;
    }
    if (T == Ref) {
        try s.byte(@intFromEnum(Tag.ref));
        try s.intLe(u64, v);
        return;
    }
    switch (@typeInfo(T)) {
        .void => try s.byte(@intFromEnum(Tag.nil)),
        .bool => try s.byte(@intFromEnum(if (v) Tag.bool_true else Tag.bool_false)),
        .int => |info| {
            if (info.signedness == .signed) {
                if (info.bits > 64) @compileError("edf: integers wider than 64 bits are not supported");
                try s.byte(@intFromEnum(Tag.int));
                try s.intLe(i64, @intCast(v));
            } else {
                if (info.bits > 64) @compileError("edf: integers wider than 64 bits are not supported");
                try s.byte(@intFromEnum(Tag.uint));
                try s.intLe(u64, @intCast(v));
            }
        },
        .float => |info| {
            try s.byte(@intFromEnum(Tag.float));
            try s.intLe(u64, @bitCast(@as(f64, @floatCast(v))));
            _ = info;
        },
        .optional => |info| {
            if (v) |inner| {
                try s.byte(@intFromEnum(Tag.list));
                try s.u32le(1);
                try writeName(s, info.child, inner);
            } else {
                try s.byte(@intFromEnum(Tag.nil));
            }
        },
        .pointer => |info| {
            if (info.size != .slice) @compileError("edf: only slices are serializable, got " ++ @typeName(T));
            if (info.child == u8) {
                try s.byte(@intFromEnum(Tag.string));
                try s.str32(v);
            } else {
                try s.byte(@intFromEnum(Tag.list));
                try s.u32le(@intCast(v.len));
                for (v) |item| try writeName(s, info.child, item);
            }
        },
        .array => |info| {
            try s.byte(@intFromEnum(Tag.list));
            try s.u32le(@intCast(v.len));
            for (v) |item| try writeName(s, info.child, item);
        },
        .@"struct" => |info| {
            try s.byte(@intFromEnum(Tag.map));
            try s.u32le(@intCast(info.field_names.len));
            inline for (info.field_names, info.field_types) |fname, FType| {
                try s.str32(fname);
                try writeName(s, FType, @field(v, fname));
            }
        },
        .@"enum" => {
            const name = @tagName(v);
            try s.byte(@intFromEnum(Tag.enum_value));
            try s.str16(name);
        },
        .@"union" => |info| {
            if (info.tag_type == null) @compileError("edf: only tagged unions are serializable, got " ++ @typeName(T));
            switch (v) {
                inline else => |payload, tag| {
                    const name = @tagName(tag);
                    try s.byte(@intFromEnum(Tag.union_value));
                    try s.str16(name);
                    try writeName(s, @TypeOf(payload), payload);
                },
            }
        },
        else => @compileError("edf: unsupported type for encoding: " ++ @typeName(T)),
    }
}

/// Encode a value to EDF bytes. Caller owns the returned slice.
pub fn encode(alloc: Allocator, value: anytype) Error![]u8 {
    var sink = Sink{ .alloc = alloc };
    errdefer sink.buf.deinit(alloc);
    try sink.byte(version);
    try writeName(&sink, @TypeOf(value), value);
    return sink.buf.toOwnedSlice(alloc);
}

// ---------------------------------------------------------------------------
// Decoding into the dynamic Value tree
// ---------------------------------------------------------------------------

const Cursor = struct {
    bytes: []const u8,
    pos: usize = 0,

    fn byte(self: *Cursor) Error!u8 {
        if (self.pos >= self.bytes.len) return error.UnexpectedEOF;
        const b = self.bytes[self.pos];
        self.pos += 1;
        return b;
    }
    fn take(self: *Cursor, n: usize) Error![]const u8 {
        if (self.bytes.len - self.pos < n) return error.UnexpectedEOF;
        const out = self.bytes[self.pos .. self.pos + n];
        self.pos += n;
        return out;
    }
    fn intLe(self: *Cursor, comptime T: type) Error!T {
        const raw = try self.take(@sizeOf(T));
        return std.mem.readInt(T, raw[0..@sizeOf(T)], .little);
    }
    fn u16le(self: *Cursor) Error!u16 {
        return self.intLe(u16);
    }
    fn u32le(self: *Cursor) Error!u32 {
        return self.intLe(u32);
    }
    fn u64le(self: *Cursor) Error!u64 {
        return self.intLe(u64);
    }
};

fn readTree(cur: *Cursor, arena: Allocator) Error!Value {
    const tag_byte = try cur.byte();
    if (tag_byte > @intFromEnum(Tag.union_value)) return error.InvalidEDF;
    const tag: Tag = @enumFromInt(tag_byte);
    switch (tag) {
        .nil => return .nil,
        .bool_false => return .{ .boolean = false },
        .bool_true => return .{ .boolean = true },
        .int => return .{ .int = try cur.intLe(i64) },
        .uint => return .{ .uint = try cur.u64le() },
        .float => return .{ .float = @bitCast(try cur.u64le()) },
        .string => {
            const n = try cur.u32le();
            const s = try cur.take(n);
            return .{ .string = try arena.dupe(u8, s) };
        },
        .binary => {
            const n = try cur.u32le();
            const s = try cur.take(n);
            return .{ .binary = try arena.dupe(u8, s) };
        },
        .atom => {
            const n = try cur.u16le();
            const s = try cur.take(n);
            return .{ .atom = try arena.dupe(u8, s) };
        },
        .pid => {
            const node = try cur.u32le();
            const id = try cur.u64le();
            return .{ .pid = .{ .node = node, .id = id } };
        },
        .ref => return .{ .ref = try cur.u64le() },
        .list => {
            const n = try cur.u32le();
            if (n > 1_000_000) return error.InvalidEDF;
            const items = try arena.alloc(Value, n);
            for (items) |*slot| slot.* = try readTree(cur, arena);
            return .{ .list = items };
        },
        .map => {
            const n = try cur.u32le();
            if (n > 1_000_000) return error.InvalidEDF;
            const entries = try arena.alloc(Entry, n);
            for (entries) |*slot| {
                const klen = try cur.u32le();
                if (klen > 1 << 20) return error.InvalidEDF;
                const key = try cur.take(klen);
                slot.* = .{ .key = try arena.dupe(u8, key), .value = try readTree(cur, arena) };
            }
            return .{ .map = entries };
        },
        .enum_value => {
            const n = try cur.u16le();
            const s = try cur.take(n);
            return .{ .enum_value = try arena.dupe(u8, s) };
        },
        .union_value => {
            const n = try cur.u16le();
            const s = try cur.take(n);
            const payload = try arena.create(Value);
            payload.* = try readTree(cur, arena);
            return .{ .union_value = .{ .tag = try arena.dupe(u8, s), .payload = payload } };
        },
    }
}

/// Parse EDF bytes into a dynamic Value tree allocated from `arena`.
pub fn parse(arena: Allocator, bytes: []const u8) Error!Value {
    var cur = Cursor{ .bytes = bytes };
    const ver = try cur.byte();
    if (ver != version) return error.InvalidEDF;
    return readTree(&cur, arena);
}

// ---------------------------------------------------------------------------
// Converting a Value tree into a typed Zig value (allocating with `alloc`)
// ---------------------------------------------------------------------------

fn fromTree(comptime T: type, alloc: Allocator, v: Value) Error!T {
    if (T == Pid) {
        return switch (v) {
            .pid => |p| p,
            else => error.InvalidEDF,
        };
    }
    if (T == Ref) {
        return switch (v) {
            .ref => |r| r,
            .uint => |u| u,
            .int => |i| @intCast(i),
            else => error.InvalidEDF,
        };
    }
    switch (@typeInfo(T)) {
        .void => return {},
        .bool => return switch (v) {
            .boolean => |b| b,
            else => error.InvalidEDF,
        },
        .int => |info| {
            const raw: i64 = switch (v) {
                .int => |i| i,
                .uint => |u| std.math.cast(i64, u) orelse return error.InvalidEDF,
                else => return error.InvalidEDF,
            };
            if (info.signedness == .signed) {
                return std.math.cast(T, raw) orelse error.InvalidEDF;
            } else {
                if (raw < 0) return error.InvalidEDF;
                return std.math.cast(T, raw) orelse error.InvalidEDF;
            }
        },
        .float => |info| {
            const f: f64 = switch (v) {
                .float => |x| x,
                .int => |i| @floatFromInt(i),
                .uint => |u| @floatFromInt(u),
                else => return error.InvalidEDF,
            };
            _ = info;
            return @floatCast(f);
        },
        .@"enum" => {
            const name: []const u8 = switch (v) {
                .enum_value => |s| s,
                .string => |s| s,
                .atom => |s| s,
                else => return error.InvalidEDF,
            };
            return std.meta.stringToEnum(T, name) orelse error.InvalidEnum;
        },
        .optional => |info| {
            switch (v) {
                .nil => return null,
                .list => |items| {
                    if (items.len == 0) return null;
                    if (items.len != 1) return error.InvalidEDF;
                    return try fromTree(info.child, alloc, items[0]);
                },
                else => return try fromTree(info.child, alloc, v),
            }
        },
        .pointer => |info| {
            if (info.size != .slice) @compileError("edf: only slices are supported for decoding, got " ++ @typeName(T));
            if (info.child == u8) {
                const s: []const u8 = switch (v) {
                    .string => |s| s,
                    .binary => |s| s,
                    .atom => |s| s,
                    .nil => return @constCast(&[_]u8{}),
                    else => return error.InvalidEDF,
                };
                const dup = try alloc.dupe(u8, s);
                return dup;
            }
            const items: []Value = switch (v) {
                .list => |it| it,
                .nil => &[_]Value{},
                else => return error.InvalidEDF,
            };
            const out = try alloc.alloc(info.child, items.len);
            errdefer alloc.free(out);
            var filled: usize = 0;
            errdefer for (out[0..filled]) |item| deinit(info.child, alloc, item);
            for (items, 0..) |item, i| {
                out[i] = try fromTree(info.child, alloc, item);
                filled = i + 1;
            }
            return out;
        },
        .array => |info| {
            const items: []Value = switch (v) {
                .list => |it| it,
                else => return error.InvalidEDF,
            };
            if (items.len != info.len) return error.InvalidEDF;
            var out: [info.len]info.child = undefined;
            var filled: usize = 0;
            errdefer for (out[0..filled]) |item| deinit(info.child, alloc, item);
            for (items, 0..) |item, i| {
                out[i] = try fromTree(info.child, alloc, item);
                filled = i + 1;
            }
            return out;
        },
        .@"struct" => |info| {
            const entries: []Entry = switch (v) {
                .map => |m| m,
                else => return error.InvalidEDF,
            };
            var out: T = undefined;
            var init_count: usize = 0;
            errdefer {
                // Free only fields initialized so far.
                inline for (info.field_names, info.field_types, 0..) |_, FType, idx| {
                    if (idx < init_count) deinit(FType, alloc, @field(out, info.field_names[idx]));
                }
            }
            inline for (info.field_names, info.field_types, 0..) |fname, FType, idx| {
                var found: ?Value = null;
                for (entries) |e| {
                    if (std.mem.eql(u8, e.key, fname)) {
                        found = e.value;
                        break;
                    }
                }
                if (found) |fv| {
                    @field(out, fname) = try fromTree(FType, alloc, fv);
                } else if (@typeInfo(FType) == .optional) {
                    @field(out, fname) = null;
                } else {
                    return error.MissingField;
                }
                init_count = idx + 1;
            }
            return out;
        },
        .@"union" => |info| {
            const uv: UnionValue = switch (v) {
                .union_value => |x| x,
                else => return error.InvalidEDF,
            };
            inline for (info.field_names, info.field_types) |fname, FType| {
                if (std.mem.eql(u8, fname, uv.tag)) {
                    return @unionInit(T, fname, try fromTree(FType, alloc, uv.payload.*));
                }
            }
            return error.InvalidUnion;
        },
        else => @compileError("edf: unsupported type for decoding: " ++ @typeName(T)),
    }
}

/// Decode EDF bytes into a typed value. Memory owned by the result is
/// allocated with `alloc`; release it with `deinit(T, alloc, value)`.
pub fn decode(comptime T: type, alloc: Allocator, bytes: []const u8) Error!T {
    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const tree = try parse(arena_state.allocator(), bytes);
    return fromTree(T, alloc, tree);
}

/// Free memory owned by a decoded value (recursively).
pub fn deinit(comptime T: type, alloc: Allocator, v: T) void {
    if (T == Pid or T == Ref) return;
    switch (@typeInfo(T)) {
        .pointer => |info| {
            if (info.size == .slice) {
                if (info.child == u8) {
                    alloc.free(v);
                } else {
                    for (v) |item| deinit(info.child, alloc, item);
                    alloc.free(v);
                }
            }
        },
        .array => |info| {
            for (v) |item| deinit(info.child, alloc, item);
        },
        .@"struct" => |info| {
            inline for (info.field_names, info.field_types) |fname, FType| {
                deinit(FType, alloc, @field(v, fname));
            }
        },
        .optional => |info| {
            if (v) |inner| deinit(info.child, alloc, inner);
        },
        .@"union" => {
            switch (v) {
                inline else => |payload| deinit(@TypeOf(payload), alloc, payload),
            }
        },
        else => {},
    }
}

// ---------------------------------------------------------------------------
// Smoke tests
// ---------------------------------------------------------------------------

test "edf round-trips primitives and composites" {
    const alloc = std.testing.allocator;

    {
        const bytes = try encode(alloc, @as(i64, -42));
        defer alloc.free(bytes);
        try std.testing.expectEqual(@as(i64, -42), try decode(i64, alloc, bytes));
    }
    {
        const bytes = try encode(alloc, "hello edf");
        defer alloc.free(bytes);
        const s = try decode([]const u8, alloc, bytes);
        defer deinit([]const u8, alloc, s);
        try std.testing.expectEqualStrings("hello edf", s);
    }
    {
        const W = struct { name: []const u8, n: u32, flag: bool, ratio: f64 };
        const orig = W{ .name = "worker", .n = 7, .flag = true, .ratio = 0.25 };
        const bytes = try encode(alloc, orig);
        defer alloc.free(bytes);
        const got = try decode(W, alloc, bytes);
        defer deinit(W, alloc, got);
        try std.testing.expectEqualStrings(orig.name, got.name);
        try std.testing.expectEqual(orig.n, got.n);
        try std.testing.expectEqual(orig.flag, got.flag);
        try std.testing.expectEqual(orig.ratio, got.ratio);
    }
    {
        const Msg = union(enum) { ping, set: i64, tag: struct { name: []const u8, pid: Pid } };
        const orig: Msg = .{ .tag = .{ .name = "x", .pid = .{ .node = 3, .id = 99 } } };
        const bytes = try encode(alloc, orig);
        defer alloc.free(bytes);
        const got = try decode(Msg, alloc, bytes);
        defer deinit(Msg, alloc, got);
        try std.testing.expectEqual(@as(u64, 99), got.tag.pid.id);
        try std.testing.expectEqualStrings("x", got.tag.name);
    }
    {
        const opt: ?u16 = 515;
        const bytes = try encode(alloc, opt);
        defer alloc.free(bytes);
        try std.testing.expectEqual(@as(?u16, 515), try decode(?u16, alloc, bytes));
        const none: ?u16 = null;
        const bytes2 = try encode(alloc, none);
        defer alloc.free(bytes2);
        try std.testing.expectEqual(@as(?u16, null), try decode(?u16, alloc, bytes2));
    }
    {
        const Color = enum { red, green, blue };
        const bytes = try encode(alloc, Color.green);
        defer alloc.free(bytes);
        try std.testing.expectEqual(Color.green, try decode(Color, alloc, bytes));
    }
    {
        const list = [_]i32{ 1, -2, 3 };
        const bytes = try encode(alloc, list);
        defer alloc.free(bytes);
        const got = try decode([3]i32, alloc, bytes);
        try std.testing.expectEqual(list[1], got[1]);
        const sl: []const i32 = &.{ 4, 5 };
        const b2 = try encode(alloc, sl);
        defer alloc.free(b2);
        const got2 = try decode([]const i32, alloc, b2);
        defer deinit([]const i32, alloc, got2);
        try std.testing.expectEqual(@as(usize, 2), got2.len);
        try std.testing.expectEqual(@as(i32, 5), got2[1]);
    }
}
