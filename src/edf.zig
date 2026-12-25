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
//! field name -> value, StringHashMap[Unmanaged] as byte-keyed maps,
//! enums as enum names, tagged unions as {tag, payload},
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
    BufferTooSmall,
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
// Encoding into a caller-supplied buffer (or a sizing pass)
// ---------------------------------------------------------------------------

const BufSink = struct {
    buf: []u8,
    pos: usize = 0,

    fn byte(self: *@This(), b: u8) Error!void {
        if (self.pos >= self.buf.len) return error.BufferTooSmall;
        self.buf[self.pos] = b;
        self.pos += 1;
    }
    fn raw(self: *@This(), bytes: []const u8) Error!void {
        if (self.buf.len - self.pos < bytes.len) return error.BufferTooSmall;
        @memcpy(self.buf[self.pos .. self.pos + bytes.len], bytes);
        self.pos += bytes.len;
    }
    /// Write a tag byte, a u32 length and the bytes in one bounds-checked op.
    fn taggedString(self: *@This(), tag: u8, bytes: []const u8) Error!void {
        if (bytes.len > std.math.maxInt(u32)) return error.InvalidEDF;
        const total = 5 + bytes.len;
        if (self.buf.len - self.pos < total) return error.BufferTooSmall;
        self.buf[self.pos] = tag;
        std.mem.writeInt(u32, self.buf[self.pos + 1 ..][0..4], @intCast(bytes.len), .little);
        @memcpy(self.buf[self.pos + 5 ..][0..bytes.len], bytes);
        self.pos += total;
    }
};

const Counter = struct {
    pos: usize = 0,
    fn byte(self: *@This(), _: u8) Error!void {
        self.pos += 1;
    }
    fn raw(self: *@This(), bytes: []const u8) Error!void {
        self.pos += bytes.len;
    }
    fn taggedString(self: *@This(), _: u8, bytes: []const u8) Error!void {
        if (bytes.len > std.math.maxInt(u32)) return error.InvalidEDF;
        self.pos += 5 + bytes.len;
    }
};

fn writeIntLe(s: anytype, comptime T: type, v: T) Error!void {
    var tmp: [@sizeOf(T)]u8 = undefined;
    std.mem.writeInt(T, &tmp, v, .little);
    try s.raw(&tmp);
}

fn writeStr16(s: anytype, str: []const u8) Error!void {
    if (str.len > std.math.maxInt(u16)) return error.InvalidEDF;
    try writeIntLe(s, u16, @intCast(str.len));
    try s.raw(str);
}

fn writeStr32(s: anytype, str: []const u8) Error!void {
    if (str.len > std.math.maxInt(u32)) return error.InvalidEDF;
    try writeIntLe(s, u32, @intCast(str.len));
    try s.raw(str);
}

// EDF v1 map keys are raw byte strings; other key types need an entry list.
fn stringMap(comptime T: type) ?type {
    if (!@hasDecl(T, "KV") or @typeInfo(T.KV) != .@"struct" or !@hasField(T.KV, "value")) return null;
    const V = @FieldType(T.KV, "value");
    return if (T == std.StringHashMap(V) or T == std.StringHashMapUnmanaged(V)) V else null;
}

fn writeName(s: anytype, comptime T: type, v: T) Error!void {
    if (T == Pid) {
        try s.byte(@backingInt(Tag.pid));
        try writeIntLe(s, u32, v.node);
        try writeIntLe(s, u64, v.id);
        return;
    }
    if (T == Ref) {
        try s.byte(@backingInt(Tag.ref));
        try writeIntLe(s, u64, v);
        return;
    }
    if (@typeInfo(T) == .pointer) {
        const pinfo = @typeInfo(T).pointer;
        if (pinfo.size == .one and @typeInfo(pinfo.child) == .array and @typeInfo(pinfo.child).array.child == u8) {
            try s.taggedString(@backingInt(Tag.string), v[0..v.len]);
            return;
        }
    }
    switch (@typeInfo(T)) {
        .void => try s.byte(@backingInt(Tag.nil)),
        .bool => try s.byte(@backingInt(if (v) Tag.bool_true else Tag.bool_false)),
        .int => |info| {
            if (info.signedness == .signed) {
                if (info.bits > 64) @compileError("edf: integers wider than 64 bits are not supported");
                try s.byte(@backingInt(Tag.int));
                try writeIntLe(s, i64, @intCast(v));
            } else {
                if (info.bits > 64) @compileError("edf: integers wider than 64 bits are not supported");
                try s.byte(@backingInt(Tag.uint));
                try writeIntLe(s, u64, @intCast(v));
            }
        },
        .float => |info| {
            try s.byte(@backingInt(Tag.float));
            const f: f64 = @floatCast(v);
            try writeIntLe(s, u64, @bitCast(f));
            _ = info;
        },
        .optional => |info| {
            if (v) |inner| {
                try s.byte(@backingInt(Tag.list));
                try writeIntLe(s, u32, 1);
                try writeName(s, info.child, inner);
            } else {
                try s.byte(@backingInt(Tag.nil));
            }
        },
        .pointer => |info| {
            if (info.size != .slice) @compileError("edf: only slices are serializable, got " ++ @typeName(T));
            if (info.child == u8) {
                try s.taggedString(@backingInt(Tag.string), v);
            } else {
                try s.byte(@backingInt(Tag.list));
                try writeIntLe(s, u32, @intCast(v.len));
                for (v) |item| try writeName(s, info.child, item);
            }
        },
        .array => |info| {
            try s.byte(@backingInt(Tag.list));
            try writeIntLe(s, u32, @intCast(v.len));
            for (v) |item| try writeName(s, info.child, item);
        },
        .@"struct" => |info| {
            try s.byte(@backingInt(Tag.map));
            if (comptime stringMap(T)) |V| {
                if (v.count() > 1_000_000) return error.InvalidEDF;
                try writeIntLe(s, u32, v.count());
                var it = v.iterator();
                while (it.next()) |entry| {
                    try writeStr32(s, entry.key_ptr.*);
                    try writeName(s, V, entry.value_ptr.*);
                }
                return;
            }
            try writeIntLe(s, u32, @intCast(info.field_names.len));
            inline for (info.field_names, info.field_types) |fname, FType| {
                try writeStr32(s, fname);
                try writeName(s, FType, @field(v, fname));
            }
        },
        .@"enum" => {
            const name = @tagName(v);
            try s.byte(@backingInt(Tag.enum_value));
            try writeStr16(s, name);
        },
        .@"union" => |info| {
            if (info.tag_type == null) @compileError("edf: only tagged unions are serializable, got " ++ @typeName(T));
            switch (v) {
                inline else => |payload, tag| {
                    const name = @tagName(tag);
                    try s.byte(@backingInt(Tag.union_value));
                    try writeStr16(s, name);
                    try writeName(s, @TypeOf(payload), payload);
                },
            }
        },
        else => @compileError("edf: unsupported type for encoding: " ++ @typeName(T)),
    }
}

/// Exact encoded size in bytes, including the version byte.
pub fn encodedSize(value: anytype) Error!usize {
    var counter = Counter{};
    try counter.byte(version);
    try writeName(&counter, @TypeOf(value), value);
    return counter.pos;
}

/// Encode into `buf`, returning the written prefix. Fails with
/// `error.BufferTooSmall` without writing past the end.
pub fn encodeInto(buf: []u8, value: anytype) Error![]u8 {
    var sink = BufSink{ .buf = buf };
    try sink.byte(version);
    try writeName(&sink, @TypeOf(value), value);
    return buf[0..sink.pos];
}

/// Encode a value to EDF bytes. Caller owns the returned slice.
pub fn encode(alloc: Allocator, value: anytype) Error![]u8 {
    const size = try encodedSize(value);
    const buf = try alloc.alloc(u8, size);
    errdefer alloc.free(buf);
    _ = try encodeInto(buf, value);
    return buf;
}

/// Reusable encode buffer. `encode` retains capacity between calls, avoiding
/// a fresh allocation (and its page faults) for every large payload.
pub const Buffer = struct {
    alloc: Allocator,
    list: std.ArrayList(u8) = .empty,

    pub fn init(alloc: Allocator) Buffer {
        return .{ .alloc = alloc };
    }

    pub fn deinit(self: *Buffer) void {
        const alloc = self.alloc;
        self.list.deinit(alloc);
        self.* = .{ .alloc = alloc };
    }

    pub fn reset(self: *Buffer) void {
        self.list.clearRetainingCapacity();
    }

    /// Encode `value` into the retained buffer and return the written slice.
    /// The slice is valid until the next call on this buffer.
    pub fn encode(self: *Buffer, value: anytype) Error![]u8 {
        const size = try encodedSize(value);
        try self.list.ensureTotalCapacity(self.alloc, size);
        self.list.items.len = size;
        errdefer self.list.clearRetainingCapacity();
        const written = try encodeInto(self.list.items, value);
        self.list.items.len = written.len;
        return written;
    }
};

// ---------------------------------------------------------------------------
// Dynamic parse (used for introspection and benchmarks)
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
    if (tag_byte > @backingInt(Tag.union_value)) return error.InvalidEDF;
    const tag: Tag = @fromBackingInt(@intCast(tag_byte));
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
// Direct typed decoding (no intermediate Value tree)
// ---------------------------------------------------------------------------

const Reader = struct {
    bytes: []const u8,
    pos: usize = 0,

    fn byte(self: *Reader) Error!u8 {
        if (self.pos >= self.bytes.len) return error.UnexpectedEOF;
        const b = self.bytes[self.pos];
        self.pos += 1;
        return b;
    }
    fn take(self: *Reader, n: usize) Error![]const u8 {
        if (self.bytes.len - self.pos < n) return error.UnexpectedEOF;
        const out = self.bytes[self.pos .. self.pos + n];
        self.pos += n;
        return out;
    }
    fn intLe(self: *Reader, comptime T: type) Error!T {
        const raw = try self.take(@sizeOf(T));
        return std.mem.readInt(T, raw[0..@sizeOf(T)], .little);
    }
    fn u16le(self: *Reader) Error!u16 {
        return self.intLe(u16);
    }
    fn u32le(self: *Reader) Error!u32 {
        return self.intLe(u32);
    }
    fn u64le(self: *Reader) Error!u64 {
        return self.intLe(u64);
    }
};

fn skipValue(r: *Reader) Error!void {
    const tag_byte = try r.byte();
    if (tag_byte > @backingInt(Tag.union_value)) return error.InvalidEDF;
    const tag: Tag = @fromBackingInt(@intCast(tag_byte));
    switch (tag) {
        .nil, .bool_false, .bool_true => {},
        .int, .uint, .float, .ref => _ = try r.take(8),
        .string, .binary => {
            const n = try r.u32le();
            _ = try r.take(n);
        },
        .atom, .enum_value => {
            const n = try r.u16le();
            _ = try r.take(n);
        },
        .pid => {
            _ = try r.take(4 + 8);
        },
        .list => {
            const n = try r.u32le();
            if (n > 1_000_000) return error.InvalidEDF;
            var i: u32 = 0;
            while (i < n) : (i += 1) try skipValue(r);
        },
        .map => {
            const n = try r.u32le();
            if (n > 1_000_000) return error.InvalidEDF;
            var i: u32 = 0;
            while (i < n) : (i += 1) {
                const klen = try r.u32le();
                if (klen > 1 << 20) return error.InvalidEDF;
                _ = try r.take(klen);
                try skipValue(r);
            }
        },
        .union_value => {
            const n = try r.u16le();
            _ = try r.take(n);
            try skipValue(r);
        },
    }
}

fn cleanup(comptime T: type, alloc: Allocator, v: T, borrow: bool) void {
    if (T == Pid or T == Ref) return;
    switch (@typeInfo(T)) {
        .pointer => |info| {
            if (info.size == .slice) {
                if (info.child == u8) {
                    if (!(borrow and info.attrs.@"const")) {
                        if (v.len > 0) alloc.free(v);
                    }
                } else {
                    for (v) |item| cleanup(info.child, alloc, item, borrow);
                    if (v.len > 0) alloc.free(v);
                }
            }
        },
        .array => |info| {
            for (v) |item| cleanup(info.child, alloc, item, borrow);
        },
        .@"struct" => |info| {
            if (comptime stringMap(T)) |V| {
                var map = v;
                var it = map.iterator();
                while (it.next()) |entry| {
                    cleanup([]const u8, alloc, entry.key_ptr.*, borrow);
                    cleanup(V, alloc, entry.value_ptr.*, borrow);
                }
                if (T == std.StringHashMap(V)) map.deinit() else map.deinit(alloc);
                return;
            }
            inline for (info.field_names, info.field_types) |fname, FType| {
                cleanup(FType, alloc, @field(v, fname), borrow);
            }
        },
        .optional => |info| {
            if (v) |inner| cleanup(info.child, alloc, inner, borrow);
        },
        .@"union" => {
            switch (v) {
                inline else => |payload| cleanup(@TypeOf(payload), alloc, payload, borrow),
            }
        },
        else => {},
    }
}

fn decodeValue(comptime T: type, r: *Reader, alloc: Allocator, borrow: bool) Error!T {
    if (T == Pid) {
        const tag = try r.byte();
        if (tag != @backingInt(Tag.pid)) return error.InvalidEDF;
        const node = try r.u32le();
        const id = try r.u64le();
        return .{ .node = node, .id = id };
    }
    if (T == Ref) {
        const tag = try r.byte();
        if (tag == @backingInt(Tag.ref)) return try r.u64le();
        if (tag == @backingInt(Tag.uint)) return try r.u64le();
        if (tag == @backingInt(Tag.int)) {
            const i = try r.intLe(i64);
            if (i < 0) return error.InvalidEDF;
            return @intCast(i);
        }
        return error.InvalidEDF;
    }
    switch (@typeInfo(T)) {
        .void => {
            const tag = try r.byte();
            if (tag != @backingInt(Tag.nil)) return error.InvalidEDF;
            return {};
        },
        .bool => {
            const tag = try r.byte();
            return switch (tag) {
                @backingInt(Tag.bool_false) => false,
                @backingInt(Tag.bool_true) => true,
                else => error.InvalidEDF,
            };
        },
        .int => |info| {
            const tag = try r.byte();
            const raw: i64 = switch (tag) {
                @backingInt(Tag.int) => try r.intLe(i64),
                @backingInt(Tag.uint) => std.math.cast(i64, try r.u64le()) orelse return error.InvalidEDF,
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
            const tag = try r.byte();
            const f: f64 = switch (tag) {
                @backingInt(Tag.float) => @bitCast(try r.u64le()),
                @backingInt(Tag.int) => @floatFromInt(try r.intLe(i64)),
                @backingInt(Tag.uint) => @floatFromInt(try r.u64le()),
                else => return error.InvalidEDF,
            };
            _ = info;
            return @floatCast(f);
        },
        .@"enum" => {
            const tag = try r.byte();
            const name: []const u8 = switch (tag) {
                @backingInt(Tag.enum_value), @backingInt(Tag.atom) => blk: {
                    const n = try r.u16le();
                    break :blk try r.take(n);
                },
                @backingInt(Tag.string) => blk: {
                    const n = try r.u32le();
                    break :blk try r.take(n);
                },
                else => return error.InvalidEDF,
            };
            return std.meta.stringToEnum(T, name) orelse error.InvalidEnum;
        },
        .optional => |info| {
            const tag = try r.byte();
            if (tag == @backingInt(Tag.nil)) return null;
            if (tag != @backingInt(Tag.list)) return error.InvalidEDF;
            const n = try r.u32le();
            if (n != 1) return error.InvalidEDF;
            return try decodeValue(info.child, r, alloc, borrow);
        },
        .pointer => |info| {
            if (info.size != .slice) @compileError("edf: only slices are supported for decoding, got " ++ @typeName(T));
            if (info.child == u8) {
                const tag = try r.byte();
                if (tag == @backingInt(Tag.nil)) {
                    const empty: []const u8 = &.{};
                    if (info.attrs.@"const") return empty;
                    return @constCast(empty);
                }
                const s: []const u8 = switch (tag) {
                    @backingInt(Tag.string), @backingInt(Tag.binary), @backingInt(Tag.atom) => blk: {
                        const n = try r.u32le();
                        break :blk try r.take(n);
                    },
                    else => return error.InvalidEDF,
                };
                if (info.attrs.@"const") {
                    if (borrow) return @ptrCast(s);
                }
                return try alloc.dupe(u8, s);
            }
            const tag = try r.byte();
            var n: u32 = 0;
            if (tag == @backingInt(Tag.nil)) {
                n = 0;
            } else if (tag == @backingInt(Tag.list)) {
                n = try r.u32le();
                if (n > 1_000_000) return error.InvalidEDF;
            } else return error.InvalidEDF;
            const out = try alloc.alloc(info.child, n);
            var filled: usize = 0;
            errdefer {
                for (out[0..filled]) |item| cleanup(info.child, alloc, item, borrow);
                if (out.len > 0) alloc.free(out);
            }
            for (out, 0..) |*dst, i| {
                dst.* = try decodeValue(info.child, r, alloc, borrow);
                filled = i + 1;
            }
            return out;
        },
        .array => |info| {
            const tag = try r.byte();
            if (tag != @backingInt(Tag.list)) return error.InvalidEDF;
            const n = try r.u32le();
            if (n != info.len) return error.InvalidEDF;
            var out: [info.len]info.child = undefined;
            var filled: usize = 0;
            errdefer {
                var i: usize = 0;
                while (i < filled) : (i += 1) cleanup(info.child, alloc, out[i], borrow);
            }
            for (&out, 0..) |*dst, i| {
                dst.* = try decodeValue(info.child, r, alloc, borrow);
                filled = i + 1;
            }
            return out;
        },
        .@"struct" => |info| {
            const tag = try r.byte();
            if (tag != @backingInt(Tag.map)) return error.InvalidEDF;
            const n = try r.u32le();
            if (n > 1_000_000) return error.InvalidEDF;
            if (comptime stringMap(T)) |V| {
                if (n > (r.bytes.len - r.pos) / 5) return error.InvalidEDF;
                const managed = T == std.StringHashMap(V);
                var map: T = if (managed) .init(alloc) else .empty;
                errdefer cleanup(T, alloc, map, borrow);
                for (0..n) |_| {
                    const raw = try r.take(try r.u32le());
                    if (map.contains(raw)) return error.InvalidEDF;
                    const key = if (borrow) raw else try alloc.dupe(u8, raw);
                    errdefer if (!borrow) alloc.free(key);
                    const value = try decodeValue(V, r, alloc, borrow);
                    errdefer cleanup(V, alloc, value, borrow);
                    if (managed) try map.put(key, value) else try map.put(alloc, key, value);
                }
                return map;
            }
            var out: T = undefined;
            var seen: [info.field_names.len]bool = undefined;
            @memset(&seen, false);
            errdefer {
                inline for (info.field_names, info.field_types, 0..) |fname, FType, fi| {
                    if (seen[fi]) cleanup(FType, alloc, @field(out, fname), borrow);
                }
            }
            var entry_i: u32 = 0;
            while (entry_i < n) : (entry_i += 1) {
                const klen = try r.u32le();
                if (klen > 1 << 20) return error.InvalidEDF;
                const key = try r.take(klen);
                var matched = false;
                inline for (info.field_names, info.field_types, 0..) |fname, FType, fi| {
                    if (std.mem.eql(u8, key, fname)) {
                        @field(out, fname) = try decodeValue(FType, r, alloc, borrow);
                        seen[fi] = true;
                        matched = true;
                    }
                }
                if (!matched) try skipValue(r);
            }
            inline for (info.field_names, info.field_types, 0..) |fname, FType, fi| {
                if (!seen[fi]) {
                    if (@typeInfo(FType) == .optional) {
                        @field(out, fname) = null;
                    } else {
                        return error.MissingField;
                    }
                }
            }
            return out;
        },
        .@"union" => |info| {
            if (info.tag_type == null) @compileError("edf: only tagged unions are supported for decoding");
            const tag = try r.byte();
            if (tag != @backingInt(Tag.union_value)) return error.InvalidEDF;
            const n = try r.u16le();
            const name = try r.take(n);
            inline for (info.field_names, info.field_types) |fname, FType| {
                if (std.mem.eql(u8, name, fname)) {
                    const payload = try decodeValue(FType, r, alloc, borrow);
                    return @unionInit(T, fname, payload);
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
    var r = Reader{ .bytes = bytes };
    const ver = try r.byte();
    if (ver != version) return error.InvalidEDF;
    return decodeValue(T, &r, alloc, false);
}

/// Decode EDF bytes into a typed value, borrowing `[]const u8` fields from
/// `bytes` instead of duplicating them. The result is only valid while
/// `bytes` is alive; other owned data (slices of non-u8) is allocated with
/// `alloc`. Use `deinitBorrowed` instead of `deinit` for this result.
pub fn decodeBorrowed(comptime T: type, alloc: Allocator, bytes: []const u8) Error!T {
    var r = Reader{ .bytes = bytes };
    const ver = try r.byte();
    if (ver != version) return error.InvalidEDF;
    return decodeValue(T, &r, alloc, true);
}

/// Release containers and owned fields without freeing borrowed strings.
pub fn deinitBorrowed(comptime T: type, alloc: Allocator, v: T) void {
    cleanup(T, alloc, v, true);
}

/// Free memory owned by a decoded value (recursively).
pub fn deinit(comptime T: type, alloc: Allocator, v: T) void {
    cleanup(T, alloc, v, false);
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
    {
        const bytes = try encode(alloc, "borrowed");
        const s = try decodeBorrowed([]const u8, alloc, bytes);
        try std.testing.expectEqualStrings("borrowed", s);
        try std.testing.expectEqual(@as(usize, 8), s.len);
        alloc.free(bytes);
    }
}
