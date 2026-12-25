//! Versioned handshake. Proofs bind both complete hellos in dialer-first order.
const std = @import("std");
const Allocator = std.mem.Allocator;
pub const version = 1;
const required_caps: u32 = 1; // HMAC-SHA256
const prefix = 47;
pub const max_hello = prefix + 1024;
pub const hello_type = 1;
pub const proof_type = 8;

pub const Hello = struct { name: []const u8, frame_limit: u32 };

pub fn hello(alloc: Allocator, io: std.Io, name: []const u8, limit: u32) ![]u8 {
    if (name.len == 0 or name.len > max_hello - prefix) return error.InvalidNodeName;
    const b = try alloc.alloc(u8, prefix + name.len);
    errdefer alloc.free(b);
    @memcpy(b[0..4], "OTPZ");
    b[4] = version;
    std.mem.writeInt(u32, b[5..9], required_caps, .little);
    std.mem.writeInt(u32, b[9..13], limit, .little);
    try io.randomSecure(b[13..45]);
    std.mem.writeInt(u16, b[45..47], @intCast(name.len), .little);
    @memcpy(b[prefix..], name);
    return b;
}

pub fn parse(b: []const u8) !Hello {
    if (b.len <= prefix or b.len > max_hello or !std.mem.eql(u8, b[0..4], "OTPZ") or b[4] != version) return error.BadHello;
    const caps = std.mem.readInt(u32, b[5..9], .little);
    const limit = std.mem.readInt(u32, b[9..13], .little);
    if (caps & required_caps != required_caps or limit == 0 or std.mem.readInt(u16, b[45..47], .little) != b.len - prefix) return error.BadHello;
    return .{ .name = b[prefix..], .frame_limit = limit };
}

pub fn proof(cookie: []const u8, client: bool, first: []const u8, second: []const u8) [32]u8 {
    var h = std.crypto.auth.hmac.sha2.HmacSha256.init(cookie);
    h.update(if (client) "otpz/client" else "otpz/server");
    h.update(first);
    h.update(second);
    var out: [32]u8 = undefined;
    h.final(&out);
    return out;
}
