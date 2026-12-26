//! Opt-in JSON documents at application boundaries. EDF remains the wire codec.
const std = @import("std");
const Allocator = std.mem.Allocator;

pub const max_document_bytes = 1024 * 1024;
pub const Parsed = std.json.Parsed;

/// Caller owns the returned bytes. Stringify wide integers as decimal strings
/// outside the interoperable range of IEEE-754 doubles.
pub fn encode(alloc: Allocator, value: anytype) ![]u8 {
    const bytes = try std.json.Stringify.valueAlloc(alloc, value, .{ .emit_nonportable_numbers_as_strings = true });
    errdefer alloc.free(bytes);
    if (bytes.len > max_document_bytes) return error.DocumentTooLarge;
    if (!try std.json.validate(alloc, bytes)) return error.InvalidJson;
    return bytes;
}

/// Copy all strings. Release the entire decoded tree with parsed.deinit().
pub fn decode(comptime T: type, alloc: Allocator, bytes: []const u8) !Parsed(T) {
    if (bytes.len > max_document_bytes) return error.DocumentTooLarge;
    return std.json.parseFromSlice(T, alloc, bytes, .{ .allocate = .alloc_always });
}

/// Plain strings may alias bytes. Keep the input immutable and alive until
/// parsed.deinit(), which also frees escaped strings and container storage.
pub fn decodeBorrowed(comptime T: type, alloc: Allocator, bytes: []const u8) !Parsed(T) {
    if (bytes.len > max_document_bytes) return error.DocumentTooLarge;
    return std.json.parseFromSlice(T, alloc, bytes, .{ .allocate = .alloc_if_needed });
}
