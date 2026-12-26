//! Read-only diagnostics client. Only allow fixed paths on IPv4 loopback.
const std = @import("std");
const usage = "usage: otpz-diag PORT node|metrics|crashes|processes|process PID|trace PID [LIMIT]\n";

pub fn path(buf: []u8, args: []const []const u8) ![]const u8 {
    if (args.len == 0) return error.InvalidArguments;
    const command = args[0];
    if (args.len == 1) {
        if (std.mem.eql(u8, command, "node")) return "/api/node";
        if (std.mem.eql(u8, command, "crashes")) return "/api/crashes";
        if (std.mem.eql(u8, command, "metrics")) return "/metrics";
        if (std.mem.eql(u8, command, "processes")) return "/api/processes?limit=100";
        return error.InvalidArguments;
    }
    const id = try std.fmt.parseInt(u64, args[1], 10);
    if (args.len == 2 and std.mem.eql(u8, command, "process")) return std.fmt.bufPrint(buf, "/api/process?pid={d}", .{id});
    if (args.len > 3 or !std.mem.eql(u8, command, "trace")) return error.InvalidArguments;
    const limit = if (args.len == 3) try std.fmt.parseInt(u16, args[2], 10) else 64;
    if (limit > 256) return error.InvalidLimit;
    return std.fmt.bufPrint(buf, "/api/trace?pid={d}&limit={d}", .{ id, limit });
}

pub fn main(init: std.process.Init) !void {
    var it = init.minimal.args.iterate();
    _ = it.next();
    const first = it.next() orelse return std.Io.File.stdout().writeStreamingAll(init.io, usage);
    if (std.mem.eql(u8, first, "--help")) return std.Io.File.stdout().writeStreamingAll(init.io, usage);
    const port = try std.fmt.parseInt(u16, first, 10);
    var args: [3][]const u8 = undefined;
    var len: usize = 0;
    while (it.next()) |arg| {
        if (len == args.len) return error.InvalidArguments;
        args[len] = arg;
        len += 1;
    }
    var buf: [128]u8 = undefined;
    const route = try path(&buf, args[0..len]);
    const addr = std.Io.net.IpAddress{ .ip4 = std.Io.net.Ip4Address.loopback(port) };
    const stream = try addr.connect(init.io, .{ .mode = .stream });
    defer stream.close(init.io);
    var wbuf: [512]u8 = undefined;
    var writer = stream.writer(init.io, &wbuf);
    try writer.interface.print("GET {s} HTTP/1.1\r\nHost: 127.0.0.1:{d}\r\nConnection: close\r\n\r\n", .{ route, port });
    try writer.interface.flush();
    var rbuf: [4096]u8 = undefined;
    var reader = stream.reader(init.io, &rbuf);
    const response = try reader.interface.allocRemaining(init.gpa, .limited(1024 * 1024));
    defer init.gpa.free(response);
    const end = std.mem.find(u8, response, "\r\n\r\n") orelse return error.InvalidResponse;
    if (!std.mem.startsWith(u8, response, "HTTP/1.1 200 ")) return error.ObserverError;
    const body = response[end + 4 ..];
    for (body) |byte| if (byte < 32 and byte != '\n' and byte != '\t') return error.InvalidResponse;
    try std.Io.File.stdout().writeStreamingAll(init.io, body);
    if (!std.mem.endsWith(u8, body, "\n")) try std.Io.File.stdout().writeStreamingAll(init.io, "\n");
}
