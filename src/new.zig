//! Generate a child project with a local path dependency on this checkout.
const std = @import("std");
const Dir = std.Io.Dir;
const usage = "usage: zig build new -- NAME\n";

fn validate(name: []const u8) !void {
    if (name.len == 0 or name.len > 64 or !std.ascii.isLower(name[0])) return error.InvalidProjectName;
    for (name) |ch| {
        if (!std.ascii.isLower(ch) and !std.ascii.isDigit(ch) and ch != '-' and ch != '_') return error.InvalidProjectName;
    }
    for ([_][]const u8{ "otpz", "zig-out", "zig-cache", "con", "prn", "aux", "nul" }) |reserved| {
        if (std.mem.eql(u8, name, reserved)) return error.InvalidProjectName;
    }
    if (name.len == 4 and (std.mem.eql(u8, name[0..3], "com") or std.mem.eql(u8, name[0..3], "lpt")) and name[3] >= '1' and name[3] <= '9') return error.InvalidProjectName;
}

fn write(dir: Dir, io: std.Io, path: []const u8, bytes: []const u8) !void {
    const file = try dir.createFile(io, path, .{ .exclusive = true });
    defer file.close(io);
    try file.writeStreamingAll(io, bytes);
}

pub fn generate(parent: Dir, io: std.Io, name: []const u8) !void {
    try validate(name);
    var identifier: [64]u8 = undefined;
    const package = identifier[0..name.len];
    for (name, package) |ch, *out| out.* = if (ch == '-') '_' else ch;
    if (std.zig.Token.getKeyword(package) != null) return error.InvalidProjectName;
    var nonce: u64 = undefined;
    try io.randomSecure(std.mem.asBytes(&nonce));
    var tmp: [48]u8 = undefined;
    const staging = try std.fmt.bufPrint(&tmp, ".otpz-new-{x}", .{nonce});
    try parent.createDir(io, staging, .default_dir);
    errdefer parent.deleteTree(io, staging) catch {};
    {
        const dir = try parent.openDir(io, staging, .{ .follow_symlinks = false });
        defer dir.close(io);
        try dir.createDir(io, "src", .default_dir);
        // Zig fingerprints combine the package name CRC with a fresh identifier.
        const fingerprint = (@as(u64, std.hash.Crc32.hash(package)) << 32) | @as(u32, @truncate(nonce));
        var buf: [1024]u8 = undefined;
        const manifest = try std.fmt.bufPrint(&buf,
            \\.{{
            \\    .name = .{s},
            \\    .version = "0.1.0",
            \\    .fingerprint = 0x{x},
            \\    .minimum_zig_version = "0.17.0",
            \\    .dependencies = .{{ .otpz = .{{ .path = ".." }} }},
            \\    .paths = .{{ "build.zig", "build.zig.zon", "src", "README.md" }},
            \\}}
            \\
        , .{ package, fingerprint });
        try write(dir, io, "build.zig.zon", manifest);
        try write(dir, io, "build.zig", @embedFile("starter/build.zig.in"));
        try write(dir, io, "src/main.zig", @embedFile("starter/main.zig.in"));
        try write(dir, io, "src/pipeline.zig", @embedFile("starter/pipeline.zig.in"));
        try write(dir, io, ".gitignore", ".zig-cache/\nzig-out/\n");
        try write(dir, io, "README.md", try std.fmt.bufPrint(&buf,
            \\# {s}
            \\
            \\Use Zig 0.17.0. Run `zig build test`, `zig build run` (actor), or
            \\`zig build pipeline` (filtered readings). `zig build` installs the actor.
            \\
            \\The otpz dependency points to the parent checkout. If you move this
            \\project, update `.otpz.path` in `build.zig.zon` to match.
            \\
        , .{name}));
    }
    try parent.renamePreserve(staging, parent, name, io);
}

pub fn main(init: std.process.Init) !void {
    var args = init.minimal.args.iterate();
    _ = args.next();
    const name = args.next() orelse return error.MissingProjectName;
    if (args.next() != null) return error.InvalidArguments;
    if (std.mem.eql(u8, name, "--help")) return std.Io.File.stdout().writeStreamingAll(init.io, usage);
    try generate(Dir.cwd(), init.io, name);
    std.debug.print("Created {s}/. Run: cd {s} && zig build test && zig build run && zig build pipeline\n", .{ name, name });
}
