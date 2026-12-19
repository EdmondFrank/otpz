const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    // Public library module: `const otp = @import("otpz");`
    const otpz_mod = b.addModule("otpz", .{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .optimize = optimize,
    });

    // Unit tests: one aggregate test root.
    const test_mod = b.createModule(.{
        .root_source_file = b.path("src/tests.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    test_mod.addImport("otpz", otpz_mod);
    const tests = b.addTest(.{ .root_module = test_mod });
    const run_tests = b.addRunArtifact(tests);
    const test_step = b.step("test", "Run all unit tests");
    test_step.dependOn(&run_tests.step);

    // Demo executable.
    const demo_mod = b.createModule(.{
        .root_source_file = b.path("examples/demo.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    demo_mod.addImport("otpz", otpz_mod);
    const demo = b.addExecutable(.{ .name = "otpz-demo", .root_module = demo_mod });
    b.installArtifact(demo);

    const run_cmd = b.addRunArtifact(demo);
    run_cmd.step.dependOn(b.getInstallStep());
    run_cmd.addPassthruArgs();
    const run_step = b.step("run", "Run the otpz demo application");
    run_step.dependOn(&run_cmd.step);

    // Additional examples: `zig build run-<name>`.
    const examples = [_]struct { step: []const u8, file: []const u8, exe: []const u8, desc: []const u8 }{
        .{ .step = "run-ping-pong", .file = "examples/ping_pong.zig", .exe = "otpz-ping-pong", .desc = "Run the ping-pong gen_server example" },
        .{ .step = "run-supervisor-tree", .file = "examples/supervisor_tree.zig", .exe = "otpz-supervisor-tree", .desc = "Run the nested supervisor tree example" },
        .{ .step = "run-distributed", .file = "examples/distributed.zig", .exe = "otpz-distributed", .desc = "Run the two-node distribution example" },
    };
    for (examples) |ex| {
        const mod = b.createModule(.{
            .root_source_file = b.path(ex.file),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        });
        mod.addImport("otpz", otpz_mod);
        const artifact = b.addExecutable(.{ .name = ex.exe, .root_module = mod });
        b.installArtifact(artifact);
        const cmd = b.addRunArtifact(artifact);
        cmd.step.dependOn(b.getInstallStep());
        cmd.addPassthruArgs();
        const step = b.step(ex.step, ex.desc);
        step.dependOn(&cmd.step);
    }

    // Benchmarks: built ReleaseFast by default when the rest of the build is
    // unoptimized so `zig build bench` gives meaningful numbers out of the box.
    const bench_optimize = if (optimize == .debug) .fast else optimize;
    const bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/main.zig"),
        .target = target,
        .optimize = bench_optimize,
        .link_libc = true,
    });
    bench_mod.addImport("otpz", otpz_mod);
    const bench_exe = b.addExecutable(.{ .name = "otpz-bench", .root_module = bench_mod });
    b.installArtifact(bench_exe);
    const bench_cmd = b.addRunArtifact(bench_exe);
    bench_cmd.step.dependOn(b.getInstallStep());
    bench_cmd.addPassthruArgs();
    const bench_step = b.step("bench", "Run EDF, runtime and metrics benchmarks");
    bench_step.dependOn(&bench_cmd.step);
}
