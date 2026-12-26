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

    // Longer seeded runs use the Zig test runner's allocation leak checks.
    const stress_options = b.addOptions();
    stress_options.addOption(u64, "seed", b.option(u64, "scenario-seed", "Lifecycle and EDF generation seed") orelse 42);
    stress_options.addOption(u32, "steps", b.option(u32, "soak-steps", "Actor operations per fixture") orelse 256);
    stress_options.addOption(u32, "rounds", b.option(u32, "soak-rounds", "Independent fixture lifecycles") orelse 8);
    stress_options.addOption(u32, "cases", b.option(u32, "edf-cases", "Generated EDF values") orelse 4096);
    for ([_][]const u8{ "soak", "fuzz-edf" }) |name| {
        const soak = std.mem.eql(u8, name, "soak");
        const stress = b.createModule(.{
            .root_source_file = b.path("src/stress.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        });
        stress.addImport("otpz", otpz_mod);
        stress.addOptions("scenario", stress_options);
        const runner = b.addRunArtifact(b.addTest(.{
            .root_module = stress,
            .filters = if (soak) &.{"lifecycle"} else &.{"EDF"},
        }));
        runner.has_side_effects = true;
        b.step(name, if (soak) "Run seeded multi-node lifecycle soak" else "Run seeded EDF round-trip fuzz checks").dependOn(&runner.step);
    }

    const generator = b.addExecutable(.{ .name = "otpz-new", .root_module = b.createModule(.{
        .root_source_file = b.path("src/new.zig"),
        .target = b.graph.host,
        .optimize = optimize,
    }) });
    const generate = b.addRunArtifact(generator);
    generate.setCwd(b.path("."));
    generate.addPassthruArgs();
    generate.has_side_effects = true;
    b.step("new", "Create an offline starter: zig build new -- NAME").dependOn(&generate.step);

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

    const diag = b.addExecutable(.{ .name = "otpz-diag", .root_module = b.createModule(.{
        .root_source_file = b.path("src/diag.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    }) });
    b.installArtifact(diag);
    const run_diag = b.addRunArtifact(diag);
    run_diag.addPassthruArgs();
    b.step("diag", "Read diagnostics from a loopback observer").dependOn(&run_diag.step);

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
        .{ .step = "run-tour-01", .file = "examples/tour/01_first_actor.zig", .exe = "otpz-tour-01", .desc = "Tour 01: first actor (async send, sync call, registered name)" },
        .{ .step = "run-tour-02", .file = "examples/tour/02_supervision.zig", .exe = "otpz-tour-02", .desc = "Tour 02: supervision, crash restart and restart intensity" },
        .{ .step = "run-tour-03", .file = "examples/tour/03_application.zig", .exe = "otpz-tour-03", .desc = "Tour 03: application with env, supervisor and results collector" },
        .{ .step = "run-tour-04", .file = "examples/tour/04_network.zig", .exe = "otpz-tour-04", .desc = "Tour 04: two nodes, remote call/send by name" },
        .{ .step = "run-tour-05", .file = "examples/tour/05_gen_statem.zig", .exe = "otpz-tour-05", .desc = "Tour 05: gen_statem states, transitions and timeouts" },
        .{ .step = "run-tour-06", .file = "examples/tour/06_dynamic_supervisor.zig", .exe = "otpz-tour-06", .desc = "Tour 06: dynamic children by id, auto_shutdown" },
        .{ .step = "run-tour-07", .file = "examples/tour/07_application_lifecycle.zig", .exe = "otpz-tour-07", .desc = "Tour 07: application phases, hooks, included apps, layered env" },
        .{ .step = "run-tour-08", .file = "examples/tour/08_sys.zig", .exe = "otpz-tour-08", .desc = "Tour 08: sys get/replace state, trace and suspend/resume" },
        .{ .step = "run-tour-09", .file = "examples/tour/09_remote.zig", .exe = "otpz-tour-09", .desc = "Tour 09: authorized remote spawn, monitor and stop" },
        .{ .step = "run-tour-10", .file = "examples/tour/10_rpc.zig", .exe = "otpz-tour-10", .desc = "Tour 10: split-phase RPC and partial multicall results" },
        .{ .step = "run-tour-11", .file = "examples/tour/11_pipeline.zig", .exe = "otpz-tour-11", .desc = "Tour 11: bounded typed pipeline stages" },
        .{ .step = "run-tour-12", .file = "examples/tour/12_saga.zig", .exe = "otpz-tour-12", .desc = "Tour 12: compensating a failed order" },
        .{ .step = "run-tour-13", .file = "examples/tour/13_json.zig", .exe = "otpz-tour-13", .desc = "Tour 13: JSON and EDF interoperability" },
        .{ .step = "run-observer", .file = "examples/observer.zig", .exe = "otpz-observer", .desc = "Run the observer demo (embedded HTTP UI/API)" },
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
    // Benchmarks import a ReleaseFast build of the library itself; the default
    // `otpz` module follows the top-level optimize mode (Debug unless
    // -Doptimize is passed).
    const otpz_bench_mod = b.createModule(.{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .optimize = bench_optimize,
    });
    const tls = b.option(bool, "tls", "Enable OpenSSL mutual TLS for distribution") orelse false;
    const options = b.addOptions();
    options.addOption(bool, "tls", tls);
    for ([_]*std.Build.Module{ otpz_mod, otpz_bench_mod }) |mod| {
        mod.addOptions("otpz_options", options);
        if (tls) {
            mod.addCSourceFile(.{ .file = b.path("src/dist_tls.c") });
            mod.linkSystemLibrary("openssl", .{ .use_pkg_config = .force });
            mod.link_libc = true;
        }
    }
    if (tls) {
        test_mod.addCSourceFile(.{ .file = b.path("src/test_tls.c") });
        test_mod.linkSystemLibrary("openssl", .{ .use_pkg_config = .force });
    }
    const bench_mod = b.createModule(.{
        .root_source_file = b.path("bench/main.zig"),
        .target = target,
        .optimize = bench_optimize,
        .link_libc = true,
    });
    bench_mod.addImport("otpz", otpz_bench_mod);
    const bench_exe = b.addExecutable(.{ .name = "otpz-bench", .root_module = bench_mod });
    b.installArtifact(bench_exe);
    const bench_cmd = b.addRunArtifact(bench_exe);
    bench_cmd.step.dependOn(b.getInstallStep());
    bench_cmd.addPassthruArgs();
    const bench_step = b.step("bench", "Run EDF, runtime and metrics benchmarks");
    bench_step.dependOn(&bench_cmd.step);

    // Ping benchmarks aligned with ergo-services/benchmarks/ping.
    const bench_ping_mod = b.createModule(.{
        .root_source_file = b.path("bench/ping.zig"),
        .target = target,
        .optimize = bench_optimize,
        .link_libc = true,
    });
    bench_ping_mod.addImport("otpz", otpz_bench_mod);
    const bench_ping_exe = b.addExecutable(.{ .name = "otpz-bench-ping", .root_module = bench_ping_mod });
    b.installArtifact(bench_ping_exe);
    const bench_ping_cmd = b.addRunArtifact(bench_ping_exe);
    bench_ping_cmd.step.dependOn(b.getInstallStep());
    bench_ping_cmd.addPassthruArgs();
    const bench_ping_step = b.step("bench-ping", "Run ping benchmarks aligned with ergo-services/benchmarks");
    bench_ping_step.dependOn(&bench_ping_cmd.step);

    // Memory usage benchmark aligned with ergo-services/benchmarks/memusage.
    const bench_mem_mod = b.createModule(.{
        .root_source_file = b.path("bench/memusage.zig"),
        .target = target,
        .optimize = bench_optimize,
        .link_libc = true,
    });
    bench_mem_mod.addImport("otpz", otpz_bench_mod);
    const bench_mem_exe = b.addExecutable(.{ .name = "otpz-bench-memusage", .root_module = bench_mem_mod });
    b.installArtifact(bench_mem_exe);
    const bench_mem_cmd = b.addRunArtifact(bench_mem_exe);
    bench_mem_cmd.step.dependOn(b.getInstallStep());
    bench_mem_cmd.addPassthruArgs();
    const bench_mem_step = b.step("bench-memusage", "Run the memory usage per-process benchmark");
    bench_mem_step.dependOn(&bench_mem_cmd.step);

    // Distributed pub/sub benchmark aligned with
    // ergo-services/benchmarks/distributed-pub-sub-1M.
    const bench_pubsub_mod = b.createModule(.{
        .root_source_file = b.path("bench/pubsub.zig"),
        .target = target,
        .optimize = bench_optimize,
        .link_libc = true,
    });
    bench_pubsub_mod.addImport("otpz", otpz_bench_mod);
    const bench_pubsub_exe = b.addExecutable(.{ .name = "otpz-bench-pubsub", .root_module = bench_pubsub_mod });
    b.installArtifact(bench_pubsub_exe);
    const bench_pubsub_cmd = b.addRunArtifact(bench_pubsub_exe);
    bench_pubsub_cmd.step.dependOn(b.getInstallStep());
    bench_pubsub_cmd.addPassthruArgs();
    const bench_pubsub_step = b.step("bench-pubsub", "Run the distributed pub/sub benchmark");
    bench_pubsub_step.dependOn(&bench_pubsub_cmd.step);
}
