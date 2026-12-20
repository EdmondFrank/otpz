//! Minimal stackful fiber context switch.
//!
//! Unlike `std.Io.fiber.contextSwitch` (which only stores sp/fp/pc and relies
//! on the compiler spilling everything else around the inline asm), this
//! switch saves and restores the full callee-saved register set into the
//! `Context` struct itself. Callers keep ordinary Zig locals in registers
//! across a switch and are preserved per-fiber.
const std = @import("std");
const builtin = @import("builtin");

pub const supported = switch (builtin.cpu.arch) {
    .aarch64, .x86_64 => true,
    else => false,
};

pub const Context = switch (builtin.cpu.arch) {
    .aarch64 => extern struct {
        x19: u64 = 0,
        x20: u64 = 0,
        x21: u64 = 0,
        x22: u64 = 0,
        x23: u64 = 0,
        x24: u64 = 0,
        x25: u64 = 0,
        x26: u64 = 0,
        x27: u64 = 0,
        x28: u64 = 0,
        x29: u64 = 0,
        x30: u64 = 0,
        sp: u64 = 0,
        d8: u64 = 0,
        d9: u64 = 0,
        d10: u64 = 0,
        d11: u64 = 0,
        d12: u64 = 0,
        d13: u64 = 0,
        d14: u64 = 0,
        d15: u64 = 0,
    },
    .x86_64 => extern struct {
        rsp: u64 = 0,
        rbx: u64 = 0,
        rbp: u64 = 0,
        r12: u64 = 0,
        r13: u64 = 0,
        r14: u64 = 0,
        r15: u64 = 0,
    },
    else => @compileError("fiber: unsupported architecture"),
};

pub const Func = *const fn (ctx: *anyopaque) callconv(.withStackAlign(.c, 16)) noreturn;

pub const Entry = struct {
    func: Func,
    arg: *anyopaque,
};

/// Build a fresh context that starts in `fiberEntry` on the stack ending at
/// `stack_top` (one past the last usable byte), pointing at `entry`.
pub fn initContext(stack_top: [*]u8, entry: *Entry) Context {
    comptime if (!supported) @compileError("fiber: unsupported architecture");
    const top = @intFromPtr(stack_top);
    return switch (builtin.cpu.arch) {
        .aarch64 => blk: {
            const sp = std.mem.alignBackward(usize, top, 16) - 16;
            const slot: *usize = @ptrFromInt(sp);
            slot.* = @intFromPtr(entry);
            break :blk .{ .sp = sp, .x29 = 0, .x30 = @intFromPtr(&fiberEntry) };
        },
        .x86_64 => blk: {
            const ret_slot = std.mem.alignBackward(usize, top, 16) - 16;
            const ret: *usize = @ptrFromInt(ret_slot);
            ret.* = @intFromPtr(&fiberEntry);
            const arg_slot: *usize = @ptrFromInt(ret_slot + 8);
            arg_slot.* = @intFromPtr(entry);
            break :blk .{ .rsp = ret_slot, .rbp = 0 };
        },
        else => unreachable,
    };
}

/// Save the current context into `old` and resume `new`.
pub inline fn switchContext(old: *Context, new: *const Context) void {
    switch (builtin.cpu.arch) {
        .aarch64 => asm volatile (
            \\ bl %[core]
            :
            : [core] "X" (&switchCore),
              [old] "{x0}" (old),
              [new] "{x1}" (new),
            : .{
              .x0 = true,
              .x1 = true,
              .x2 = true,
              .x3 = true,
              .x4 = true,
              .x5 = true,
              .x6 = true,
              .x7 = true,
              .x8 = true,
              .x9 = true,
              .x10 = true,
              .x11 = true,
              .x12 = true,
              .x13 = true,
              .x14 = true,
              .x15 = true,
              .x16 = true,
              .x17 = true,
              .z0 = true,
              .z1 = true,
              .z2 = true,
              .z3 = true,
              .z4 = true,
              .z5 = true,
              .z6 = true,
              .z7 = true,
              .memory = true,
            }),
        .x86_64 => asm volatile (
            \\ call *%[core]
            :
            : [core] "r" (&switchCore),
              [old] "{rdi}" (old),
              [new] "{rsi}" (new),
            : .{
              .rax = true,
              .rcx = true,
              .rdx = true,
              .rdi = true,
              .rsi = true,
              .r8 = true,
              .r9 = true,
              .r10 = true,
              .r11 = true,
              .xmm0 = true,
              .xmm1 = true,
              .xmm2 = true,
              .xmm3 = true,
              .xmm4 = true,
              .xmm5 = true,
              .xmm6 = true,
              .xmm7 = true,
              .memory = true,
            }),
        else => @compileError("fiber: unsupported architecture"),
    }
}

/// The asm reads `old`/`new` from the System V argument registers (rdi/rsi on
/// x86_64, x0/x1 on aarch64) directly, so the naked stub takes no parameters
/// (the x86_64 self-hosted backend does not support naked functions with
/// parameters). `switchContext` still passes the pointers in those registers.
fn switchCore() callconv(.naked) void {
    switch (builtin.cpu.arch) {
        .aarch64 => asm volatile (
            \\ stp x19, x20, [x0, #0]
            \\ stp x21, x22, [x0, #16]
            \\ stp x23, x24, [x0, #32]
            \\ stp x25, x26, [x0, #48]
            \\ stp x27, x28, [x0, #64]
            \\ stp x29, x30, [x0, #80]
            \\ mov x2, sp
            \\ str x2, [x0, #96]
            \\ stp d8, d9, [x0, #104]
            \\ stp d10, d11, [x0, #120]
            \\ stp d12, d13, [x0, #136]
            \\ stp d14, d15, [x0, #152]
            \\ ldp x19, x20, [x1, #0]
            \\ ldp x21, x22, [x1, #16]
            \\ ldp x23, x24, [x1, #32]
            \\ ldp x25, x26, [x1, #48]
            \\ ldp x27, x28, [x1, #64]
            \\ ldp x29, x30, [x1, #80]
            \\ ldp d8, d9, [x1, #104]
            \\ ldp d10, d11, [x1, #120]
            \\ ldp d12, d13, [x1, #136]
            \\ ldp d14, d15, [x1, #152]
            \\ ldr x2, [x1, #96]
            \\ mov sp, x2
            \\ ret
            ::: .{ .memory = true }),
        .x86_64 => asm volatile (
            \\ movq %%rsp, 0(%%rdi)
            \\ movq %%rbx, 8(%%rdi)
            \\ movq %%rbp, 16(%%rdi)
            \\ movq %%r12, 24(%%rdi)
            \\ movq %%r13, 32(%%rdi)
            \\ movq %%r14, 40(%%rdi)
            \\ movq %%r15, 48(%%rdi)
            \\ movq 0(%%rsi), %%rsp
            \\ movq 8(%%rsi), %%rbx
            \\ movq 16(%%rsi), %%rbp
            \\ movq 24(%%rsi), %%r12
            \\ movq 32(%%rsi), %%r13
            \\ movq 40(%%rsi), %%r14
            \\ movq 48(%%rsi), %%r15
            \\ ret
            ::: .{ .memory = true }),
        else => @compileError("fiber: unsupported architecture"),
    }
}

fn fiberEntry() callconv(.naked) void {
    switch (builtin.cpu.arch) {
        .aarch64 => asm volatile (
            \\ ldr x0, [sp]
            \\ add sp, sp, #16
            \\ mov x29, #0
            \\ mov x30, #0
            \\ b %[main]
            :
            : [main] "X" (&fiberMain),
        ),
        .x86_64 => asm volatile (
            \\ movq (%%rsp), %%rdi
            \\ xorl %%ebp, %%ebp
            \\ jmp *%[main]
            :
            : [main] "r" (&fiberMain),
            : .{ .rdi = true }),
        else => @compileError("fiber: unsupported architecture"),
    }
}

fn fiberMain(entry_ptr: *anyopaque) callconv(.withStackAlign(.c, 16)) noreturn {
    const entry: *Entry = @ptrCast(@alignCast(entry_ptr));
    entry.func(entry.arg);
}

test "fiber: switch to a fiber and back twice" {
    const Sched = struct {
        var scheduler_ctx: Context = undefined;
        var fiber_ctx: Context = undefined;
        var entry: Entry = undefined;
        var trace: [8]u32 = undefined;
        var n: usize = 0;

        fn ping(ctx: *anyopaque) callconv(.withStackAlign(.c, 16)) noreturn {
            _ = ctx;
            trace[n] = 1;
            n += 1;
            switchContext(&fiber_ctx, &scheduler_ctx);
            trace[n] = 3;
            n += 1;
            switchContext(&fiber_ctx, &scheduler_ctx);
            trace[n] = 5;
            n += 1;
            switchContext(&fiber_ctx, &scheduler_ctx);
            unreachable;
        }
    };
    var stack: [64 * 1024]u8 align(16) = undefined;
    var dummy: u8 = 0;
    Sched.entry = .{ .func = Sched.ping, .arg = @ptrCast(&dummy) };
    Sched.fiber_ctx = initContext(&stack, &Sched.entry);
    Sched.trace[Sched.n] = 0;
    Sched.n += 1;
    switchContext(&Sched.scheduler_ctx, &Sched.fiber_ctx);
    Sched.trace[Sched.n] = 2;
    Sched.n += 1;
    switchContext(&Sched.scheduler_ctx, &Sched.fiber_ctx);
    Sched.trace[Sched.n] = 4;
    Sched.n += 1;
    switchContext(&Sched.scheduler_ctx, &Sched.fiber_ctx);
    Sched.trace[Sched.n] = 6;
    Sched.n += 1;
    try std.testing.expectEqualSlices(u32, &.{ 0, 1, 2, 3, 4, 5, 6 }, Sched.trace[0..7]);
    try std.testing.expectEqual(@as(usize, 7), Sched.n);
}
