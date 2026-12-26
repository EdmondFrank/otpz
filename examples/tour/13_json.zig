//! Decode an external JSON document and pass the typed value through EDF.
const std = @import("std");
const otp = @import("otpz");

const Update = struct { pid: otp.Pid, label: []const u8, count: u64 };

pub fn main(init: std.process.Init) !void {
    const a = init.gpa;
    const input =
        \\{"pid":"<0.3.99>","label":"ready","count":"9007199254740993"}
    ;
    const parsed = try otp.json.decodeBorrowed(Update, a, input);
    defer parsed.deinit();
    const wire = try otp.edf.encode(a, parsed.value);
    defer a.free(wire);
    const update = try otp.edf.decode(Update, a, wire);
    defer otp.edf.deinit(Update, a, update);
    const output = try otp.json.encode(a, update);
    defer a.free(output);
    std.debug.print("{s}\n", .{output});
}
