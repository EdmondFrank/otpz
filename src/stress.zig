//! Long runs use the Zig test runner, including its allocator leak checks.
const scenario = @import("scenario");
const cases = @import("scenarios.zig");

test "seeded lifecycle soak" {
    if (scenario.rounds == 0 or scenario.rounds > 10000 or scenario.steps == 0 or scenario.steps > 1000000) return error.InvalidRunLength;
    for (0..scenario.rounds) |round| try cases.lifecycle(scenario.seed +% @as(u64, @intCast(round)), scenario.steps);
}

test "generated EDF round trips" {
    if (scenario.cases == 0 or scenario.cases > 1000000) return error.InvalidRunLength;
    try cases.codec(scenario.seed, scenario.cases);
}
