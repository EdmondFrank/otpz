# Cross-runtime benchmark: otpz vs Go Ergo vs Elixir/OTP 28

## v0.6.0 crash diagnostics (otpz only)

`zig build bench -- --dumps`, Zig 0.17.0 ReleaseFast, macOS arm64, three-run
medians. Copying a full 64-record history took **1.99 µs**; snapshot plus
JSON encoding took **16.68 µs**, excluding disk and HTTP. With history off,
local ping medians were 39.59M → 40.05M/s (first post-change run 12.01M/s)
and four-handler dispatch was 3.773 → 3.794 µs. These are smoke checks only.

## v0.6.0 tracing (otpz only)

`zig build bench -- --trace`, Zig 0.17.0 ReleaseFast, macOS arm64. Three-run
medians: synchronous call **3.673 µs** disabled, **3.657 µs** filtered out,
**3.697 µs** recorded. Copying 64 metadata entries took **1.939 µs** including
scheduler handoff and allocation, excluding HTTP. Four-handler dispatch was
3.783 → 3.799 µs. Short local ping fell from 41.95M to 38.44M/s; five alternating
one-million-message runs comparing `8a9a448` to this change gave 38.49M →
37.36M/s (about 3% lower). These smoke measurements do not establish causality.

## v0.6.0 runtime metrics (otpz only)

`zig build bench -- --metrics`, ReleaseFast, Zig 0.17.0, macOS arm64. Three-run
medians: **1.6 ns** per uncontended fixed-value histogram observation (no clock
read), **4.50 µs** to snapshot and format an empty node without HTTP. Four-handler
synchronous dispatch was 3.77 → 3.79 µs. Short local ping runs fell from 41.38M
to 35.42M/s; five extra runs gave 36.59M/s. Alternating five one-million-message
runs of baseline `931b9bd` and this revision gave 38.06M vs 38.71M/s. The short-run
slowdown did not reproduce in the paired comparison.

## v0.6.0 logging (otpz only)

`zig build bench -- --logging`, Zig 0.17.0 ReleaseFast, macOS arm64, three-run
medians. Filtered debug calls took **1.2 ns**. Formatting an info message with
one field as JSON and retaining it in a 64-entry ring took **190.1 ns**.
These timings exclude disk I/O and contention. Local ping medians were
41.53M → 40.85M/s (first post-change run: 10.87M/s); four-handler synchronous
dispatch was 3.745 → 3.783 µs. Treat these as smoke checks.

## v0.5.0 bounded worker pool (otpz only)

`zig build bench -- --pool`, ReleaseFast, Zig 0.17.0, macOS arm64. Three-run
medians: **2.04 µs** to submit and collect a trivial job on one worker;
**2.9 ns** to reject a submission while the worker is gated and 256 untimed
jobs fill the queue. The latter measures the uncontended rejection path,
not concurrent producer throughput. Four-handler dispatch remained at 3.79 µs.
Local ping medians were 41.78M → 39.01M/s, with a noisy 11.13M/s first run.

## v0.5.0 stateful event handlers (otpz only)

`zig build bench -- --events`, Zig 0.17.0 ReleaseFast, macOS arm64, median of
three runs. Synchronous dispatch took **3.90 µs** with one handler and **3.92
µs** with four. Four handlers processed **304K events/s** using 127 casts
followed by one synchronous notification per batch. These include external
caller and mailbox costs, not just callbacks. Short 100K local ping medians
were 38.36M → 38.62M/s; 3,000-subscriber pub/sub medians were 8.64M → 9.84M/s.

## v0.5.0 local registry (otpz only)

`zig build bench -- --tables`, Zig 0.17.0 ReleaseFast, macOS arm64. Three-run
medians for an external lookup with six metadata bytes, including allocation
and free: **1.84 µs** with one reader, **458K lookups/s aggregate** with four
readers (1,000 calls each, including thread creation and join). Scheduler
serialization limits throughput under contention. A separate test races four
readers against 200 owner replacements. Short 100,000-message ping medians
before → after: 40.84M → 38.94M local and 362K → 427K network ops/s. Local
runs varied from 10.9M to 39.4M after the change; these are smoke checks.

## v0.5.0 persistent terms (otpz only)

`zig build bench -- --tables`, Zig 0.17.0 ReleaseFast, macOS arm64, three-run
medians. One uncontended hot key: **5.6 ns** for get, length check and release,
**5.8 ns** for an unchanged put and **74.6 ns** per pair of replacements
(`on` → `off` → `on`). These do not measure contended or large-value latency.
ETS get/add medians before → after were 6.3/9.7 → 6.0/8.0 ns. Short local
and network ping medians were 36.1M/331K → 40.6M/405K ops/s. Local throughput
varied from 11.3M to 40.9M after the change; these are regression smoke tests.

## v0.5.0 typed sets (otpz only)

`zig build bench -- --tables`, ReleaseFast, Zig 0.17.0, macOS arm64. Three-run
medians on a 1,024-entry public `u64` set: **6.1 ns/get**, **7.9 ns/add**.
These are repeated hot-key, uncontended operations, not multi-writer throughput.
The test suite separately verifies 8,000 increments from four writers and
four readers racing owner exit. Short 100,000-message ping medians before →
after: local 40.43M → 39.06M/s, network 380K → 413K/s. Local results varied
from 11.26M to 40.96M/s after the change; these are smoke checks only.

## v0.4.0 distributed applications (otpz only)

`zig build bench -- --cluster`, Zig 0.17.0 ReleaseFast, macOS arm64.
`application.takeover.roundtrip` moves an empty supervised application from
local to remote and back over authenticated loopback TCP without TLS. Median
**78.42 µs per pair** (12,752 pairs/s, three runs); five follow-up runs gave
76.86 µs. This excludes workload drain time and external fencing.

Three-run medians: name lookup 38.90 µs, discovery 47.6 ns, local 1:1 ping
38.8M/s, network 1:1 378K/s and 3,000-subscriber delivery 9.41M/s. Network
ping and group snapshot initially regressed from 420K/s and 1.95 µs to
378K/s and 2.42 µs. Five additional runs gave 420K/s and 1.97 µs; the
initial difference did not persist.

## v0.4.0 process groups (otpz only)

`zig build bench -- --cluster`, Zig 0.17.0 ReleaseFast, macOS arm64, median of
three runs. `pg.members.remote` took **2.10 µs/op** (476,359 snapshots/s) for
one remote member. This measures an external caller querying the scheduler's
local view, including allocation and free, not replication or reconnect latency.
Two-node name resolution took 38.72 µs versus 38.89 µs before this phase.
Short 100,000-message ping medians were 39.8M local and 429K network ops/s
(before: 40.9M and 439K). The first local run was noisy at 11.3M ops/s.
The 3,000-subscriber smoke test delivered 8.85M ops/s (median).

## v0.4.0 discovery and names (otpz only)

`zig build bench -- --cluster`, ReleaseFast, Zig 0.17.0, macOS arm64.
Medians of three runs: one already-connected seed refresh **48.2 ns/op**
(no provider or dial), two-node name resolution **38.83 µs/op** (one local
and one authenticated loopback TCP query, no TLS). These are not connection
setup or partition latency measurements. Same short smoke workloads as below:

| Stage | Local 1:1 ops/s | Network 1:1 ops/s | Pub/sub (3,000) ops/s |
|---|---:|---:|---:|
| Before discovery | 41,495,205 | 399,645 | 7,463,448 |
| Discovery | 23,369,717 | 389,683 | 9,696,970 |
| Distributed names | 39,689,092 | 429,577 | 9,756,098 |

Local ping varied substantially. Five extra local-only runs after discovery
had a median of 37,944,055 ops/s; no stable speedup is implied.

## v0.3.0 distribution phase checks (otpz only)

Zig 0.17.0, macOS arm64, ReleaseFast benchmarks over authenticated loopback
TCP without TLS. These are short regression checks, not cross-runtime or TLS
throughput claims. Counts are tests passed with TLS enabled in Debug and
ReleaseSafe. Throughputs are ops/s. Baseline: one sample; phases: median of
three runs, except the additional phase 3 pub/sub check below.

| Revision | Tests | Local 1:1 | Network 1:1 | Pub/sub (3,000) |
|---|---:|---:|---:|---:|
| Before phase 1 | — | 11,148,169 | 224,693 | 8,102,633 |
| Wire and security | 87 | 31,031,008 | 227,576 | 8,695,652 |
| Peer lifecycle | 90 | 39,097,505 | 406,918 | 9,387,233 |
| Remote processes | 92 | 37,081,672 | 386,472 | 3,401,523 |
| RPC and integration | 94 | 22,686,458 | 400,336 | 9,602,550 |

Phase 3's low pub/sub result did not repeat: seven more runs of the built
binary had a median of 9,742,885 ops/s. Local 1:1 was also noisy (11.1–39.0M
ops/s in phase 4); do not infer a stable speedup. Phase 4 delivered all 100,000
messages in the four-sender network check (420,172 ops/s) and reached 10,809,837
deliveries/s in the 100,000-subscriber smoke test. The ping and pub/sub checks
measure existing message paths, not RPC latency or connection setup.

```sh
zig build bench-ping -- --local11 --network11 --messages 100000
zig build bench-ping -- --networkNN --senders 4 --messages 25000
zig build bench-pubsub -- --nodes 3 --per-node 1000
zig build bench-pubsub -- --quick
```

## v0.2.0 cross-runtime comparison

Measured on **Apple M4** (Darwin arm64, macOS 26.5.2), 3 runs per stack,
median reported. Each micro-benchmark case has a 25 ms warmup and a ~200 ms
measurement window. Ping cases are one-shot (elapsed to deliver all messages).
Last refreshed 2026-12-22 for v0.2.0 (gen_statem, dynamic supervision,
application lifecycle, sys; refreshed cross-runtime tables and memory runs).

| Runtime | Version |
|---|---|
| otpz | Zig 0.17.0, ReleaseFast (including the `otpz` library module) |
| Ergo | Go 1.25.4, `ergo.services/ergo` @ `364c7ef` |
| Elixir | Elixir 1.19.5 / Erlang/OTP 28 (erts-16.3.1, JIT), asdf install |

Reproduce:

```sh
zig build bench            # otpz-only micro-benchmarks (incl. serial shapes)
zig build bench-ping       # upstream ping scenarios (local + network)
zig build bench-memusage   # memory usage per process
RUNS=3 bench/compare/run.sh   # cross-runtime compare + tables
```

`bench/compare/run.sh` defaults `ERGO_DIR` to `~/code/ergo` and the Erlang /
Elixir directories to asdf installs; override `ERGO_DIR`, `ERL_BIN` and
`ELIXIR_BIN` when they live elsewhere. The compare harness runs
`zig-out/bin/otpz-bench`, `zig-out/bin/otpz-bench-ping --quick --local11 --localNN --network11 --networkNN`
and `zig-out/bin/otpz-bench-memusage --procs 10000 --stack-bytes 4096` for
otpz, the matching Go Ergo harness (`bench/compare/go/main.go`) and Elixir
harness (`bench/compare/elixir/bench.exs`).

## Results

`codec.*` = EDF encode/decode for otpz and Ergo; Elixir uses native
`:erlang.term_to_binary/1` and `:erlang.binary_to_term/1` (ETF). Lower is
better. otpz `codec.encode.*` uses `edf.Buffer` (reusable growable buffer,
matching Go Ergo's pooled `lib.TakeBuffer()`); `edf.encode` / `edf.encodeInto`
remain the one-shot and preallocated APIs. Without buffer reuse, large-payload
encoding is dominated by fresh 32 KiB allocation/page faults (~2.4 µs vs
~0.46 µs into retained capacity).

| Case | otpz (Zig) | Ergo (Go) | Elixir (OTP 28) | Fastest |
|---|---:|---:|---:|---|
| codec.encode.string | 4.9 ns | 31.1 ns | 23.1 ns | otpz (Zig) |
| codec.decode.string | 16.1 ns | 76.8 ns | 25.2 ns | otpz (Zig) |
| codec.encode.string_16 | 5.3 ns | 30.8 ns | 22.1 ns | otpz (Zig) |
| codec.decode.string_16 | 15.5 ns | 77.3 ns | 24.9 ns | otpz (Zig) |
| codec.encode.string_64 | 3.8 ns | 31.0 ns | 71.1 ns | otpz (Zig) |
| codec.decode.string_64 | 15.7 ns | 83.4 ns | 25.8 ns | otpz (Zig) |
| codec.encode.string_1k | 11.2 ns | 39.9 ns | 88.4 ns | otpz (Zig) |
| codec.decode.string_1k | 28.5 ns | 224.8 ns | 82.2 ns | otpz (Zig) |
| codec.encode.string_32k | 803.3 ns | 492.5 ns | 403.1 ns | Elixir (OTP 28) |
| codec.decode.string_32k | 684.4 ns | 4.28 µs | 460.0 ns | Elixir (OTP 28) |
| codec.encode.int | 0.7 ns | 28.0 ns | 21.6 ns | otpz (Zig) |
| codec.decode.int | 0.6 ns | 59.2 ns | 22.3 ns | otpz (Zig) |
| codec.encode.pid | 0.8 ns | 31.8 ns | 25.7 ns | otpz (Zig) |
| codec.decode.pid | 0.3 ns | 109.0 ns | 43.1 ns | otpz (Zig) |
| codec.encode.slice | 3.0 ns | 118.1 ns | 51.9 ns | otpz (Zig) |
| codec.decode.slice | 18.2 ns | 232.2 ns | 35.9 ns | otpz (Zig) |
| codec.encode.struct | 31.4 ns | 118.4 ns | 165.0 ns | otpz (Zig) |
| codec.decode.struct | 53.0 ns | 286.6 ns | 170.9 ns | otpz (Zig) |
| codec.roundtrip.struct | 83.4 ns | 463.9 ns | 354.6 ns | otpz (Zig) |
| codec.encode.slice_struct | 250.3 ns | 535.9 ns | 1.02 µs | otpz (Zig) |
| codec.decode.slice_struct | 444.0 ns | 1.86 µs | 1.31 µs | otpz (Zig) |
| codec.encode.process_id | 6.5 ns | 104.4 ns | 62.2 ns | otpz (Zig) |
| codec.decode.process_id | 43.3 ns | 188.9 ns | 71.4 ns | otpz (Zig) |
| codec.encode.complex_struct | 67.3 ns | 221.2 ns | 379.1 ns | otpz (Zig) |
| codec.decode.complex_struct | 257.7 ns | 742.7 ns | 384.4 ns | otpz (Zig) |
| codec.encode.nested_struct | 223.6 ns | 541.1 ns | 1.18 µs | otpz (Zig) |
| codec.decode.nested_struct | 839.9 ns | 2.46 µs | 1.40 µs | otpz (Zig) |
| codec.encode.map | 14.8 ns | 260.1 ns | 283.7 ns | otpz (Zig) |
| codec.decode.map | 113.9 ns | 696.3 ns | 237.7 ns | otpz (Zig) |
| runtime.cast | 31.3 ns | 199.4 ns | 74.6 ns | otpz (Zig) |
| runtime.call | 346.4 ns | 1.03 µs | 651.7 ns | otpz (Zig) |
| runtime.call_named | 346.0 ns | 1.02 µs | 673.7 ns | otpz (Zig) |
| runtime.spawn+stop | 855.9 ns | 4.37 µs | 1.88 µs | otpz (Zig) |
| ping.local11 | 28.3 ns | 201.3 ns | 65.6 ns | otpz (Zig) |
| ping.localNN | 29.2 ns | 89.6 ns | 18.5 ns | Elixir (OTP 28) |
| ping.network11 | 4.21 µs | 275.0 ns | 1.55 µs | Ergo (Go) |
| ping.networkNN | 4.16 µs | 241.2 ns | 1.48 µs | Ergo (Go) |

| Memory case | otpz (Zig) | Ergo (Go) | Elixir (OTP 28) | Lowest |
|---|---:|---:|---:|---|
| memusage.per_proc (bytes/process) | 5.01 KiB | 3.47 KiB | 2.68 KiB | Elixir (OTP 28) |

### v0.1.0 increment 1 (kill, timers, `handle_continue`)

otpz-only cases added to `bench/main.zig`; the compare table above only lists
cases shared by all three harnesses.

| Case | ns/op | ops/s | What it measures |
|---|---:|---:|---|
| runtime.send_after+cancel | 69.3 ns | 14.43 M | one `sendAfter(60 s)` + `cancelTimer` per iteration |
| runtime.send_timer.fire | 1.55 µs | 0.65 M | 64 zero-delay timers fired + FIFO call barrier (per message) |
| gen_server.continue | 31.6 ns | 31.60 M | cast → `continue_` → `handle_continue` (128-cast batch + call barrier, per cast) |
| runtime.kill+wait | 845.2 ns | 1.18 M | spawn `gen_server`, brutal `kill`, wait for death |

The queue-skip kill path and the `handle_continue` action cost about the same
as normal cast delivery (30.6 ns) and spawn+stop (820.5 ns) respectively: the
new actions add no measurable overhead to the existing messaging paths.

### Extended serial shapes

Mirrors `ergo-services/benchmarks/serial`: `complex_struct`, `nested_struct`,
`map`, `process_id`. Because Zig EDF has no `std.HashMap` encoder, all three
harnesses represent map-like fields (`metadata`, `complex_map`, `nested_map`,
`map`) as lists of `{key, value}` entries. Encode/decode still walks the same
dynamic key/value shape; results are not a test of native map iteration.

### Ping (local + network, `ergo-services/benchmarks/ping`)

`ping.local11` / `ping.network11` = 1 sender -> 1 receiver (200,000 messages);
`ping.localNN` / `ping.networkNN` = `NCPU` sender/receiver pairs, 50,000
messages each (10 x 50,000 = 500,000 on this machine). otpz uses
`zig build bench-ping -- --quick`; Go Ergo starts a second node in-process and
sends by registered `gen.ProcessID` over TCP; Elixir starts distribution
(`otpz_bench_ping@127.0.0.1`) and a peer BEAM
(`bench/compare/elixir/pong_peer.exs`, `otpz_bench_pong@127.0.0.1`) and sends
to a registered remote `:pong` process.

Adaptation notes: otpz schedules on one cooperative thread, so local senders
yield every 64 messages (the scheduler quantum) and network senders follow
each 2048-message batch with a `count` call as a FIFO barrier (`pong_0..` are
pre-registered; otpz has no remote spawn).

### Events / pub/sub (`ergo-services/benchmarks/distributed-pub-sub-1M`)

`otp.events` provides `registerEvent` / `unregisterEvent` / `sendEvent`
(owner token) and `monitorEvent` / `demonitorEvent`; `gen_server` subscribers
declare `EventMsg` and `handle_event`. Local fan-out shares one ref-counted
payload (`runtime.SharedPayload`); distributed delivery uses subscription
sharing — one `event_sub` frame per (event, consumer node), an
`event_sub_ack`, and one `event_send` frame per subscribed consumer node.

`zig build bench-pubsub -- [--nodes N] [--per-node N] [--stack-bytes N] [--quick]`
spawns a producer node and N consumer nodes over real TCP (default 10 x
100,000 = 1,000,000 consumers, 4 KiB fiber stacks) and publishes one event:

| Mode | Subscribers | Time to publish | Time to deliver all | Delivery rate | Network messages | Resident after subscribers | Resident after delivery |
|---|---:|---:|---:|---:|---:|---:|---:|
| `--quick` | 100,000 (10 x 10,000) | 71.13 µs | 11.23 ms | 8.90 M msg/sec | 10 | +496.59 MiB (501.81 MiB) | 511.23 MiB |
| full | 1,000,000 (10 x 100,000) | 87.92 µs | 843.08 ms | 1.19 M msg/sec | 10 | +1106.6 MiB (1124.9 MiB) | 3521.3 MiB |

Canonical line: `pubsub.deliver 1000000 ops 843.1 ns/op 1186130.3 ops/s`.
Resident memory is the OS RSS of the benchmark process before spawning
subscribers, after all subscribers are registered, and after every subscriber
has handled the event; the jump after delivery is fiber stacks being touched
while running `handle_event` (4 KiB stacks x 1M consumers). Virtual memory
after subscribers is ~430 GiB mostly from reserved stack address space.

### Memory usage (`ergo-services/benchmarks/memusage`)

`zig build bench-memusage -- --procs 10000 --stack-bytes 4096` spawns 10,000
idle `gen_server` processes: 50.92 MiB total resident, +48.98 MiB over baseline
(5,136 B/process, ~5.02 KiB/proc); spawning/initializing all 10,000 takes
35.67 ms. Static sizes: `sizeof(Proc)` = 832 B, `sizeof(IdleSrv)` = 40 B.

The cross-runtime `memusage.per_proc` case spawns 10,000 idle actors per
runtime and reports the OS resident-set delta per process:

- **otpz**: `gen_server` processes on 4 KiB fiber stacks; `mach_task_basic_info`
  resident delta on macOS (`/proc/self/statm` on Linux).
- **Ergo (Go)**: `act.Actor` processes on a node; `ps -o rss=` delta.
- **Elixir**: `GenServer` processes; `ps -o rss=` delta.

otpz uses lazy slab-pooled 4 KiB fiber stacks (touched when each process runs)
and a chunked `Proc` allocator, while Go goroutines and BEAM processes have
growable or shared small heaps; the remaining per-process difference is mostly
the saved fiber stack plus `Proc` bookkeeping. The upstream 1M-process run is
impractical for this comparison configuration (1M x 4 KiB = 4 GiB of stacks
plus per-process structs), so the cross-runtime run scales to 10,000 processes
and the local 100,000-process run is reported below.

## Caveats

- Ergo's synchronous call path has a race (`p.response` unbuffered channel with
  non-blocking reply send); the Go harness runs call cases with `GOMAXPROCS(1)`
  and `runtime.Gosched()` in the callee so replies are not dropped. The yield
  costs roughly 200 ns, so Ergo call numbers are conservative. Ergo cast uses a
  FIFO sentinel + channel drain for the same reason.
- `spawn+stop` semantics differ: Ergo/Elixir starts wait for the init handshake
  and Elixir stop is synchronous; otpz spawn returns after creating the fiber
  and the harness waits for process death.
- Elixir large binaries are reference-counted/shared, so codec numbers measure
  serializer overhead only, not message-copying cost.
- Memory numbers are OS-specific resident-set deltas and depend on allocator
  and runtime heap retention; treat them as relative footprint indicators, not
  exact per-process heap sizes.

### v0.1.0 increment 2 (preemption, priorities, selective receive, lazy stacks)

- Lazy slab stack pool + chunked Proc allocator; `bench-memusage --procs 100000 --stack-bytes 4096`:
  `memusage.per_proc 100000 ops 5098.0 B/op 488.20 MiB`; node init virtual +3.08 MiB;
  spawn/init 100000 processes in 337.75 ms; resident +486.27 MiB (4.98 KiB/proc).
- Local benchmark suite holds after reduction-budget accounting (`zig build bench`):
  `runtime.cast` 30.6 ns/op, `runtime.call` 335.3 ns/op, `runtime.spawn+stop` 820.5 ns/op,
  `runtime.send_after+cancel` 69.3 ns/op, `runtime.send_timer.fire` 1.55 us/op,
  `gen_server.continue` 31.6 ns/op, `runtime.kill+wait` 845.2 ns/op.

### v0.2.0 increment (gen_statem, dynamic supervision, application lifecycle, sys)

otpz-only cases added to `bench/main.zig`; the cross-runtime table above lists
cases shared by all three harnesses. Measured on the same machine/run.

| Case | ns/op | ops/s | What it measures |
|---|---:|---:|---|
| gen_statem.cast | 28.7 ns | 34.88 M | cast → state flip + callback (128-cast batch + call barrier, per cast) |
| supervisor.dynamic | 2.17 µs | 0.46 M | `startDynamicChild` → `terminateChildById` → `deleteChild` per cycle on an empty `one_for_one` supervisor |
| application.start+stop | 1.13 µs | 0.89 M | start + stop of a minimal app (one top supervisor) per cycle |
| sys.get_status | 695.6 ns | 1.44 M | `sys.getStatus` round-trip + EDF `Status` decode |
| sys.get_state | 419.0 ns | 2.39 M | `sys.getState` on a `gen_server` + EDF state decode |
| sys.suspend+resume | 767.9 ns | 1.30 M | `sys.suspend` + `sys.resume` control round-trips per cycle |
| sys.trace+log | 2.04 µs | 0.49 M | trace on + one traced cast/call + `getLog` decode + trace off per cycle |

`gen_statem.cast` (28.7 ns) is in line with `runtime.cast` (30.6 ns), so the
state-machine dispatch and transition hook add no measurable overhead over
plain `gen_server` casts. `sys.get_state`/`sys.get_status` each cost a
synchronous `.system` round-trip plus EDF encode/decode; `sys.trace+log`
includes lazily allocating and freeing the 256-entry trace ring per iteration.

## v0.7.0 Phase 1 — typed migration

macOS arm64, Zig 0.17.0. Three calibrated `--upgrade` runs after warmup;
medians include scheduler handoff and staging for small scalar states.

| Operation | ns/op |
| --- | ---: |
| Server 1 → 2 → 1 | 3,814.2 |
| State machine 1 → 2 → 1 | 3,869.0 |
| Mixed pair 1 → 2 → 1 | 4,062.7 |
| One failed batch, second target refuses | 1,998.3 |

Hooks check incoming values; the harness checks the refusal and final state.
These are idle actors, not native loading or production-sized state copies.
Four-handler synchronous dispatch measured 3,745.4 ns/op (three-run median;
previous 3,804.4). Short 100k local ping runs varied sharply, including
12.70M/s against a prior 40.10M/s. Five alternating million-message runs
against a fresh build of `87ef753` gave medians of 36.79M/s baseline and
37.00M/s current. No repeatable slowdown in this comparison.

## v0.7.0 Phase 2 — EDF registry lifecycle

macOS arm64, Zig 0.17.0, ReleaseFast. Three calibrated `--modules` runs
following warmup, medians on a small registry with scalar EDF state:

| Operation | ns/op |
| --- | ---: |
| Load next version and retire idle old version | 9.9 |
| Refuse soft purge while old actor is pinned | 5.5 |
| Load, migrate one actor, confirm and retire | 3,044.0 |

The first two cases reuse registry capacity. The third includes scheduler
handoff and deadline checks; a missed first completion poll can add a 1 ms
sleep. These are throughput averages, not latency bounds.

After noisy initial results, five alternating `--upgrade` runs against a
fresh build of `9addfb1` showed mixed typed round trips at 4,186.0 → 4,213.9
ns/op (+0.7%) and rollback at 1,996.6 → 1,997.0 ns/op (effectively flat).

## v0.7.0 Phase 3 — local release plans

macOS arm64, Zig 0.17.0, ReleaseFast. Five calibrated `--release` runs after
warmup, medians for two applications declared in reverse dependency order.
One server (1 ↔ 3) and one state machine (1 ↔ 7) check source state on each
migration. Execution includes replanning, scheduler dispatch and cleanup.

| Operation | ns/op |
| --- | ---: |
| Validate graph and return ordered indices | 202.8 |
| Apply upgrade then downgrade | 6,454.5 |
| Reject second step and discard first candidate | 3,028.0 |

Five alternating `--upgrade` comparisons with a fresh `9b47a9a` build:
mixed typed round trip 4,162.6 → 4,245.2 ns (+2.0%); rollback 2,033.6 →
2,062.4 ns (+1.4%). Both ranges overlapped; these small differences are
reported rather than treated as a demonstrated regression. Measurements
exclude peer communication, application restarts and native code loading.

## v0.7.0 Phase 4 — host loader leases and rolling service upgrades

macOS arm64, Zig 0.17.0, ReleaseFast. Five alternating `--modules` runs
against a fresh `1df40ad` build, medians in ns/op:

| Operation | Baseline | Phase 4 |
| --- | ---: | ---: |
| Bare load and idle purge | 12.6 | 11.5 |
| Reject pinned purge | 8.3 | 5.3 |
| Load, migrate one actor and retire | 3,169.3 | 3,040.6 |
| Host acquire, install and retire | — | 17.7 |

The adapter returns a compiled-in vtable and checks outstanding lease counts.
No filesystem access, signature verification or dynamic linker cost is included.
Short timings vary; no repeatable slowdown appeared on the existing workloads.
The three-node rolling RPC test checks correctness, not network throughput.

## v0.8.0 Phase 1 — loopback cluster fixtures

macOS arm64, Zig 0.17.0, ReleaseFast. Five alternating `--cluster` runs
against a fresh `a0aca53` build, with `--harness` after each pair. Medians:

| Operation | Baseline | Phase 1 |
| --- | ---: | ---: |
| Remote group snapshot | 1,996.0 ns | 1,916.4 ns |
| Connected discovery refresh | 48.4 ns | 49.3 ns |
| Two-node name resolution | 38.79 µs | 38.75 µs |
| Application takeover round trip | 76.97 µs | 77.17 µs |
| Start, connect and destroy two nodes | — | 391.00 µs |
| Check both ends of an established link | — | 25.3 ns |

The cluster benchmark now uses isolated names and ephemeral ports. Connected
refresh increased 0.9 ns with longer names; no production runtime path changed.
Pair lifecycle includes authentication, scheduler threads and cleanup. Run
averages ranged from 310 to 491 µs; these are not tail latency measurements.

## v0.8.0 Phase 2 — manual scheduler clock

macOS arm64, Zig 0.17.0, ReleaseFast. Five calibrated `--clock` runs,
medians including external scheduler handoff:

| Operation | ns/op |
| --- | ---: |
| Advance one millisecond, empty heap | 1,896.7 |
| Read mailbox and timer snapshot | 1,845.9 |
| Arm and cancel one send | 3,825.6 |
| Arm and expire one send | 3,940.2 |

The expiry case verifies the final actor count against elapsed manual ticks,
including warmup, and checks for drops. It does not wait for a reply per tick.
Five alternating default-clock comparisons with a fresh `240613f` build gave
36.43M → 36.47M messages/s for million-message local ping and 3,595.6 →
3,586.4 ns/op for tracing-disabled calls. Both first ping runs were near
19M/s; no sustained slowdown appeared. These are not large-heap measurements.

## v0.8.0 Phase 3 — scoped fault injection

macOS arm64, Zig 0.17.0, ReleaseFast. Seven calibrated `--faults` runs,
medians including external scheduler handoff:

| Operation | Median |
| --- | ---: |
| Accept and drop one cast | 1,921.5 ns |
| Delay one cast and advance manual time | 4,051.5 ns |
| Partition and heal one loopback pair | 122.57 µs |

The cast cases check rule consumption, drop counts and final deliveries.
The link case includes authenticated reconnection, not application recovery.
Initial million-message comparisons showed a roughly 4% ping slowdown. Moving
interception off the ordinary enqueue path and checking a per-process marker
alongside liveness removed that observed gap. Seven final alternating runs
against a fresh `b7693f4` build gave 36.13M → 36.47M messages/s for 3M-message
local ping and 4,015.2 → 4,037.7 ns for clock arm/expire (+0.6%). These small
differences are within the observed run-to-run variation.

## v0.8.0 Phase 4 — seeded checks and listener teardown

macOS arm64, Zig 0.17.0. Debug test allocator, seed 700: 20 × 512 lifecycle
actions (8 s) and 16,384 generated EDF cases (8 s), no reported allocator
leaks. Replay check in a disposable copy: an intentional failure at step 39
with seed 704 produced identical replay commands and 32-action histories twice.
Generated cases exercise valid inputs, not arbitrary-byte fuzzing.

An initial uncapped comparison stalled in baseline listener teardown. A
process sample showed `Manager.deinit` joining a blocked `accept`; repeated
runs also produced `AddressUnavailable`. Cancellation now replaces the
throwaway wake connection. TCP churn benchmarks cap warmup and measurement
at 256 iterations each. Five alternating ReleaseFast runs against `6de29bf`
using the same capped benchmark source on both sides, medians:

| Operation | Baseline | Phase 4 |
| --- | ---: | ---: |
| Pair lifecycle | 348.02 µs | 239.50 µs |
| Link probe | 25.5 ns | 25.8 ns |
| Drop cast | 1,876.2 ns | 1,918.5 ns |
| Delay cast and tick | 3,969.4 ns | 4,006.1 ns |
| Partition and heal | 138.55 µs | 131.70 µs |

All capped comparisons completed. These short loopback samples do not
establish tail latency or guarantee port availability under sustained churn.

## v0.9.0 Phase 1 — bounded typed pipelines

macOS arm64, Zig 0.17.0, ReleaseFast. Five alternating runs against a fresh
`3ad62c6` build. `--pool` medians: worker round trip 1,997.0 → 1,978.3 ns;
full-queue rejection 3.0 → 3.0 ns. No material regression observed.

`zig build bench -- --pipeline`, one worker, queue capacity 63, no deadline:

| Operation | Median run average |
| --- | ---: |
| Four scalar transformations and collection | 1,967.1 ns |
| Filter at first stage and collect | 1,965.8 ns |
| 64 tickets, four stages, per item | 81.5 ns |

Median of five per-run latency percentiles (4,096 individual four-stage
round trips per run): p50 1,708 ns, p95 4,041 ns, p99 4,542 ns. Results are
checked. These trivial stages may be inlined or folded; this measures queue
and ticket overhead, not application work or sustained multi-worker capacity.

## v0.9.0 Phase 2 — local sagas

macOS arm64, Zig 0.17.0, ReleaseFast. Five calibrated `--saga` runs, median
run averages. Three named steps use scalar callbacks, including validation
and report construction. The failure cases reject the last step.

| Operation | ns/op |
| --- | ---: |
| Commit all three steps | 15.7 |
| Compensate two successful steps | 17.6 |
| Record two failed compensations | 17.7 |

The benchmark checks the final balance and report and keeps the report
observable to the optimizer. No actor dispatch, network I/O or storage is
included. An initial five-run comparison showed a 4.2% increase for filtered
pipeline items. Nine further paired runs alternating execution order against
`525c1de` gave 1,956.5 → 1,967.0 ns filtered, 2,010.4 → 2,019.0 ns for four
stages and 81.7 → 81.7 ns per batched item. The larger difference did not persist.

## v0.9.0 Phase 3 — typed JSON documents

macOS arm64, Zig 0.17.0, ReleaseFast. Medians of three calibrated runs of
`zig build bench -- --json` on a small worker record with text, PID, count,
boolean and float. Includes cleanup and result checks.

| Operation | ns/op |
| --- | ---: |
| Allocate, encode and validate | 240.9 |
| Decode owned | 237.7 |
| Decode borrowed | 201.3 |
| Encode and decode owned | 480.1 |

Three alternating default-suite comparisons against `b5fb4de` gave EDF struct
encode 31.6 → 32.7 ns, decode 51.8 → 49.5 ns and round trip 84.9 → 84.4 ns.
EDF encoding uses a reusable buffer, unlike the allocating JSON case. The
wire codec was unchanged. Python's JSON parser independently verified Tour 13's
PID and exact wide integer string after a JSON → EDF → JSON conversion.

## v0.9.0 Phase 4 — offline starter generation

macOS arm64, Zig 0.17.0. The ReleaseFast `src/new.zig` executable generated
30 distinct starter directories after one warmup, median 2.46 ms including
process startup and file publication, excluding compilation and build runner
startup. Both generated tests passed in Debug and ReleaseSafe. Running the
examples produced `counter: 5` and `positive total: 8`.

Three alternating JSON benchmark runs against `eb09c85` measured 488.2 →
479.1 ns per owned round trip. No runtime code changed; this comparison is a
smoke check, not evidence of a codec speedup.

## v0.9.0 Phase 5 — scheduler and allocation profile

macOS arm64, Zig 0.17.0, ReleaseFast. Seven alternating pairs against
`c46e16f`, with the same `bench/main.zig` and `bench/profile.zig` on both
builds. `zig build bench -- --profile` warms up 512 calls and checks 8,192
serial u32 echoes per path. Median throughput and median of per-run nearest-rank
percentiles, including external scheduler handoff and EDF encode/decode:

| Path | Calls/s | p50 (µs) | p95 (µs) | p99 (µs) |
| --- | ---: | ---: | ---: | ---: |
| Local PID, baseline | 289,608 | 3.042 | 4.959 | 6.417 |
| Local PID, current | 292,926 | 3.000 | 4.958 | 6.167 |
| TCP by name, baseline | 39,161 | 25.333 | 29.792 | 32.667 |
| TCP by name, current | 39,693 | 25.000 | 29.209 | 32.334 |

Separate instrumented pass: 1,024 local calls went from 2,048 allocations
(20,480 requested bytes) to 1,024 (10,240). Loopback stayed at 8,192
(405,504 bytes). Counts include both fixture nodes' successful raw allocator
requests, not resize/remap, retained memory or OS allocations. Host payload
pool fallbacks were zero. Host scheduler idle fractions were approximately
77% → 79% local and 86% → 87% loopback; these are not CPU utilization.

`otpz-bench-ping --local11 --messages 3000000` measured 36.32M → 36.63M
messages/s. The allocation reduction is the clearest change. Small timing
shifts are not evidence of a general speedup. Loopback uses authenticated
TCP, not TLS or a physical network; one outstanding request does not model
queueing under load.
