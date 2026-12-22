# Cross-runtime benchmark: otpz vs Go Ergo vs Elixir/OTP 28

Measured on **Apple M4** (Darwin arm64, macOS 26.5.2), 3 runs per stack,
median reported. Each micro-benchmark case has a 25 ms warmup and a ~200 ms
measurement window. Ping cases are one-shot (elapsed to deliver all messages).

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
| codec.encode.string | 4.8 ns | 29.9 ns | 22.9 ns | otpz (Zig) |
| codec.decode.string | 16.1 ns | 79.4 ns | 25.8 ns | otpz (Zig) |
| codec.encode.string_16 | 5.6 ns | 29.9 ns | 22.2 ns | otpz (Zig) |
| codec.decode.string_16 | 15.4 ns | 79.7 ns | 24.8 ns | otpz (Zig) |
| codec.encode.string_64 | 3.8 ns | 31.8 ns | 77.4 ns | otpz (Zig) |
| codec.decode.string_64 | 15.6 ns | 85.8 ns | 26.3 ns | otpz (Zig) |
| codec.encode.string_1k | 11.3 ns | 39.4 ns | 87.5 ns | otpz (Zig) |
| codec.decode.string_1k | 29.7 ns | 226.6 ns | 87.7 ns | otpz (Zig) |
| codec.encode.string_32k | 393.0 ns | 490.4 ns | 426.8 ns | otpz (Zig) |
| codec.decode.string_32k | 654.4 ns | 4.37 µs | 466.0 ns | Elixir (OTP 28) |
| codec.encode.int | 0.7 ns | 28.3 ns | 22.1 ns | otpz (Zig) |
| codec.decode.int | 0.5 ns | 61.5 ns | 22.8 ns | otpz (Zig) |
| codec.encode.pid | 0.8 ns | 31.5 ns | 26.1 ns | otpz (Zig) |
| codec.decode.pid | 0.3 ns | 110.8 ns | 43.7 ns | otpz (Zig) |
| codec.encode.slice | 3.1 ns | 120.4 ns | 53.1 ns | otpz (Zig) |
| codec.decode.slice | 18.3 ns | 243.2 ns | 37.1 ns | otpz (Zig) |
| codec.encode.struct | 32.7 ns | 121.6 ns | 174.9 ns | otpz (Zig) |
| codec.decode.struct | 56.5 ns | 292.8 ns | 174.2 ns | otpz (Zig) |
| codec.roundtrip.struct | 88.3 ns | 473.7 ns | 359.7 ns | otpz (Zig) |
| codec.encode.slice_struct | 257.3 ns | 553.3 ns | 1.05 µs | otpz (Zig) |
| codec.decode.slice_struct | 481.9 ns | 1.92 µs | 1.31 µs | otpz (Zig) |
| codec.encode.process_id | 6.6 ns | 107.0 ns | 61.1 ns | otpz (Zig) |
| codec.decode.process_id | 45.0 ns | 194.3 ns | 72.6 ns | otpz (Zig) |
| codec.encode.complex_struct | 70.0 ns | 230.8 ns | 394.4 ns | otpz (Zig) |
| codec.decode.complex_struct | 269.7 ns | 764.8 ns | 401.0 ns | otpz (Zig) |
| codec.encode.nested_struct | 229.4 ns | 557.5 ns | 1.22 µs | otpz (Zig) |
| codec.decode.nested_struct | 868.9 ns | 2.50 µs | 1.44 µs | otpz (Zig) |
| codec.encode.map | 15.1 ns | 267.8 ns | 289.0 ns | otpz (Zig) |
| codec.decode.map | 115.4 ns | 716.5 ns | 246.7 ns | otpz (Zig) |
| runtime.cast | 25.9 ns | 189.9 ns | 73.3 ns | otpz (Zig) |
| runtime.call | 350.3 ns | 1.07 µs | 677.4 ns | otpz (Zig) |
| runtime.call_named | 350.9 ns | 1.04 µs | 681.2 ns | otpz (Zig) |
| runtime.spawn+stop | 858.4 ns | 4.29 µs | 1.93 µs | otpz (Zig) |
| ping.local11 | 22.3 ns | 182.5 ns | 69.9 ns | otpz (Zig) |
| ping.localNN | 23.8 ns | 91.1 ns | 20.1 ns | Elixir (OTP 28) |
| ping.network11 | 4.19 µs | 292.1 ns | 1.55 µs | Ergo (Go) |
| ping.networkNN | 4.10 µs | 242.5 ns | 1.48 µs | Ergo (Go) |

| Memory case | otpz (Zig) | Ergo (Go) | Elixir (OTP 28) | Lowest |
|---|---:|---:|---:|---|
| memusage.per_proc (bytes/process) | 4.78 KiB | 3.47 KiB | 2.64 KiB | Elixir (OTP 28) |

### v0.1.0 increment 1 (kill, timers, `handle_continue`)

otpz-only cases added to `bench/main.zig`; the compare table above only lists
cases shared by all three harnesses.

| Case | ns/op | ops/s | What it measures |
|---|---:|---:|---|
| runtime.send_after+cancel | 70.9 ns | 14.10 M | one `sendAfter(60 s)` + `cancelTimer` per iteration |
| runtime.send_timer.fire | 1.75 µs | 0.57 M | 64 zero-delay timers fired + FIFO call barrier (per message) |
| gen_server.continue | 26.8 ns | 37.37 M | cast → `continue_` → `handle_continue` (128-cast batch + call barrier, per cast) |
| runtime.kill+wait | 855.9 ns | 1.17 M | spawn `gen_server`, brutal `kill`, wait for death |

The queue-skip kill path and the `handle_continue` action cost about the same
as normal cast delivery (25.9 ns) and spawn+stop (858.4 ns) respectively: the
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
| `--quick` | 100,000 (10 x 10,000) | 103.46 µs | 13.26 ms | 7.54 M msg/sec | 10 | +476.5 MiB (484.3 MiB) | 494.8 MiB |
| full | 1,000,000 (10 x 100,000) | 87.92 µs | 843.08 ms | 1.19 M msg/sec | 10 | +1106.6 MiB (1124.9 MiB) | 3521.3 MiB |

Canonical line: `pubsub.deliver 1000000 ops 843.1 ns/op 1186130.3 ops/s`.
Resident memory is the OS RSS of the benchmark process before spawning
subscribers, after all subscribers are registered, and after every subscriber
has handled the event; the jump after delivery is fiber stacks being touched
while running `handle_event` (4 KiB stacks x 1M consumers). Virtual memory
after subscribers is ~430 GiB mostly from reserved stack address space.

### Memory usage (`ergo-services/benchmarks/memusage`)

`zig build bench-memusage -- --procs 10000 --stack-bytes 4096` spawns 10,000
idle `gen_server` processes: 48.89 MiB total resident, +4,892 B/process
(~4.78 KiB/proc), with 39.06 MiB of fiber stacks reserved at `Node.init`.
Static sizes: `sizeof(Proc)` = 720 B, `sizeof(IdleSrv)` = 40 B.

The cross-runtime `memusage.per_proc` case spawns 10,000 idle actors per
runtime and reports the OS resident-set delta per process:

- **otpz**: `gen_server` processes on 4 KiB fiber stacks; `mach_task_basic_info`
  resident delta on macOS (`/proc/self/statm` on Linux).
- **Ergo (Go)**: `act.Actor` processes on a node; `ps -o rss=` delta.
- **Elixir**: `GenServer` processes; `ps -o rss=` delta.

otpz reserves fixed stacks up front (`max_procs * stack_bytes`) and touches
stack pages eagerly, while Go goroutines and BEAM processes have growable or
shared small heaps; this is why otpz's per-process resident number is higher
at 4 KiB stacks. The upstream 1M-process run is impractical for otpz with the
default 256 KiB stack (1M x 256 KiB = 256 GiB), so both the local and compare
runs scale to 10,000 processes and document the stack size.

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
  `memusage.per_proc 100000 ops 5080.0 B/op 486.42 MiB`; node init virtual +3.08 MiB;
  spawn/init 100000 processes in 349.76 ms; resident +484.48 MiB (4.96 KiB/proc).
- Local benchmark suite holds after reduction-budget accounting (`zig build bench`):
  `runtime.cast` 28.8 ns/op, `runtime.call` 346.4 ns/op, `runtime.spawn+stop` 846.0 ns/op,
  `runtime.send_after+cancel` 70.3 ns/op, `runtime.send_timer.fire` 1.75 us/op,
  `gen_server.continue` 30.9 ns/op, `runtime.kill+wait` 851.7 ns/op.
