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
| codec.encode.string | 5.1 ns | 37.0 ns | 22.8 ns | otpz (Zig) |
| codec.decode.string | 18.1 ns | 75.8 ns | 25.3 ns | otpz (Zig) |
| codec.encode.string_16 | 5.6 ns | 36.0 ns | 22.1 ns | otpz (Zig) |
| codec.decode.string_16 | 17.4 ns | 76.6 ns | 24.9 ns | otpz (Zig) |
| codec.encode.string_64 | 3.9 ns | 36.3 ns | 72.7 ns | otpz (Zig) |
| codec.decode.string_64 | 21.5 ns | 80.0 ns | 25.8 ns | otpz (Zig) |
| codec.encode.string_1k | 11.4 ns | 46.5 ns | 88.6 ns | otpz (Zig) |
| codec.decode.string_1k | 91.8 ns | 175.2 ns | 81.5 ns | Elixir (OTP 28) |
| codec.encode.string_32k | 469.9 ns | 351.6 ns | 424.1 ns | Ergo (Go) |
| codec.decode.string_32k | 2.50 µs | 2.78 µs | 462.3 ns | Elixir (OTP 28) |
| codec.encode.int | 0.7 ns | 34.8 ns | 22.0 ns | otpz (Zig) |
| codec.decode.int | 0.6 ns | 61.2 ns | 22.4 ns | otpz (Zig) |
| codec.encode.pid | 0.8 ns | 38.5 ns | 26.1 ns | otpz (Zig) |
| codec.decode.pid | 0.3 ns | 104.5 ns | 43.4 ns | otpz (Zig) |
| codec.encode.slice | 3.0 ns | 120.9 ns | 51.8 ns | otpz (Zig) |
| codec.decode.slice | 19.9 ns | 213.8 ns | 36.6 ns | otpz (Zig) |
| codec.encode.struct | 31.5 ns | 89.5 ns | 170.2 ns | otpz (Zig) |
| codec.decode.struct | 57.1 ns | 223.8 ns | 176.6 ns | otpz (Zig) |
| codec.roundtrip.struct | 95.8 ns | 341.0 ns | 351.0 ns | otpz (Zig) |
| codec.encode.slice_struct | 253.8 ns | 459.3 ns | 1.03 µs | otpz (Zig) |
| codec.decode.slice_struct | 513.3 ns | 1.31 µs | 1.33 µs | otpz (Zig) |
| codec.encode.process_id | 6.8 ns | 76.3 ns | 62.0 ns | otpz (Zig) |
| codec.decode.process_id | 48.3 ns | 143.7 ns | 74.4 ns | otpz (Zig) |
| codec.encode.complex_struct | 66.6 ns | 178.6 ns | 385.4 ns | otpz (Zig) |
| codec.decode.complex_struct | 286.8 ns | 588.8 ns | 396.2 ns | otpz (Zig) |
| codec.encode.nested_struct | 222.4 ns | 448.2 ns | 1.21 µs | otpz (Zig) |
| codec.decode.nested_struct | 942.1 ns | 1.74 µs | 1.43 µs | otpz (Zig) |
| codec.encode.map | 14.9 ns | 201.1 ns | 288.1 ns | otpz (Zig) |
| codec.decode.map | 128.0 ns | 384.5 ns | 240.4 ns | otpz (Zig) |
| runtime.cast | 20.9 ns | 160.3 ns | 72.2 ns | otpz (Zig) |
| runtime.call | 344.6 ns | 877.9 ns | 657.9 ns | otpz (Zig) |
| runtime.call_named | 343.6 ns | 856.0 ns | 668.7 ns | otpz (Zig) |
| runtime.spawn+stop | 832.3 ns | 2.39 µs | 1.90 µs | otpz (Zig) |
| ping.local11 | 19.5 ns | 165.3 ns | 65.1 ns | otpz (Zig) |
| ping.localNN | 19.9 ns | 81.9 ns | 18.6 ns | Elixir (OTP 28) |
| ping.network11 | 4.29 µs | 322.2 ns | 1.55 µs | Ergo (Go) |
| ping.networkNN | 4.20 µs | 400.5 ns | 1.47 µs | Ergo (Go) |

| Memory case | otpz (Zig) | Ergo (Go) | Elixir (OTP 28) | Lowest |
|---|---:|---:|---:|---|
| memusage.per_proc (bytes/process) | 4.65 KiB | 1.68 KiB | 2.68 KiB | Ergo (Go) |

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
| `--quick` | 100,000 (10 x 10,000) | 51.13 µs | 14.48 ms | 6.91 M msg/sec | 10 | +463.5 MiB (471.3 MiB) | 481.0 MiB |
| full | 1,000,000 (10 x 100,000) | 92.58 µs | 969.6 ms | 1.03 M msg/sec | 10 | +820.8 MiB (839.2 MiB) | 2975.5 MiB |

Canonical line: `pubsub.deliver 1000000 ops 969.6 ns/op 1031376.6 ops/s`.
Resident memory is the OS RSS of the benchmark process before spawning
subscribers, after all subscribers are registered, and after every subscriber
has handled the event; the jump after delivery is fiber stacks being touched
while running `handle_event` (4 KiB stacks x 1M consumers). Virtual memory
after subscribers is ~430 GiB mostly from reserved stack address space.

### Memory usage (`ergo-services/benchmarks/memusage`)

`zig build bench-memusage -- --procs 10000 --stack-bytes 4096` spawns 10,000
idle `gen_server` processes: 47.55 MiB total resident, +4,757 B/process
(~4.65 KiB/proc), with 39.06 MiB of fiber stacks reserved at `Node.init`.
Static sizes: `sizeof(Proc)` = 592 B, `sizeof(IdleSrv)` = 32 B.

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
