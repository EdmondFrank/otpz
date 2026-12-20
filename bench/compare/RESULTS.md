# Cross-runtime benchmark: otpz vs Go Ergo vs Elixir/OTP 28

Measured on **Apple M4** (Darwin arm64, macOS 26.5.2), 3 runs per stack,
median reported. Each micro-benchmark case has a 25 ms warmup and a ~200 ms
measurement window. Ping cases are one-shot (elapsed to deliver all messages).

| Runtime | Version |
|---|---|
| otpz | Zig 0.17.0, ReleaseFast (including the `otpz` library module) |
| Ergo | Go 1.25.4, `ergo.services/ergo` @ `364c7ef` (`~/code/ergo`) |
| Elixir | Elixir 1.19.5 / Erlang/OTP 28 (erts-16.3.1, JIT), asdf install |

Reproduce:

```sh
zig build bench            # otpz-only micro-benchmarks (incl. serial shapes)
zig build bench-ping       # upstream ping scenarios (local + network)
zig build bench-memusage   # memory usage per process
RUNS=3 bench/compare/run.sh   # cross-runtime compare + table
```

The compare harness runs `zig-out/bin/otpz-bench` plus
`zig-out/bin/otpz-bench-ping --quick --local11 --localNN --network11 --networkNN` for otpz, the
matching Go Ergo harness (`bench/compare/go/main.go`) and Elixir harness
(`bench/compare/elixir/bench.exs`).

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
| codec.encode.string | 5.0 ns | 35.4 ns | 22.8 ns | otpz (Zig) |
| codec.decode.string | 18.1 ns | 74.8 ns | 25.4 ns | otpz (Zig) |
| codec.encode.string_16 | 5.4 ns | 35.3 ns | 21.9 ns | otpz (Zig) |
| codec.decode.string_16 | 17.7 ns | 75.4 ns | 24.9 ns | otpz (Zig) |
| codec.encode.string_64 | 3.8 ns | 35.2 ns | 79.0 ns | otpz (Zig) |
| codec.decode.string_64 | 20.3 ns | 77.9 ns | 26.7 ns | otpz (Zig) |
| codec.encode.string_1k | 11.2 ns | 45.8 ns | 100.0 ns | otpz (Zig) |
| codec.decode.string_1k | 95.3 ns | 153.7 ns | 90.6 ns | Elixir (OTP 28) |
| codec.encode.string_32k | 455.9 ns | 520.3 ns | 471.0 ns | otpz (Zig) |
| codec.decode.string_32k | 2.42 µs | 2.17 µs | 450.7 ns | Elixir (OTP 28) |
| codec.encode.int | 0.7 ns | 33.7 ns | 22.1 ns | otpz (Zig) |
| codec.decode.int | 0.6 ns | 60.0 ns | 22.7 ns | otpz (Zig) |
| codec.encode.pid | 0.8 ns | 36.7 ns | 26.3 ns | otpz (Zig) |
| codec.decode.pid | 0.3 ns | 101.9 ns | 43.6 ns | otpz (Zig) |
| codec.encode.slice | 3.0 ns | 117.1 ns | 51.1 ns | otpz (Zig) |
| codec.decode.slice | 20.2 ns | 212.5 ns | 36.5 ns | otpz (Zig) |
| codec.encode.struct | 31.7 ns | 86.8 ns | 173.7 ns | otpz (Zig) |
| codec.decode.struct | 56.8 ns | 218.1 ns | 173.8 ns | otpz (Zig) |
| codec.roundtrip.struct | 96.2 ns | 331.9 ns | 361.2 ns | otpz (Zig) |
| codec.encode.slice_struct | 258.6 ns | 451.4 ns | 1.04 µs | otpz (Zig) |
| codec.decode.slice_struct | 506.4 ns | 1.28 µs | 1.31 µs | otpz (Zig) |
| codec.encode.process_id | 7.1 ns | 73.7 ns | 62.1 ns | otpz (Zig) |
| codec.decode.process_id | 47.9 ns | 141.4 ns | 73.1 ns | otpz (Zig) |
| codec.encode.complex_struct | 66.4 ns | 175.3 ns | 394.1 ns | otpz (Zig) |
| codec.decode.complex_struct | 283.4 ns | 589.1 ns | 400.8 ns | otpz (Zig) |
| codec.encode.nested_struct | 224.3 ns | 440.2 ns | 1.20 µs | otpz (Zig) |
| codec.decode.nested_struct | 934.7 ns | 1.71 µs | 1.44 µs | otpz (Zig) |
| codec.encode.map | 14.8 ns | 194.2 ns | 278.9 ns | otpz (Zig) |
| codec.decode.map | 127.7 ns | 376.6 ns | 238.5 ns | otpz (Zig) |
| runtime.cast | 20.8 ns | 160.3 ns | 72.7 ns | otpz (Zig) |
| runtime.call | 344.2 ns | 871.0 ns | 654.2 ns | otpz (Zig) |
| runtime.call_named | 343.1 ns | 851.8 ns | 674.3 ns | otpz (Zig) |
| runtime.spawn+stop | 838.7 ns | 2.38 µs | 1.92 µs | otpz (Zig) |
| ping.local11 | 18.9 ns | 163.7 ns | 70.0 ns | otpz (Zig) |
| ping.localNN | 20.4 ns | 89.4 ns | 20.7 ns | otpz (Zig) |
| ping.network11 | 4.33 µs | 284.4 ns | 1.54 µs | Ergo (Go) |
| ping.networkNN | 4.20 µs | 279.8 ns | 1.48 µs | Ergo (Go) |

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

| Mode | Subscribers | Time to publish | Time to deliver all | Delivery rate | Network messages |
|---|---:|---:|---:|---:|---:|
| `--quick` | 100,000 (10 x 10,000) | 36.8 µs | 10.30 ms | 9.71 M msg/sec | 10 |
| full | 1,000,000 (10 x 100,000) | 3.70 ms | 776.3 ms | 1.29 M msg/sec | 10 |

Canonical line: `pubsub.deliver 1000000 ops 776.3 ns/op 1288223.1 ops/s`.

### Memory usage (`ergo-services/benchmarks/memusage`)

`zig build bench-memusage -- --procs 2000` (16 KiB fiber stacks): 2,000 idle
`gen_server` processes, 31.25 MiB of stacks reserved at `Node.init`, resident
memory +17,047 B/process (~16.65 KiB/proc); `sizeof(Proc)` = 584 B,
`sizeof(IdleSrv)` = 32 B. otpz uses fixed preallocated fiber stacks, so the
upstream 1M-goroutine run is not directly comparable (1M x 256 KiB = 256 GiB
with default 256 KiB stacks).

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
- The previous report's "Findings" and "Footprint" sections described the old
  thread-per-process otpz implementation and were stale; they are superseded by
  this run.
