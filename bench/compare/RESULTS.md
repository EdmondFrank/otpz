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
`zig-out/bin/otpz-bench-ping --quick --local11 --localNN` for otpz, the
matching Go Ergo harness (`bench/compare/go/main.go`) and Elixir harness
(`bench/compare/elixir/bench.exs`).

## Results

`codec.*` = EDF encode/decode for otpz and Ergo; Elixir uses native
`:erlang.term_to_binary/1` and `:erlang.binary_to_term/1` (ETF). Lower is
better.

| Case | otpz (Zig) | Ergo (Go) | Elixir (OTP 28) | Fastest |
|---|---:|---:|---:|---|
| codec.encode.string | 17.6 ns | 36.9 ns | 22.6 ns | otpz (Zig) |
| codec.decode.string | 17.7 ns | 73.2 ns | 25.0 ns | otpz (Zig) |
| codec.encode.string_16 | 17.3 ns | 36.1 ns | 21.9 ns | otpz (Zig) |
| codec.decode.string_16 | 17.1 ns | 73.0 ns | 24.3 ns | otpz (Zig) |
| codec.encode.string_64 | 20.9 ns | 37.0 ns | 72.2 ns | otpz (Zig) |
| codec.decode.string_64 | 20.3 ns | 76.6 ns | 25.8 ns | otpz (Zig) |
| codec.encode.string_1k | 87.6 ns | 46.8 ns | 88.5 ns | Ergo (Go) |
| codec.decode.string_1k | 91.7 ns | 152.6 ns | 81.1 ns | Elixir (OTP 28) |
| codec.encode.string_32k | 2.46 µs | 324.9 ns | 408.6 ns | Ergo (Go) |
| codec.decode.string_32k | 2.47 µs | 2.18 µs | 445.6 ns | Elixir (OTP 28) |
| codec.encode.int | 15.7 ns | 33.8 ns | 21.8 ns | otpz (Zig) |
| codec.decode.int | 0.5 ns | 58.6 ns | 22.3 ns | otpz (Zig) |
| codec.encode.pid | 16.3 ns | 37.4 ns | 26.3 ns | otpz (Zig) |
| codec.decode.pid | 0.4 ns | 99.3 ns | 43.0 ns | otpz (Zig) |
| codec.encode.slice | 17.8 ns | 115.0 ns | 49.7 ns | otpz (Zig) |
| codec.decode.slice | 19.8 ns | 210.0 ns | 35.7 ns | otpz (Zig) |
| codec.encode.struct | 65.6 ns | 85.3 ns | 178.1 ns | otpz (Zig) |
| codec.decode.struct | 54.0 ns | 213.4 ns | 175.7 ns | otpz (Zig) |
| codec.roundtrip.struct | 100.4 ns | 324.3 ns | 345.7 ns | otpz (Zig) |
| codec.encode.slice_struct | 101.4 ns | 444.2 ns | 1.03 µs | otpz (Zig) |
| codec.decode.slice_struct | 487.9 ns | 1.25 µs | 1.30 µs | otpz (Zig) |
| codec.encode.process_id | 29.8 ns | 72.2 ns | 61.2 ns | otpz (Zig) |
| codec.decode.process_id | 47.1 ns | 136.9 ns | 72.8 ns | otpz (Zig) |
| codec.encode.complex_struct | 138.3 ns | 171.5 ns | 392.8 ns | otpz (Zig) |
| codec.decode.complex_struct | 280.1 ns | 574.2 ns | 388.8 ns | otpz (Zig) |
| codec.encode.nested_struct | 387.7 ns | 433.5 ns | 1.17 µs | otpz (Zig) |
| codec.decode.nested_struct | 917.6 ns | 1.70 µs | 1.41 µs | otpz (Zig) |
| codec.encode.map | 40.3 ns | 190.7 ns | 274.0 ns | otpz (Zig) |
| codec.decode.map | 123.2 ns | 372.5 ns | 235.9 ns | otpz (Zig) |
| runtime.cast | 21.8 ns | 160.0 ns | 71.3 ns | otpz (Zig) |
| runtime.call | 336.5 ns | 854.8 ns | 638.5 ns | otpz (Zig) |
| runtime.call_named | 339.6 ns | 844.7 ns | 655.8 ns | otpz (Zig) |
| runtime.spawn+stop | 792.7 ns | 2.37 µs | 1.89 µs | otpz (Zig) |
| ping.local11 | 19.6 ns | 158.9 ns | 68.5 ns | otpz (Zig) |
| ping.localNN | 20.6 ns | 88.2 ns | 18.8 ns | Elixir (OTP 28) |

### Extended serial shapes

Mirrors `ergo-services/benchmarks/serial`: `complex_struct`, `nested_struct`,
`map`, `process_id`. Because Zig EDF has no `std.HashMap` encoder, all three
harnesses represent map-like fields (`metadata`, `complex_map`, `nested_map`,
`map`) as lists of `{key, value}` entries. Encode/decode still walks the same
dynamic key/value shape; results are not a test of native map iteration.

### Ping (local, `ergo-services/benchmarks/ping`)

`ping.local11` = 1 sender -> 1 receiver (200,000 messages);
`ping.localNN` = `NCPU` sender/receiver pairs, 50,000 messages each
(10 x 50,000 = 500,000 on this machine). otpz uses `zig build bench-ping -- --quick --local11
--localNN`; Go Ergo uses actors with a `sync.WaitGroup` completion barrier;
Elixir uses native process `send/2`.

otpz-only network ping (`zig build bench-ping -- --quick`, two in-process nodes
over real TCP via `dist`, 200k/50k messages):

| Case | ns/op | msg/sec |
|---|---:|---:|
| ping.network11 | 4243.7 ns | 235,642 |
| ping.networkNN | 4174.4 ns | 239,555 |

Adaptation notes: otpz schedules on one cooperative thread, so local senders
yield every 64 messages (the scheduler quantum) and network senders follow each
2048-message batch with a `count` call as a FIFO barrier (`pong_0..` are
pre-registered; otpz has no remote spawn). Network ping is not cross-runtime
compared yet. The distributed pub/sub 1M benchmark is not covered: otpz has no
event registration / `monitor_event` / cross-node subscription-sharing API.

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
