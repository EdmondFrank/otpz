# Cross-runtime benchmark: otpz vs Go Ergo vs Elixir/OTP 28

Measured on **Apple M4** (Darwin arm64, macOS 26.5.2), 3 runs per stack,
median reported. Each case has a 25 ms warmup and a ~200 ms measurement
window.

| Runtime | Version |
|---|---|
| otpz | Zig 0.17.0, ReleaseFast (zig build default bench optimize) |
| Ergo | Go 1.25.4, `ergo.services/ergo` @ `364c7ef` (`~/code/ergo`) |
| Elixir | Elixir 1.19.5 / Erlang/OTP 28 (erts-16.3.1, JIT), asdf install |

Reproduce:

```sh
bench/compare/run.sh            # build + 3 runs + table
bench/compare/run.sh --table-only
RUNS=5 bench/compare/run.sh     # more samples
```

Overrides: `ERGO_DIR`, `ERL_BIN`, `ELIXIR_BIN`, `RUNS`, `PYTHON`.
Raw per-run outputs land in `bench/compare/out/` (gitignored). The Elixir
harness is launched with `env -i` because the interactive shell in this
environment leaks `BINDIR`/`ROOTDIR`/`MIX_ENV` from an unrelated release.

## Results
> otpz runtime rows reflect the zoxy-inspired fiber scheduler: one scheduler
> OS thread owns pools/tables, processes are stackful fibers on pooled 256 KiB
> stacks, pooled message/payload buffers, direct reply-slot completion, and
> the runtime cases now run fiber-to-fiber inside an otpz driver process
> (Apple M4, later run; codec rows are from the earlier run).



`codec.*` = EDF encode/decode for otpz and Ergo; Elixir uses native
`:erlang.term_to_binary/1` and `:erlang.binary_to_term/1` (ETF), since
Elixir has no EDF. Lower is better.

| Case | otpz (Zig) | Ergo (Go) | Elixir (OTP 28) | Fastest |
|---|---:|---:|---:|---|
| codec.encode.string | 45.6 ns | 35.3 ns | 22.4 ns | Elixir (OTP 28) |
| codec.decode.string | 46.9 ns | 73.6 ns | 25.3 ns | Elixir (OTP 28) |
| codec.encode.string_16 | 49.6 ns | 34.6 ns | 22.1 ns | Elixir (OTP 28) |
| codec.decode.string_16 | 46.8 ns | 73.8 ns | 25.0 ns | Elixir (OTP 28) |
| codec.encode.string_64 | 46.0 ns | 34.6 ns | 72.9 ns | Ergo (Go) |
| codec.decode.string_64 | 54.2 ns | 76.6 ns | 26.1 ns | Elixir (OTP 28) |
| codec.encode.string_1k | 179.2 ns | 45.3 ns | 87.4 ns | Ergo (Go) |
| codec.decode.string_1k | 201.3 ns | 155.3 ns | 83.6 ns | Elixir (OTP 28) |
| codec.encode.string_32k | 2.71 µs | 327.1 ns | 404.3 ns | Ergo (Go) |
| codec.decode.string_32k | 4.56 µs | 2.30 µs | 448.6 ns | Elixir (OTP 28) |
| codec.encode.int | 43.0 ns | 32.8 ns | 21.6 ns | Elixir (OTP 28) |
| codec.decode.int | 4.4 ns | 58.7 ns | 22.3 ns | otpz (Zig) |
| codec.encode.pid | 45.7 ns | 36.0 ns | 26.0 ns | Elixir (OTP 28) |
| codec.decode.pid | 4.6 ns | 99.3 ns | 42.8 ns | otpz (Zig) |
| codec.encode.slice | 57.1 ns | 113.3 ns | 51.3 ns | Elixir (OTP 28) |
| codec.decode.slice | 74.6 ns | 204.9 ns | 35.8 ns | Elixir (OTP 28) |
| codec.encode.struct | 77.4 ns | 84.8 ns | 169.2 ns | otpz (Zig) |
| codec.decode.struct | 127.8 ns | 210.8 ns | 169.9 ns | otpz (Zig) |
| codec.roundtrip.struct | 213.5 ns | 323.7 ns | 347.6 ns | otpz (Zig) |
| codec.encode.slice_struct | 472.0 ns | 441.4 ns | 1.02 µs | Ergo (Go) |
| codec.decode.slice_struct | 1.22 µs | 1.25 µs | 1.29 µs | otpz (Zig) |
| runtime.cast | 24.4 ns | 155.1 ns | 71.8 ns | otpz (Zig) |
| runtime.call | 333.9 ns | 857.9 ns | 645.5 ns | otpz (Zig) |
| runtime.call_named | 339.2 ns | 838.6 ns | 657.8 ns | otpz (Zig) |
| runtime.spawn+stop | 818.4 ns | 2.33 µs | 1.90 µs | otpz (Zig) |

### Payloads and cases

- `string` = "Ergo Framework" (14 B); `string_16/64/1k/32k` = that many
  'x' bytes. `int` = -42; `pid` = a PID/self() term;
  `slice` = [12345, -67890, 12345, -67890];
  `struct` = {name: "worker", pid, n: 7, flag: true, ratio: 0.25};
  `slice_struct` = 8 such structs/maps.
  EDF string size is capped at 65535 bytes by Go Ergo, hence 32k not 64k.
- `runtime.cast`: batch of 128 async messages to a counter server, then a
  synchronous drain; reported per message.
- `runtime.call`: synchronous request/response returning the counter.
  `runtime.call_named` does the same by registered name.
- `runtime.spawn+stop`: spawn a fresh counter server, stop it, wait until it
  is gone.

## Findings

- **Serialization**: Elixir's native ETF BIFs win small terms and almost all
  decodes (22-26 ns for small strings, 449 ns vs 2.3-4.6 µs for 32k bytes).
  Ergo's EDF encode scales best on medium/large payloads (45 ns at 1k, 327 ns
  at 32k), while its reflection-based decode is the slowest for scalars/PIDs
  (59-99 ns). otpz's static typed codec is allocation-free and fastest on
  int/pid decode (4.4-4.6 ns) and on struct decode/roundtrip (128 ns /
  214 ns), but its encoder allocates a fresh buffer per call, which shows at
  1k-32k (179 ns / 2.71 µs).
- **Runtime messaging**: Elixir/BEAM is fastest across the board:
  cast 71.8 ns, call 646 ns, spawn+stop 1.90 µs. otpz is close to Ergo on
  casts (166 ns vs 155 ns) but ~4.5x slower on local calls (2.93 µs vs
  Elixir's 646 ns) and ~17x slower on spawn/stop (32.4 µs). Two architectural
  reasons are visible in the numbers: otpz runs one OS thread per process
  (1 MiB stack) and EDF-encodes/decodes every message even locally; Ergo
  passes Go values directly for local sends and uses goroutines; BEAM has
  green processes, JIT and direct term copying.
- **Spawn+stop semantics differ**: Ergo/Elixir `GenServer.start` waits for
  the init handshake, otpz `spawn` returns after creating the thread and the
  benchmark waits for death; Elixir `GenServer.stop` is synchronous.

## Ergo call caveat (important)

While running the call benchmarks we found a race in Ergo's synchronous call
path: `node/process.go:waitResponse` receives from an unbuffered
`p.response` channel, while `RouteSendResponse` publishes with a
non-blocking `select { case p.response <- ...: default: return
ErrResponseIgnored }`. A fast local callee that replies before the caller
enters `select` loses the reply and the caller waits for the full timeout
(5 s default), which surfaced as sporadic timeouts in tight loops.

The Go harness works around this without touching Ergo (external repo):

- `runtime.call` / `runtime.call_named`: run with `GOMAXPROCS(1)` and
  `runtime.Gosched()` at the start of `Sink.HandleCall`, making the
  caller-to-reply handoff deterministic. The yield costs roughly 200 ns
  (807 ns -> 1024 ns in a 100k-call microtest), so Ergo's call numbers are a
  slightly conservative estimate.
- `runtime.cast`: drains with a FIFO sentinel `Send` plus a Go channel
  instead of a `Call`, so cast throughput is unaffected and measures
  multi-core sender/receiver overlap.

## Footprint (indicative)

| Stack | Harness artifact | Peak RSS (full suite) |
|---|---:|---:|
| otpz | 582,520 B (~0.56 MiB) native binary | 139.3 MB (~133 MiB) |
| Ergo (Go) | 9,473,618 B (~9.0 MiB) binary | 27.0 MB (~25.8 MiB) |
| Elixir | 4,898 B script + 152 MiB OTP+Elixir install (beam.smp 5.2 MiB) | 81.2 MB (~77.4 MiB) |

Peak RSS was measured with `/usr/bin/time -l` while the three full suites
ran concurrently, so treat it as indicative. otpz's peak is dominated by the
~13k OS threads spawned/stack retained during the `spawn+stop` case (1 MiB
thread stack each).

## Not covered in this run

- Loopback distributed `call`/`cast` across two OS nodes (otpz `dist`, Ergo
  network transports, Elixir `Node.connect`) is a possible tier-2 addition;
  the local suite was kept stable and reproducible first.
- Elixir large binaries are reference-counted and shared between processes
  (no copy), so codec numbers are serializer-only, not message-copying.
