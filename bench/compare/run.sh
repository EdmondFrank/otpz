#!/usr/bin/env bash
# Build and run the cross-runtime benchmark suite (otpz vs Go Ergo vs Elixir).
# Usage: bench/compare/run.sh [--table-only]
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
COMPARE="$ROOT/bench/compare"
OUT="$COMPARE/out"
ERGO_DIR="${ERGO_DIR:-$HOME/code/ergo}"
ERL_BIN="${ERL_BIN:-$HOME/.asdf/installs/erlang/28.4.2/bin}"
ELIXIR_BIN="${ELIXIR_BIN:-$HOME/.asdf/installs/elixir/1.19.5-otp-28/bin}"
RUNS="${RUNS:-3}"
PYTHON="${PYTHON:-python3}"

mkdir -p "$OUT/otpz" "$OUT/go" "$OUT/elixir"

if [ "${1:-}" != "--table-only" ]; then
  rm -f "$OUT/otpz"/run*.txt "$OUT/go"/run*.txt "$OUT/elixir"/run*.txt
  echo "== building otpz bench (ReleaseFast) =="
  (cd "$ROOT" && zig build) >/dev/null

  echo "== building Go Ergo bench =="
  GO_TMP="$(mktemp -d)"
  trap 'rm -rf "$GO_TMP"' EXIT
  cp "$COMPARE/go/main.go" "$GO_TMP/main.go"
  cat > "$GO_TMP/go.mod" <<EOF
module otpz-bench-compare

go 1.25

require ergo.services/ergo v0.0.0

replace ergo.services/ergo => $ERGO_DIR
EOF
  (cd "$GO_TMP" && go build -o "$GO_TMP/go-bench" .)

  echo "== environment ==" | tee "$OUT/env.txt"
  {
    uname -sm
    sw_vers -productVersion 2>/dev/null || true
    sysctl -n machdep.cpu.brand_string 2>/dev/null || true
    zig version
    go version
    env -i HOME="$HOME" PATH="$ERL_BIN:/usr/bin:/bin:/usr/sbin:/sbin" \
      "$ERL_BIN/erl" -noshell -eval 'io:format("Erlang/OTP ~s erts-~s~n", [erlang:system_info(otp_release), erlang:system_info(version)]), halt().' 2>/dev/null || true
    env -i HOME="$HOME" PATH="$ERL_BIN:$ELIXIR_BIN:/usr/bin:/bin:/usr/sbin:/sbin" \
      "$ELIXIR_BIN/elixir" --version 2>/dev/null | tail -1 || true
  } | tee -a "$OUT/env.txt"

  echo "== running benchmarks ($RUNS runs each) =="
  for i in $(seq 1 "$RUNS"); do
    echo "  run $i/$RUNS"
    {
      "$ROOT/zig-out/bin/otpz-bench"
      echo
      "$ROOT/zig-out/bin/otpz-bench-ping" --quick --local11 --localNN --network11 --networkNN
    } > "$OUT/otpz/run$i.txt" 2>&1
    "$GO_TMP/go-bench" > "$OUT/go/run$i.txt" 2> "$OUT/go/run$i.err"
    env -i HOME="$HOME" PATH="$ERL_BIN:$ELIXIR_BIN:/usr/bin:/bin:/usr/sbin:/sbin" \
      elixir "$COMPARE/elixir/bench.exs" > "$OUT/elixir/run$i.txt" 2> "$OUT/elixir/run$i.err"
  done
fi

echo
"$PYTHON" "$COMPARE/table.py" "$OUT" | tee "$OUT/summary.md"
