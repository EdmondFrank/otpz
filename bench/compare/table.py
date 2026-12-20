#!/usr/bin/env python3
"""Aggregate benchmark outputs from otpz, Go Ergo and Elixir into a table."""
import glob
import os
import re
import statistics
import sys

LINE_RE = re.compile(r"^(\S+)\s+(\d+)\s+ops\s+([\d.]+)\s+ns/op\s+([\d.]+)\s+ops/s")

CANONICAL = [
    "codec.encode.string", "codec.decode.string",
    "codec.encode.string_16", "codec.decode.string_16",
    "codec.encode.string_64", "codec.decode.string_64",
    "codec.encode.string_1k", "codec.decode.string_1k",
    "codec.encode.string_32k", "codec.decode.string_32k",
    "codec.encode.int", "codec.decode.int",
    "codec.encode.pid", "codec.decode.pid",
    "codec.encode.slice", "codec.decode.slice",
    "codec.encode.struct", "codec.decode.struct",
    "codec.roundtrip.struct",
    "codec.encode.slice_struct", "codec.decode.slice_struct",
    "codec.encode.process_id", "codec.decode.process_id",
    "codec.encode.complex_struct", "codec.decode.complex_struct",
    "codec.encode.nested_struct", "codec.decode.nested_struct",
    "codec.encode.map", "codec.decode.map",
    "runtime.cast", "runtime.call", "runtime.call_named", "runtime.spawn+stop",
    "ping.local11", "ping.localNN",
    "ping.network11", "ping.networkNN",
]

STACKS = [("otpz", "otpz (Zig)"), ("go", "Ergo (Go)"), ("elixir", "Elixir (OTP 28)")]


def canonical_name(stack, name):
    if stack == "otpz" and name.startswith("edf."):
        return "codec." + name[len("edf."):]
    return name


def fmt_ns(ns):
    if ns < 1_000:
        return f"{ns:.1f} ns"
    if ns < 1_000_000:
        return f"{ns / 1_000:.2f} µs"
    return f"{ns / 1_000_000:.2f} ms"


def main():
    out_dir = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(__file__), "out")
    results = {}
    for stack, _ in STACKS:
        samples = {}
        files = sorted(glob.glob(os.path.join(out_dir, stack, "run*.txt")))
        for path in files:
            with open(path, encoding="utf-8") as fh:
                for line in fh:
                    m = LINE_RE.match(line)
                    if not m:
                        continue
                    name = canonical_name(stack, m.group(1))
                    samples.setdefault(name, []).append(float(m.group(3)))
        results[stack] = {k: (statistics.median(v), len(v)) for k, v in samples.items()}

    cases = [c for c in CANONICAL if any(c in results[s] for s, _ in STACKS)]

    print("| Case | otpz (Zig) | Ergo (Go) | Elixir (OTP 28) | Fastest |")
    print("|---|---:|---:|---:|---|")
    for case in cases:
        cells = []
        best = None
        best_stack = None
        for stack, _ in STACKS:
            val = results[stack].get(case)
            if val is None:
                cells.append("—")
                continue
            ns = val[0]
            cells.append(fmt_ns(ns))
            if best is None or ns < best:
                best = ns
                best_stack = stack
        label = dict(STACKS).get(best_stack, "—")
        print(f"| {case} | {cells[0]} | {cells[1]} | {cells[2]} | {label} |")


if __name__ == "__main__":
    main()
