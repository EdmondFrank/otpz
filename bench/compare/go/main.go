// Command go-bench benchmarks Go Ergo Framework on the same cases as
// bench/main.zig (otpz) and bench/compare/elixir/bench.exs.
package main

import (
	"fmt"
	"os"
	stdruntime "runtime"
	"strings"
	"sync"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	"ergo.services/ergo/lib"
	"ergo.services/ergo/net/edf"
)

const (
	warmupNS  = int64(25 * time.Millisecond)
	measureNS = int64(200 * time.Millisecond)
	maxIters  = uint64(100_000_000)
)

func bench(name string, opsPerIter uint64, max uint64, fn func() error) {
	var iters uint64
	start := time.Now()
	for {
		if err := fn(); err != nil {
			panic(err)
		}
		iters++
		if iters >= 64 && time.Since(start).Nanoseconds() >= warmupNS {
			break
		}
		if iters >= 1_000_000 {
			break
		}
	}

	iters = 0
	start = time.Now()
	var elapsed int64
	for {
		if err := fn(); err != nil {
			panic(err)
		}
		iters++
		if iters < 64 || iters%64 == 0 {
			elapsed = time.Since(start).Nanoseconds()
			if elapsed >= measureNS || iters >= max {
				break
			}
		}
	}
	if elapsed <= 0 {
		elapsed = 1
	}
	totalOps := iters * opsPerIter
	nsPerOp := float64(elapsed) / float64(totalOps)
	opsPerSec := float64(totalOps) * 1e9 / float64(elapsed)
	fmt.Printf("%-30s %10d ops  %12.1f ns/op  %12.1f ops/s\n", name, totalOps, nsPerOp, opsPerSec)
}

type Worker struct {
	Name  string
	Pid   gen.PID
	N     uint32
	Flag  bool
	Ratio float64
}

func makeCodecOpts() (edf.Options, edf.Options) {
	_ = edf.RegisterTypeOf(Worker{})
	regs := edf.GetRegCache()
	var names []string
	for _, name := range regs {
		names = append(names, name)
	}
	encOpts := edf.Options{RegCache: edf.MakeEncodeRegTypeCache(names)}
	decCache := new(sync.Map)
	for id, name := range regs {
		decCache.Store(id, name)
	}
	return encOpts, edf.Options{RegCache: decCache}
}

func benchEncode(name string, value any, opts edf.Options) {
	buf := lib.TakeBuffer()
	defer lib.ReleaseBuffer(buf)
	bench(name, 1, maxIters, func() error {
		buf.Reset()
		return edf.Encode(value, buf, opts)
	})
}

func benchDecode(name string, value any, encOpts, decOpts edf.Options) {
	buf := lib.TakeBuffer()
	defer lib.ReleaseBuffer(buf)
	if err := edf.Encode(value, buf, encOpts); err != nil {
		panic(err)
	}
	encoded := append([]byte(nil), buf.B...)
	bench(name, 1, maxIters, func() error {
		_, _, err := edf.Decode(encoded, decOpts)
		return err
	})
}

func runCodec() {
	encOpts, decOpts := makeCodecOpts()

	fmt.Println("-- codec --")
	strs := []struct {
		suffix string
		value  string
	}{
		{"string", "Ergo Framework"},
		{"string_16", strings.Repeat("x", 16)},
		{"string_64", strings.Repeat("x", 64)},
		{"string_1k", strings.Repeat("x", 1024)},
		{"string_32k", strings.Repeat("x", 32*1024)},
	}
	for _, tc := range strs {
		benchEncode("codec.encode."+tc.suffix, tc.value, encOpts)
		benchDecode("codec.decode."+tc.suffix, tc.value, encOpts, decOpts)
	}

	benchEncode("codec.encode.int", int64(-42), encOpts)
	benchDecode("codec.decode.int", int64(-42), encOpts, decOpts)

	pid := gen.PID{Node: "demo@127.0.0.1", ID: 312, Creation: 2}
	benchEncode("codec.encode.pid", pid, encOpts)
	benchDecode("codec.decode.pid", pid, encOpts, decOpts)

	slice := []int32{12345, -67890, 12345, -67890}
	benchEncode("codec.encode.slice", slice, encOpts)
	benchDecode("codec.decode.slice", slice, encOpts, decOpts)

	worker := Worker{Name: "worker", Pid: pid, N: 7, Flag: true, Ratio: 0.25}
	benchEncode("codec.encode.struct", worker, encOpts)
	benchDecode("codec.decode.struct", worker, encOpts, decOpts)

	bench("codec.roundtrip.struct", 1, maxIters, func() error {
		buf := lib.TakeBuffer()
		defer lib.ReleaseBuffer(buf)
		if err := edf.Encode(worker, buf, encOpts); err != nil {
			return err
		}
		_, _, err := edf.Decode(buf.B, decOpts)
		return err
	})

	workers := make([]Worker, 8)
	for i := range workers {
		workers[i] = Worker{
			Name:  "worker",
			Pid:   gen.PID{Node: "demo@127.0.0.1", ID: uint64(i), Creation: 2},
			N:     uint32(i),
			Flag:  i%2 == 0,
			Ratio: 0.5,
		}
	}
	benchEncode("codec.encode.slice_struct", workers, encOpts)
	benchDecode("codec.decode.slice_struct", workers, encOpts, decOpts)
}

// ---- runtime ----------------------------------------------------------------

type noopMsg struct{}
type countMsg struct{}
type flushMsg struct{ done chan struct{} }

type Sink struct {
	act.Actor
	n uint64
}

func sinkFactory() gen.ProcessBehavior { return &Sink{} }

func (s *Sink) Init(args ...any) error { return nil }

func (s *Sink) HandleMessage(from gen.PID, message any) error {
	if f, ok := message.(flushMsg); ok {
		f.done <- struct{}{}
		return nil
	}
	s.n++
	return nil
}

func (s *Sink) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	// With GOMAXPROCS(1) this guarantees the caller has entered waitResponse
	// before the reply is sent; see the note in runAll.
	stdruntime.Gosched()
	return s.n, nil
}

type runMsg struct{}

type Driver struct {
	act.Actor
	sinkPid gen.PID
	done    chan struct{}
}

func (d *Driver) Init(args ...any) error {
	for _, a := range args {
		switch v := a.(type) {
		case gen.PID:
			d.sinkPid = v
		case chan struct{}:
			d.done = v
		}
	}
	return nil
}

func (d *Driver) HandleMessage(from gen.PID, message any) error {
	if _, ok := message.(runMsg); ok {
		defer close(d.done)
		defer func() {
			if r := recover(); r != nil {
				fmt.Fprintf(os.Stderr, "driver panic: %v\n", r)
				os.Exit(2)
			}
		}()
		d.runAll()
	}
	return nil
}

func (d *Driver) runAll() {
	fmt.Println("\n-- runtime --")
	const batch = 128

	flushed := make(chan struct{}, 1)
	bench("runtime.cast", batch, maxIters, func() error {
		for i := 0; i < batch; i++ {
			if err := d.Send(d.sinkPid, noopMsg{}); err != nil {
				return err
			}
		}
		// Flush via a FIFO sentinel send (avoids Ergo's racy Call path).
		if err := d.Send(d.sinkPid, flushMsg{done: flushed}); err != nil {
			return err
		}
		select {
		case <-flushed:
			return nil
		case <-time.After(5 * time.Second):
			return fmt.Errorf("cast flush timeout")
		}
	})

	// Ergo's process.waitResponse uses an unbuffered response channel with a
	// non-blocking send, so a very fast callee can reply before the caller
	// enters select and the reply is dropped. One P makes the handoff
	// deterministic without adding any artificial delay.
	prev := stdruntime.GOMAXPROCS(1)
	bench("runtime.call", 1, maxIters, func() error {
		_, err := d.Call(d.sinkPid, countMsg{})
		return err
	})
	stdruntime.GOMAXPROCS(prev)

	prev = stdruntime.GOMAXPROCS(1)
	bench("runtime.call_named", 1, maxIters, func() error {
		_, err := d.Call(gen.Atom("sink"), countMsg{})
		return err
	})
	stdruntime.GOMAXPROCS(prev)

	bench("runtime.spawn+stop", 1, 1_000_000, func() error {
		pid, err := d.Node().Spawn(sinkFactory, gen.ProcessOptions{})
		if err != nil {
			return err
		}
		if err := d.Node().Kill(pid); err != nil {
			return err
		}
		for {
			_, err := d.Node().ProcessInfo(pid)
			if err == gen.ErrProcessUnknown {
				return nil
			}
			if err != nil {
				return err
			}
			stdruntime.Gosched()
		}
	})
}

func main() {
	runCodec()

	nopt := gen.NodeOptions{}
	nopt.Log.DefaultLogger.Disable = true
	node, err := ergo.StartNode("bench@localhost", nopt)
	if err != nil {
		fmt.Fprintln(os.Stderr, "start node:", err)
		os.Exit(1)
	}

	sinkPid, err := node.SpawnRegister("sink", sinkFactory, gen.ProcessOptions{})
	if err != nil {
		fmt.Fprintln(os.Stderr, "spawn sink:", err)
		os.Exit(1)
	}

	done := make(chan struct{})
	driverPid, err := node.Spawn(func() gen.ProcessBehavior { return &Driver{} }, gen.ProcessOptions{}, sinkPid, done)
	if err != nil {
		fmt.Fprintln(os.Stderr, "spawn driver:", err)
		os.Exit(1)
	}
	if err := node.Send(driverPid, runMsg{}); err != nil {
		fmt.Fprintln(os.Stderr, "send run:", err)
		os.Exit(1)
	}
	<-done
	node.StopForce()
	fmt.Println("\ndone.")
}
