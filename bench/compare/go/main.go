// Command go-bench benchmarks Go Ergo Framework on the same cases as
// bench/main.zig (otpz) and bench/compare/elixir/bench.exs.
package main

import (
	"fmt"
	"os"
	"os/exec"
	stdruntime "runtime"
	"strconv"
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

// Shapes from ergo-services/benchmarks/serial. Maps are represented as
// {key, value} entry lists to match the otpz/Elixir compare harnesses.
type ProcessID struct {
	Node string
	Name string
}

type TagEntry struct {
	Key   string
	Value string
}

type MapValue struct {
	Name string
	Id   int32
}

type MapEntry struct {
	Key   string
	Value MapValue
}

type ComplexStructValue struct {
	Name      string
	Id        int32
	Tags      []string
	Metadata  []TagEntry
	Pid       gen.PID
	ProcessId ProcessID
}

type ComplexEntry struct {
	Key   string
	Value ComplexStructValue
}

type NestedStructValue struct {
	Name       string
	Id         int32
	Complex    ComplexStructValue
	ComplexMap []ComplexEntry
	NestedMap  []TagEntry
}

func makeCodecOpts() (edf.Options, edf.Options) {
	for _, v := range []any{
		Worker{}, ProcessID{}, TagEntry{}, MapValue{}, MapEntry{},
		ComplexStructValue{}, ComplexEntry{}, NestedStructValue{},
	} {
		_ = edf.RegisterTypeOf(v)
	}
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

	pidVal := ProcessID{Node: "demo@127.0.0.1", Name: "example"}
	benchEncode("codec.encode.process_id", pidVal, encOpts)
	benchDecode("codec.decode.process_id", pidVal, encOpts, decOpts)

	complex := ComplexStructValue{
		Name: "test",
		Id:   123,
		Tags: []string{"tag1", "tag2"},
		Metadata: []TagEntry{
			{Key: "key1", Value: "value1"},
			{Key: "key2", Value: "value2"},
		},
		Pid:       gen.PID{Node: "node1", ID: 1, Creation: 1},
		ProcessId: ProcessID{Node: "node1", Name: "process1"},
	}
	benchEncode("codec.encode.complex_struct", complex, encOpts)
	benchDecode("codec.decode.complex_struct", complex, encOpts, decOpts)

	inner := ComplexStructValue{
		Name:     "complex_value",
		Id:       789,
		Tags:     []string{"tag1"},
		Metadata: []TagEntry{{Key: "key1", Value: "value1"}},
		Pid:      gen.PID{Node: "nested_node", ID: 2, Creation: 2},
		ProcessId: ProcessID{
			Node: "nested_node",
			Name: "nested_process",
		},
	}
	nested := NestedStructValue{
		Name:    "nested_test",
		Id:      456,
		Complex: inner,
		ComplexMap: []ComplexEntry{
			{Key: "complex1", Value: inner},
			{Key: "complex2", Value: inner},
		},
		NestedMap: []TagEntry{
			{Key: "key1", Value: "value1"},
			{Key: "key2", Value: "value2"},
		},
	}
	benchEncode("codec.encode.nested_struct", nested, encOpts)
	benchDecode("codec.decode.nested_struct", nested, encOpts, decOpts)

	m := []MapEntry{
		{Key: "key1", Value: MapValue{Name: "value1", Id: 1}},
		{Key: "key2", Value: MapValue{Name: "value2", Id: 2}},
	}
	benchEncode("codec.encode.map", m, encOpts)
	benchDecode("codec.decode.map", m, encOpts, decOpts)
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

// ---- ping (local, aligned with otpz bench-ping --quick) --------------------

type pingSink struct {
	act.Actor
	wg *sync.WaitGroup
}

func pingSinkFactory() gen.ProcessBehavior { return &pingSink{} }

func (s *pingSink) Init(args ...any) error {
	for _, a := range args {
		if wg, ok := a.(*sync.WaitGroup); ok {
			s.wg = wg
		}
	}
	return nil
}

func (s *pingSink) HandleMessage(from gen.PID, message any) error {
	s.wg.Done()
	return nil
}

type pingGo struct{}

type pingArgs struct {
	pong  gen.PID
	n     int
	wg    *sync.WaitGroup
	ready chan struct{}
	start chan struct{}
}

type pingActor struct {
	act.Actor
	args *pingArgs
}

func pingActorFactory() gen.ProcessBehavior { return &pingActor{} }

func (p *pingActor) Init(args ...any) error {
	for _, a := range args {
		if v, ok := a.(*pingArgs); ok {
			p.args = v
		}
	}
	return nil
}

func (p *pingActor) HandleMessage(from gen.PID, message any) error {
	if _, ok := message.(pingGo); !ok {
		return nil
	}
	p.args.wg.Add(p.args.n)
	p.args.ready <- struct{}{}
	<-p.args.start
	for i := 0; i < p.args.n; i++ {
		if err := p.Send(p.args.pong, 1); err != nil {
			panic(err)
		}
	}
	return nil
}

func runPing(node gen.Node) {
	fmt.Println("\n-- ping (local) --")
	cases := []struct {
		name string
		np   int
		n    int
	}{
		{"ping.local11", 1, 200_000},
		{"ping.localNN", stdruntime.NumCPU(), 50_000},
	}
	for _, tc := range cases {
		var wg sync.WaitGroup
		ready := make(chan struct{}, tc.np)
		start := make(chan struct{})
		pingers := make([]gen.PID, tc.np)
		for i := 0; i < tc.np; i++ {
			sink, err := node.Spawn(pingSinkFactory, gen.ProcessOptions{}, &wg)
			if err != nil {
				panic(err)
			}
			args := &pingArgs{pong: sink, n: tc.n, wg: &wg, ready: ready, start: start}
			pid, err := node.Spawn(pingActorFactory, gen.ProcessOptions{}, args)
			if err != nil {
				panic(err)
			}
			pingers[i] = pid
		}
		for _, pid := range pingers {
			if err := node.Send(pid, pingGo{}); err != nil {
				panic(err)
			}
		}
		for i := 0; i < tc.np; i++ {
			<-ready
		}
		t0 := time.Now()
		close(start)
		wg.Wait()
		elapsed := float64(time.Since(t0).Nanoseconds())
		total := tc.np * tc.n
		nsPerOp := elapsed / float64(total)
		opsPerSec := float64(total) * 1e9 / elapsed
		fmt.Printf("%-30s %10d ops  %12.1f ns/op  %12.1f ops/s\n", tc.name, total, nsPerOp, opsPerSec)
	}
}

// ---- ping (network, aligned with ergo-services/benchmarks/ping) -----------

var pingNetWG sync.WaitGroup

type netPong struct{ act.Actor }

func netPongFactory() gen.ProcessBehavior { return &netPong{} }

func (p *netPong) HandleMessage(from gen.PID, message any) error {
	pingNetWG.Done()
	return nil
}

type netSenderArgs struct {
	target gen.ProcessID
	n      int
	ready  chan<- struct{}
	start  <-chan struct{}
}

type netGo struct{}

type netSender struct {
	act.Actor
	args *netSenderArgs
}

func netSenderFactory() gen.ProcessBehavior { return &netSender{} }

func (s *netSender) Init(args ...any) error {
	for _, a := range args {
		if v, ok := a.(*netSenderArgs); ok {
			s.args = v
		}
	}
	return nil
}

func (s *netSender) HandleMessage(from gen.PID, message any) error {
	if _, ok := message.(netGo); !ok {
		return nil
	}
	s.args.ready <- struct{}{}
	<-s.args.start
	target := s.args.target
	for i := 0; i < s.args.n; i++ {
		if err := s.Send(target, 1); err != nil {
			panic(err)
		}
	}
	return nil
}

func runPingNetwork() {
	fmt.Println("\n-- ping (network) --")
	cases := []struct {
		name   string
		tag    string
		np     int
		n      int
	}{
		{"ping.network11", "11", 1, 200_000},
		{"ping.networkNN", "NN", stdruntime.NumCPU(), 50_000},
	}
	for _, tc := range cases {
		opts := gen.NodeOptions{}
		opts.Network.Cookie = "bench_cookie"
		opts.Log.DefaultLogger.Disable = true
		pingNode, err := ergo.StartNode(gen.Atom(fmt.Sprintf("netping_%s_n1@localhost", tc.tag)), opts)
		if err != nil {
			panic(err)
		}
		pongNode, err := ergo.StartNode(gen.Atom(fmt.Sprintf("netping_%s_n2@localhost", tc.tag)), opts)
		if err != nil {
			panic(err)
		}
		if _, err := pingNode.Network().GetNode(pongNode.Name()); err != nil {
			panic(err)
		}
		pongNames := make([]gen.Atom, tc.np)
		for i := 0; i < tc.np; i++ {
			name := gen.Atom(fmt.Sprintf("pong_%d", i))
			pongNames[i] = name
			if _, err := pongNode.SpawnRegister(name, netPongFactory, gen.ProcessOptions{}); err != nil {
				panic(err)
			}
		}
		pingNetWG = sync.WaitGroup{}
		pingNetWG.Add(tc.np * tc.n)
		ready := make(chan struct{}, tc.np)
		start := make(chan struct{})
		for i := 0; i < tc.np; i++ {
			args := &netSenderArgs{
				target: gen.ProcessID{Name: pongNames[i], Node: pongNode.Name()},
				n:      tc.n,
				ready:  ready,
				start:  start,
			}
			pid, err := pingNode.Spawn(netSenderFactory, gen.ProcessOptions{}, args)
			if err != nil {
				panic(err)
			}
			if err := pingNode.Send(pid, netGo{}); err != nil {
				panic(err)
			}
		}
		for i := 0; i < tc.np; i++ {
			<-ready
		}
		t0 := time.Now()
		close(start)
		pingNetWG.Wait()
		elapsed := float64(time.Since(t0).Nanoseconds())
		total := tc.np * tc.n
		nsPerOp := elapsed / float64(total)
		opsPerSec := float64(total) * 1e9 / elapsed
		fmt.Printf("%-30s %10d ops  %12.1f ns/op  %12.1f ops/s\n", tc.name, total, nsPerOp, opsPerSec)
		pingNode.StopForce()
		pongNode.StopForce()
	}
}

// ---- memory usage (aligned with ergo-services/benchmarks/memusage) ---------

type idleActor struct{ act.Actor }

func idleActorFactory() gen.ProcessBehavior { return &idleActor{} }

func (a *idleActor) HandleMessage(from gen.PID, message any) error { return nil }

func readRSSBytes() (uint64, error) {
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(os.Getpid())).Output()
	if err != nil {
		return 0, err
	}
	kb, err := strconv.ParseUint(strings.TrimSpace(string(out)), 10, 64)
	if err != nil {
		return 0, err
	}
	return kb * 1024, nil
}

func runMemUsage() {
	const procs = 10_000
	opts := gen.NodeOptions{}
	opts.Log.DefaultLogger.Disable = true
	node, err := ergo.StartNode("memusage@localhost", opts)
	if err != nil {
		panic(err)
	}
	stdruntime.GC()
	time.Sleep(100 * time.Millisecond)
	before, err := readRSSBytes()
	if err != nil {
		panic(err)
	}
	for i := 0; i < procs; i++ {
		if _, err := node.Spawn(idleActorFactory, gen.ProcessOptions{}); err != nil {
			panic(err)
		}
	}
	stdruntime.GC()
	time.Sleep(100 * time.Millisecond)
	after, err := readRSSBytes()
	if err != nil {
		panic(err)
	}
	var delta uint64
	if after > before {
		delta = after - before
	}
	perProc := float64(delta) / float64(procs)
	totalMiB := float64(after) / (1024 * 1024)
	fmt.Printf("%-30s %10d ops  %12.1f B/op  %12.2f MiB\n", "memusage.per_proc", procs, perProc, totalMiB)
	node.StopForce()
}

func main() {

	runMemUsage()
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
	runPing(node)
	runPingNetwork()
	node.StopForce()
	fmt.Println("\ndone.")
}
