# Native Elixir/OTP benchmark harness aligned with bench/main.zig and
# bench/compare/go/main.go.
#
# Run via bench/compare/run.sh (uses a clean env so asdf paths are used).

defmodule OtpzBench.Sink do
  use GenServer

  @impl true
  def init(_), do: {:ok, 0}

  @impl true
  def handle_cast(:noop, n), do: {:noreply, n + 1}

  @impl true
  def handle_call(:count, _from, n), do: {:reply, n, n}
end

defmodule OtpzBench.Idle do
  use GenServer

  @impl true
  def init(_), do: {:ok, nil}
end

defmodule OtpzBench do
  @warmup_ns 25_000_000
  @measure_ns 200_000_000
  @max_iters 100_000_000

  def run do
    IO.puts("-- memusage --")
    memusage()
    IO.puts("\n-- codec --")
    codec()
    IO.puts("\n-- runtime --")
    runtime()
    ping_network()
    IO.puts("\ndone.")
  end

  # ---- codec ----------------------------------------------------------------

  defp codec do
    for {suffix, value} <- [
          {"string", "Ergo Framework"},
          {"string_16", :binary.copy("x", 16)},
          {"string_64", :binary.copy("x", 64)},
          {"string_1k", :binary.copy("x", 1024)},
          {"string_32k", :binary.copy("x", 32_768)}
        ] do
      bench("codec.encode." <> suffix, 1, fn -> :erlang.term_to_binary(value) end)
      bin = :erlang.term_to_binary(value)
      bench("codec.decode." <> suffix, 1, fn -> :erlang.binary_to_term(bin) end)
    end

    int = -42
    bench("codec.encode.int", 1, fn -> :erlang.term_to_binary(int) end)
    int_bin = :erlang.term_to_binary(int)
    bench("codec.decode.int", 1, fn -> :erlang.binary_to_term(int_bin) end)

    pid = self()
    bench("codec.encode.pid", 1, fn -> :erlang.term_to_binary(pid) end)
    pid_bin = :erlang.term_to_binary(pid)
    bench("codec.decode.pid", 1, fn -> :erlang.binary_to_term(pid_bin) end)

    slice = [12_345, -67_890, 12_345, -67_890]
    bench("codec.encode.slice", 1, fn -> :erlang.term_to_binary(slice) end)
    slice_bin = :erlang.term_to_binary(slice)
    bench("codec.decode.slice", 1, fn -> :erlang.binary_to_term(slice_bin) end)

    worker = %{name: "worker", pid: pid, n: 7, flag: true, ratio: 0.25}
    bench("codec.encode.struct", 1, fn -> :erlang.term_to_binary(worker) end)
    worker_bin = :erlang.term_to_binary(worker)
    bench("codec.decode.struct", 1, fn -> :erlang.binary_to_term(worker_bin) end)

    bench("codec.roundtrip.struct", 1, fn ->
      :erlang.binary_to_term(:erlang.term_to_binary(worker))
    end)

    workers =
      for i <- 0..7 do
        %{name: "worker", pid: pid, n: i, flag: rem(i, 2) == 0, ratio: 0.5}
      end

    bench("codec.encode.slice_struct", 1, fn -> :erlang.term_to_binary(workers) end)
    workers_bin = :erlang.term_to_binary(workers)
    bench("codec.decode.slice_struct", 1, fn -> :erlang.binary_to_term(workers_bin) end)

    process_id = %{node: "demo@127.0.0.1", name: "example"}
    bench("codec.encode.process_id", 1, fn -> :erlang.term_to_binary(process_id) end)
    process_id_bin = :erlang.term_to_binary(process_id)
    bench("codec.decode.process_id", 1, fn -> :erlang.binary_to_term(process_id_bin) end)

    complex = %{
      name: "test",
      id: 123,
      tags: ["tag1", "tag2"],
      metadata: [%{key: "key1", value: "value1"}, %{key: "key2", value: "value2"}],
      pid: pid,
      process_id: %{node: "node1", name: "process1"}
    }
    bench("codec.encode.complex_struct", 1, fn -> :erlang.term_to_binary(complex) end)
    complex_bin = :erlang.term_to_binary(complex)
    bench("codec.decode.complex_struct", 1, fn -> :erlang.binary_to_term(complex_bin) end)

    inner = %{
      name: "complex_value",
      id: 789,
      tags: ["tag1"],
      metadata: [%{key: "key1", value: "value1"}],
      pid: pid,
      process_id: %{node: "nested_node", name: "nested_process"}
    }
    nested = %{
      name: "nested_test",
      id: 456,
      complex: inner,
      complex_map: [%{key: "complex1", value: inner}, %{key: "complex2", value: inner}],
      nested_map: [%{key: "key1", value: "value1"}, %{key: "key2", value: "value2"}]
    }
    bench("codec.encode.nested_struct", 1, fn -> :erlang.term_to_binary(nested) end)
    nested_bin = :erlang.term_to_binary(nested)
    bench("codec.decode.nested_struct", 1, fn -> :erlang.binary_to_term(nested_bin) end)

    map_entries = [
      %{key: "key1", value: %{name: "value1", id: 1}},
      %{key: "key2", value: %{name: "value2", id: 2}}
    ]
    bench("codec.encode.map", 1, fn -> :erlang.term_to_binary(map_entries) end)
    map_bin = :erlang.term_to_binary(map_entries)
    bench("codec.decode.map", 1, fn -> :erlang.binary_to_term(map_bin) end)
  end

  # ---- runtime --------------------------------------------------------------

  defp runtime do
    {:ok, sink} = GenServer.start(OtpzBench.Sink, 0, name: :bench_sink)

    bench("runtime.cast", 128, fn ->
      cast_batch(sink, 128)
      GenServer.call(sink, :count)
    end)

    bench("runtime.call", 1, fn -> GenServer.call(sink, :count) end)
    bench("runtime.call_named", 1, fn -> GenServer.call(:bench_sink, :count) end)

    bench("runtime.spawn+stop", 1, fn ->
      {:ok, pid} = GenServer.start(OtpzBench.Sink, 0)
      GenServer.stop(pid)
    end)

    GenServer.stop(sink)
    IO.puts("")
    ping()
  end

  defp cast_batch(_pid, 0), do: :ok

  defp cast_batch(pid, n) do
    GenServer.cast(pid, :noop)
    cast_batch(pid, n - 1)
  end

  # ---- ping (local, aligned with otpz bench-ping --quick) ------------------

  defp ping do
    IO.puts("-- ping (local) --")
    cases = [
      {"ping.local11", 1, 200_000},
      {"ping.localNN", System.schedulers_online(), 50_000}
    ]

    for {name, np, n} <- cases do
      parent = self()

      pingers =
        for _ <- 1..np do
          pong = spawn(fn -> ping_pong(n, parent) end)
          spawn(fn -> ping_sender(pong, n) end)
        end

      t0 = System.monotonic_time(:nanosecond)
      for p <- pingers, do: send(p, :go)
      for _ <- 1..np do
        receive do
          {:ping_done, _} -> :ok
        end
      end

      elapsed = max(System.monotonic_time(:nanosecond) - t0, 1)
      total = np * n
      ns_per_op = elapsed / total
      ops_per_sec = total * 1_000_000_000 / elapsed

      IO.puts(
        String.pad_trailing(name, 30) <>
          " " <>
          String.pad_leading(Integer.to_string(total), 10) <>
          " ops  " <>
          String.pad_leading(:erlang.float_to_binary(ns_per_op, decimals: 1), 12) <>
          " ns/op  " <>
          String.pad_leading(:erlang.float_to_binary(ops_per_sec, decimals: 1), 12) <>
          " ops/s"
      )
    end
  end

  defp ping_pong(0, parent), do: send(parent, {:ping_done, self()})

  defp ping_pong(n, parent) do
    receive do
      :ping -> ping_pong(n - 1, parent)
    end
  end

  defp ping_sender(pong, n) do
    receive do
      :go -> ping_send(pong, n)
    end
  end

  defp ping_send(_pong, 0), do: :ok

  defp ping_send(pong, n) do
    send(pong, :ping)
    ping_send(pong, n - 1)
  end

  # ---- ping (network, aligned with otpz bench-ping --network*) -------------

  defp ensure_distributed do
    unless Node.alive?() do
      case Node.start(:"otpz_bench_ping@127.0.0.1", :longnames) do
        {:ok, _} -> :ok
        {:error, {:already_started, _}} -> :ok
        {:error, reason} -> raise "cannot start distribution: #{inspect(reason)}"
      end
    end
  end

  defp ping_network do
    IO.puts("\n-- ping (network) --")
    ensure_distributed()
    cookie = :erlang.get_cookie() |> Atom.to_string()
    main_node = Node.self()
    Process.register(self(), :otpz_bench_main)
    peer_name = :"otpz_bench_pong@127.0.0.1"
    elixir = System.find_executable("elixir") || raise "elixir not found"
    peer_script = Path.join(__DIR__, "pong_peer.exs")

    port =
      Port.open({:spawn_executable, elixir}, [
        :binary,
        :exit_status,
        :stderr_to_stdout,
        args: [
          "--cookie",
          cookie,
          "--name",
          "otpz_bench_pong@127.0.0.1",
          peer_script,
          Atom.to_string(main_node)
        ]
      ])

    receive do
      {:pong_peer_ready, ^peer_name} -> :ok
    after
      15_000 -> raise "pong peer did not start"
    end

    true = Node.connect(peer_name)

    cases = [
      {"ping.network11", 1, 200_000},
      {"ping.networkNN", System.schedulers_online(), 50_000}
    ]

    for {name, np, n} <- cases do
      total = np * n
      send({:pong, peer_name}, {:arm, total, self()})

      receive do
        {:pong_armed, _} -> :ok
      after
        5_000 -> raise "network ping arm timeout"
      end

      senders =
        for _ <- 1..np do
          spawn(fn ->
            receive do
              :go -> ping_send({:pong, peer_name}, n)
            end
          end)
        end

      t0 = System.monotonic_time(:nanosecond)
      for s <- senders, do: send(s, :go)

      receive do
        {:pong_done, ^total} -> :ok
      after
        120_000 -> raise "network ping timeout"
      end

      elapsed = max(System.monotonic_time(:nanosecond) - t0, 1)
      ns_per_op = elapsed / total
      ops_per_sec = total * 1_000_000_000 / elapsed

      IO.puts(
        String.pad_trailing(name, 30) <>
          " " <>
          String.pad_leading(Integer.to_string(total), 10) <>
          " ops  " <>
          String.pad_leading(:erlang.float_to_binary(ns_per_op, decimals: 1), 12) <>
          " ns/op  " <>
          String.pad_leading(:erlang.float_to_binary(ops_per_sec, decimals: 1), 12) <>
          " ops/s"
      )
    end

    send({:pong, peer_name}, :stop)

    receive do
      {^port, {:exit_status, _}} -> :ok
    after
      5_000 -> Port.close(port)
    end
  end

  defp ping_send(_target, 0), do: :ok

  defp ping_send(target, n) do
    send(target, :ping)
    ping_send(target, n - 1)
  end

  # ---- memory usage (aligned with ergo-services/benchmarks/memusage) --------

  defp memusage do
    procs = 10_000
    :erlang.garbage_collect()
    Process.sleep(100)
    before = rss_bytes()

    pids =
      for _ <- 1..procs do
        {:ok, pid} = GenServer.start(OtpzBench.Idle, nil)
        pid
      end

    :erlang.garbage_collect()
    Process.sleep(100)
    after_rss = rss_bytes()
    delta = max(after_rss - before, 0)
    per_proc = delta / procs
    total_mib = after_rss / 1_048_576

    IO.puts(
      String.pad_trailing("memusage.per_proc", 30) <>
        " " <>
        String.pad_leading(Integer.to_string(procs), 10) <>
        " ops  " <>
        String.pad_leading(:erlang.float_to_binary(per_proc, decimals: 1), 12) <>
        " B/op  " <>
        String.pad_leading(:erlang.float_to_binary(total_mib, decimals: 2), 12) <>
        " MiB"
    )

    Enum.each(pids, &GenServer.stop/1)
  end

  defp rss_bytes do
    {out, 0} = System.cmd("ps", ["-o", "rss=", "-p", System.pid()])
    String.to_integer(String.trim(out)) * 1024
  end

  # ---- harness -------------------------------------------------------------

  defp bench(name, ops_per_iter, fun) do
    bench(name, ops_per_iter, @max_iters, fun)
  end

  defp bench(name, ops_per_iter, max_iters, fun) do
    _ = loop(fun, @warmup_ns, 1_000_000)
    {elapsed, iters} = loop(fun, @measure_ns, max_iters)
    elapsed = max(elapsed, 1)
    total_ops = iters * ops_per_iter
    ns_per_op = elapsed / total_ops
    ops_per_sec = total_ops * 1_000_000_000 / elapsed

    IO.puts(
      String.pad_trailing(name, 30) <>
        " " <>
        String.pad_leading(Integer.to_string(total_ops), 10) <>
        " ops  " <>
        String.pad_leading(:erlang.float_to_binary(ns_per_op, decimals: 1), 12) <>
        " ns/op  " <>
        String.pad_leading(:erlang.float_to_binary(ops_per_sec, decimals: 1), 12) <>
        " ops/s"
    )
  end

  defp loop(fun, limit_ns, max_iters) do
    start = System.monotonic_time(:nanosecond)
    loop(fun, start, limit_ns, max_iters, 0)
  end

  defp loop(fun, start, limit_ns, max_iters, iters) do
    fun.()
    iters = iters + 1

    cond do
      iters >= max_iters ->
        {System.monotonic_time(:nanosecond) - start, iters}

      iters >= 64 and rem(iters, 64) == 0 ->
        elapsed = System.monotonic_time(:nanosecond) - start

        if elapsed >= limit_ns do
          {elapsed, iters}
        else
          loop(fun, start, limit_ns, max_iters, iters)
        end

      true ->
        loop(fun, start, limit_ns, max_iters, iters)
    end
  end
end

OtpzBench.run()
