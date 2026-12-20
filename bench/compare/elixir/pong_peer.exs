# Peer node for the network ping benchmark (started by bench.exs).
[main_node_str] = System.argv()
main_node = String.to_atom(main_node_str)
Process.register(self(), :pong)
send({:otpz_bench_main, main_node}, {:pong_peer_ready, Node.self()})

loop = fn loop, count, expected, main_pid ->
  receive do
    {:arm, exp, main} ->
      send(main, {:pong_armed, self()})
      loop.(loop, 0, exp, main)

    :ping ->
      c = count + 1
      if c == expected, do: send(main_pid, {:pong_done, c})
      loop.(loop, c, expected, main_pid)

    :stop ->
      System.halt(0)
  end
end

loop.(loop, 0, 0, self())
