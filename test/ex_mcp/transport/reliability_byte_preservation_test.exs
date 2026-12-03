defmodule ExMCP.Transport.ReliabilityBytePreservationTest do
  use ExUnit.Case, async: true

  alias ExMCP.Client.ConnectionManager
  alias ExMCP.Transport.{HTTP, ReliabilityWrapper, StreamMessage}
  alias ExMCP.Transport.HTTP.LegacySSE

  test "a wrapped HTTP receiver forwards original bytes with and without a circuit breaker" do
    payload = %{"jsonrpc" => "2.0", "id" => 1, "result" => %{}}
    transport = %HTTP{last_response: payload, last_response_bytes: 123, use_sse: false}
    parent = self()

    for opts <- [[], [circuit_breaker: [failure_threshold: 2]]] do
      {:ok, wrapper} = ReliabilityWrapper.wrap(HTTP, transport, opts)

      try do
        assert {:ok, ^payload, _} = ReliabilityWrapper.receive_message(wrapper)

        receiver =
          Task.async(fn ->
            ConnectionManager.receive_loop(parent, ReliabilityWrapper, wrapper)
          end)

        assert_receive {:transport_message, ^payload, 123}, 1_000
        Task.shutdown(receiver, :brutal_kill)
      after
        ReliabilityWrapper.close(wrapper)
      end
    end
  end

  test "legacy SSE exposes plain messages publicly and original bytes to its receiver" do
    data = ~s({ "jsonrpc": "2.0", "id": 1, "result": {} })
    payload = Jason.decode!(data)
    bytes = byte_size(data)
    event = %{type: "message", data: data}

    stream =
      start_supervised!(
        {Task,
         fn ->
           for _ <- 1..2 do
             receive do
               {:change_parent, receiver} -> send(receiver, {:sse_event, self(), event})
             end
           end
         end}
      )

    state = %LegacySSE{sse_pid: stream}

    assert {:ok, ^payload, _} = LegacySSE.receive_message(state)

    assert {:ok, %StreamMessage{payload: ^payload, response_bytes: ^bytes}, _} =
             LegacySSE.receive_stream_message(state)
  end
end
