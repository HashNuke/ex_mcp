defmodule ExMCP.Client.PostStreamBudgetTest do
  @moduledoc """
  Regression tests for legacy POST SSE (`http_post_stream_message`) response
  accounting.

  `ExMCP.Transport.HTTP.PostStream` retains final responses in the POST body
  (charged later via `async_post_result`) and only delivers `method` events
  (progress / server requests) through `{:http_post_stream_message, task, ref,
  raw_json}`. Those delivered events must be charged to the task-owned request
  before dispatch, without double-counting retained finals. Overflow must fail
  the owning request and still ack the stream task so it does not block.
  """

  use ExUnit.Case, async: true

  alias ExMCP.Client
  alias ExMCP.Client.ResponseBudget

  defp client_state(overrides) do
    struct!(
      %Client{
        pending_requests: %{},
        pending_batches: %{},
        cancelled_requests: MapSet.new(),
        async_post_tasks: %{},
        protocol_version: "2025-11-25",
        transport_opts: [],
        client_handler: :none
      },
      overrides
    )
  end

  defp progress_raw(token) do
    Jason.encode!(%{
      "jsonrpc" => "2.0",
      "method" => "notifications/progress",
      "params" => %{"progressToken" => token, "progress" => 1}
    })
  end

  # A fake POST stream task: forwards acks to the test so overflow-retire
  # (which kills the task pid) never kills the test itself.
  defp post_task(parent) do
    start_supervised!(Supervisor.child_spec({Task, fn -> ack_loop(parent) end}, id: make_ref()))
  end

  defp ack_loop(parent) do
    receive do
      {:http_post_stream_ack, ref} ->
        send(parent, {:acked, ref})
        ack_loop(parent)
    end
  end

  test "charges each POST stream event to its task-owned request" do
    parent = self()
    task = post_task(parent)
    ref = make_ref()
    task_ref = make_ref()
    reply_tag = make_ref()
    raw = progress_raw("alpha")
    bytes = byte_size(raw)

    budgets = ResponseBudget.track(ResponseBudget.new(), 42, request("alpha"), bytes + 100)

    state =
      client_state(
        pending_requests: %{42 => {{self(), reply_tag}, :single, "tools/call"}},
        progress_requests: %{"alpha" => 42},
        response_budgets: budgets,
        async_post_tasks: %{task_ref => {task, 42}}
      )

    assert {:noreply, new_state} =
             Client.handle_info({:http_post_stream_message, task, ref, raw}, state)

    assert_receive {:acked, ^ref}
    # No overflow: caller is not failed.
    refute_receive {^reply_tag, _}, 50
    assert Map.has_key?(new_state.pending_requests, 42)

    # Budget was charged exactly once for this event.
    assert %{remaining: remaining} = new_state.response_budgets.requests[42]
    assert remaining == 100
  end

  test "overflow cancels the owning request and still acks to unblock the stream" do
    parent = self()
    task = post_task(parent)
    ref = make_ref()
    task_ref = make_ref()
    reply_tag = make_ref()
    raw = progress_raw("alpha")
    bytes = byte_size(raw)

    # Only room for a single event.
    budgets = ResponseBudget.track(ResponseBudget.new(), 42, request("alpha"), bytes)

    state =
      client_state(
        pending_requests: %{42 => {{self(), reply_tag}, :single, "tools/call"}},
        progress_requests: %{"alpha" => 42},
        response_budgets: budgets,
        async_post_tasks: %{task_ref => {task, 42}}
      )

    assert {:noreply, after_first} =
             Client.handle_info({:http_post_stream_message, task, ref, raw}, state)

    assert_receive {:acked, ^ref}
    assert Map.has_key?(after_first.pending_requests, 42)

    ref2 = make_ref()
    monitor = Process.monitor(task)

    assert {:noreply, after_second} =
             Client.handle_info({:http_post_stream_message, task, ref2, raw}, after_first)

    # Unblocked even on overflow.
    assert_receive {:acked, ^ref2}

    # Cancelled with an unambiguous oversize error and removed.
    assert_receive {^reply_tag,
                    {:error, %ExMCP.Error.TransportError{reason: :response_too_large}}}

    refute Map.has_key?(after_second.pending_requests, 42)
    refute ResponseBudget.tracked?(after_second.response_budgets, 42)
    # The real owning worker is stopped so it cannot retry retired work.
    assert_receive {:DOWN, ^monitor, :process, ^task, :killed}
    assert after_second.async_post_tasks == %{}
  end

  test "does not double count retained final responses" do
    parent = self()
    task = post_task(parent)
    ref = make_ref()
    task_ref = make_ref()
    reply_tag = make_ref()

    final_raw =
      Jason.encode!(%{"jsonrpc" => "2.0", "id" => 42, "result" => %{"ok" => true}})

    budgets = ResponseBudget.track(ResponseBudget.new(), 42, request("alpha"), 1_000)

    state =
      client_state(
        pending_requests: %{42 => {{self(), reply_tag}, :single, "tools/call"}},
        response_budgets: budgets,
        async_post_tasks: %{task_ref => {task, 42}}
      )

    assert {:noreply, new_state} =
             Client.handle_info({:http_post_stream_message, task, ref, final_raw}, state)

    assert_receive {:acked, ^ref}

    # Final responses stay in the POST body and are charged once via
    # async_post_result; the stream copy must not consume the budget.
    assert %{remaining: 1_000} = new_state.response_budgets.requests[42]
  end

  test "preserves nil-id sentinels (notification POSTs)" do
    parent = self()
    task = post_task(parent)
    ref = make_ref()
    task_ref = make_ref()

    raw = progress_raw("alpha")

    state =
      client_state(
        pending_requests: %{},
        progress_requests: %{},
        response_budgets: ResponseBudget.new(),
        async_post_tasks: %{task_ref => {task, nil}}
      )

    assert {:noreply, new_state} =
             Client.handle_info({:http_post_stream_message, task, ref, raw}, state)

    assert_receive {:acked, ^ref}
    assert new_state.pending_requests == %{}
  end

  test "unknown and retired tasks ack without charging any request" do
    parent = self()
    task = post_task(parent)
    ref = make_ref()
    reply_tag = make_ref()
    raw = progress_raw("alpha")
    bytes = byte_size(raw)

    budgets = ResponseBudget.track(ResponseBudget.new(), 42, request("alpha"), bytes + 100)

    # Unknown: sender was never registered (e.g. a late message from a
    # connection this client no longer has).
    state =
      client_state(
        pending_requests: %{42 => {{self(), reply_tag}, :single, "tools/call"}},
        progress_requests: %{"alpha" => 42},
        response_budgets: budgets,
        async_post_tasks: %{}
      )

    assert {:noreply, new_state} =
             Client.handle_info({:http_post_stream_message, task, ref, raw}, state)

    assert_receive {:acked, ^ref}
    refute_receive {^reply_tag, _}, 50
    assert Map.has_key?(new_state.pending_requests, 42)
    assert %{remaining: remaining} = new_state.response_budgets.requests[42]
    assert remaining == bytes + 100

    # Retired: the task finished and its registration was dropped; a late
    # duplicate must not charge the (possibly reused) request id.
    retired_task = post_task(parent)
    retired_ref = make_ref()

    retired_state =
      client_state(
        pending_requests: %{},
        progress_requests: %{},
        response_budgets: ResponseBudget.new(),
        async_post_tasks: %{}
      )

    assert {:noreply, ^retired_state} =
             Client.handle_info(
               {:http_post_stream_message, retired_task, retired_ref, raw},
               retired_state
             )

    assert_receive {:acked, ^retired_ref}

    late_reply = Jason.encode!(%{"jsonrpc" => "2.0", "id" => 42, "result" => %{}})

    assert {:noreply, ^state} =
             Client.handle_info(
               {:http_post_stream_message, retired_task, retired_ref, late_reply},
               state
             )

    assert_receive {:acked, ^retired_ref}
    refute_received {^reply_tag, _}
  end

  test "retained final is charged exactly once via async_post_result" do
    parent = self()
    task = post_task(parent)
    ref = make_ref()
    task_ref = make_ref()
    reply_tag = make_ref()

    final_raw =
      Jason.encode!(%{"jsonrpc" => "2.0", "id" => 42, "result" => %{"ok" => true}})

    final_bytes = byte_size(final_raw)

    # Budget fits the retained POST body exactly: if the stream copy had
    # charged, the later async_post_result charge would overflow.
    budgets = ResponseBudget.track(ResponseBudget.new(), 42, request("alpha"), final_bytes)

    state =
      client_state(
        pending_requests: %{42 => {{self(), reply_tag}, :single, "tools/call"}},
        response_budgets: budgets,
        async_post_tasks: %{task_ref => {task, 42}}
      )

    assert {:noreply, after_stream} =
             Client.handle_info({:http_post_stream_message, task, ref, final_raw}, state)

    assert_receive {:acked, ^ref}
    assert %{remaining: ^final_bytes} = after_stream.response_budgets.requests[42]

    meta = %{
      request_id: 42,
      response_bytes: final_bytes,
      task_ref: task_ref,
      state_changes: %{}
    }

    assert {:noreply, after_post} =
             Client.handle_info({:async_post_result, {:ok, %{}, final_raw}, meta}, after_stream)

    assert_receive {^reply_tag, {:ok, %{"ok" => true}}}
    refute Map.has_key?(after_post.pending_requests, 42)
    refute ResponseBudget.tracked?(after_post.response_budgets, 42)
  end

  defp request(token) do
    %{
      "jsonrpc" => "2.0",
      "id" => System.unique_integer([:positive]),
      "method" => "tools/call",
      "params" => %{"_meta" => %{"progressToken" => token}}
    }
  end
end
