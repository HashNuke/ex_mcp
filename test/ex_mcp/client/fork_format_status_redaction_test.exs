defmodule ExMCP.Client.ForkFormatStatusRedactionTest do
  @moduledoc """
  Fork regression: raw synthetic markers must not leak through
  `format_status/1` raw reports.

  Covers the independent-review finding that `headers_provider` closures
  capture the HTTP connection state (including OAuth activation headers) and
  leaked via `ExMCP.Transport.SSEClient.format_status/1`, plus the matching
  raw `reason`/`message`/`log` siblings for SSEClient and `ExMCP.Client`.

  Preserves the native scrubbed struct schema (`%SSEClient{}`/`%Client{}` with
  `[REDACTED]` values), upstream redaction expectations (header names stay
  visible, safe options stay visible), and the old Vxpipe guarantee (raw
  `:io_lib.format(~c"~p")` reports carry no markers).
  """

  use ExUnit.Case, async: true

  alias ExMCP.Client
  alias ExMCP.Internal.Redaction
  alias ExMCP.Transport.HTTP
  alias ExMCP.Transport.ReliabilityWrapper
  alias ExMCP.Transport.SSEClient

  @closure_marker "FORK-SYNTH-CLOSURE-7f3a"
  @bearer_marker "FORK-SYNTH-BEARER-9c2e"
  @apikey_marker "FORK-SYNTH-APIKEY-51b7"
  @oauth_marker "FORK-SYNTH-OAUTH-activation-44d1"
  @query_marker "FORK-SYNTH-QUERY-c8aa"
  @reason_marker "FORK-SYNTH-REASON-2e6f"
  @message_marker "FORK-SYNTH-MESSAGE-8b4c"
  @log_marker "FORK-SYNTH-LOG-d3e9"

  test "SSEClient redacts the headers_provider closure, state and reason/message/log" do
    provider = headers_provider(@closure_marker)

    # Documents the leak vector: the closure env carries the marker raw.
    {_name, env} = :erlang.fun_info(provider, :env)
    assert inspect(env, limit: :infinity) =~ @closure_marker

    state = %SSEClient{
      url: "https://mcp.example.com/mcp?api_key=" <> @query_marker,
      headers: [
        {"authorization", "Bearer " <> @bearer_marker},
        {"x-service-key", @apikey_marker}
      ],
      headers_provider: provider,
      ssl_opts: [key: "FORK-SYNTH-SSL"]
    }

    status = %{
      state: state,
      reason: {:error, @reason_marker},
      message: @message_marker,
      log: [@log_marker]
    }

    formatted = SSEClient.format_status(status)

    # Native scrubbed struct schema is preserved.
    assert %SSEClient{} = formatted.state
    assert formatted.state.headers_provider == Redaction.redacted()
    refute is_function(formatted.state.headers_provider)

    # Upstream expectations: header names visible, values redacted, URL scrubbed.
    assert {"authorization", "[REDACTED]"} in formatted.state.headers
    assert {"x-service-key", "[REDACTED]"} in formatted.state.headers
    refute inspect(formatted.state.url) =~ @query_marker

    # Old Vxpipe guarantee: siblings never pass through raw.
    assert formatted.reason == Redaction.redacted()
    assert formatted.message == Redaction.redacted()
    assert formatted.log == Redaction.redacted()

    raw = IO.iodata_to_binary(:io_lib.format(~c"~p", [formatted]))
    printed = inspect(formatted, limit: :infinity, printable_limit: :infinity)

    for marker <- markers() do
      refute raw =~ marker, "raw status leaked #{marker}:\n#{raw}"
      refute printed =~ marker, "inspected status leaked #{marker}:\n#{printed}"
    end
  end

  test "Client redacts wrapped provider state with OAuth activation headers" do
    http_state = %HTTP{
      base_url: "https://mcp.example.com",
      headers: [
        {"authorization", "Bearer " <> @bearer_marker},
        {"x-service-key", @apikey_marker}
      ],
      access_token: @oauth_marker,
      session_id: "FORK-SYNTH-SESSION",
      auth_config: %{client_secret: "FORK-SYNTH-CLIENT"},
      auth_provider_state: %{
        token: @oauth_marker,
        activation_headers: [{"authorization", "Bearer " <> @oauth_marker}]
      },
      security: %{auth: {:bearer, "FORK-SYNTH-SECURITY"}, trusted_origins: []}
    }

    wrapped = %ReliabilityWrapper{
      wrapped_module: HTTP,
      wrapped_state: http_state,
      circuit_breaker_pid: nil,
      health_check_pid: nil,
      config: %{}
    }

    client_state = %Client{
      transport_mod: ReliabilityWrapper,
      transport_state: wrapped,
      transport_opts: [
        transport: :http,
        url: "https://mcp.example.com/mcp?api_key=" <> @query_marker,
        protocol_mode: :prefer_modern,
        headers: [{"x-service-key", @apikey_marker}],
        auth: %{client_secret: "FORK-SYNTH-OPT-SECRET"}
      ]
    }

    status = %{
      state: client_state,
      reason: {:error, @reason_marker},
      message: @message_marker,
      log: [@log_marker]
    }

    formatted = Client.format_status(status)

    # Native scrubbed Client struct schema is preserved.
    assert %Client{} = formatted.state
    assert %ReliabilityWrapper{} = formatted.state.transport_state
    assert %HTTP{} = formatted.state.transport_state.wrapped_state

    inner = formatted.state.transport_state.wrapped_state
    assert {"authorization", "[REDACTED]"} in inner.headers
    assert inner.access_token == Redaction.redacted()
    assert inner.auth_provider_state == Redaction.redacted()

    # Upstream expectations: safe options stay visible.
    assert formatted.state.transport_opts[:protocol_mode] == :prefer_modern
    refute inspect(formatted.state.transport_opts) =~ @query_marker

    # Siblings never pass through raw.
    assert formatted.reason == Redaction.redacted()
    assert formatted.message == Redaction.redacted()
    assert formatted.log == Redaction.redacted()

    raw = IO.iodata_to_binary(:io_lib.format(~c"~p", [formatted]))
    printed = inspect(formatted, limit: :infinity, printable_limit: :infinity)

    for marker <- markers() do
      refute raw =~ marker, "raw client status leaked #{marker}:\n#{raw}"
      refute printed =~ marker, "inspected client status leaked #{marker}:\n#{printed}"
    end
  end

  test "Client allowlist scrubs endpoint/base_url and redacts last_response, DNS/admission, server_info and pending tool results" do
    dns_marker = "FORK-ALLOW-DNS-4a1c"
    admission_marker = "FORK-ALLOW-ADMIT-7d2e"
    last_response_marker = "FORK-ALLOW-LASTRESP-9f3b"
    endpoint_marker = "FORK-ALLOW-ENDPOINT-1c8a"
    userinfo_marker = "FORK-ALLOW-USERINFO-5e6d"
    server_info_marker = "FORK-ALLOW-SERVERINFO-3b7f"
    pending_marker = "FORK-ALLOW-PENDING-8a2c"
    tool_headers_marker = "FORK-ALLOW-TOOLHDR-6d9e"
    streams_marker = "FORK-ALLOW-STREAMS-2f4b"
    origin_query_marker = "FORK-ALLOW-ORIGINQ-9a1d"

    dns_resolver = fn _host -> {:ok, [{127, 0, 0, 1}]} end
    # Capture the marker in the closure env to prove the leak vector.
    dns_resolver = fn host ->
      _ = {dns_marker, host}
      dns_resolver.(host)
    end

    admission = fn _a, _b, _c, _d -> {:ok, {admission_marker, make_ref()}} end

    http_state = %HTTP{
      base_url:
        "https://#{userinfo_marker}:pass@mcp.example.com:8443/base?api_key=#{@query_marker}#frag",
      endpoint: "/tenant/#{endpoint_marker}?token=secret",
      origin: "https://mcp.example.com/cb?next=#{origin_query_marker}",
      headers: [{"authorization", "Bearer " <> @bearer_marker}],
      last_response: %{
        "result" => %{"tools" => [%{"name" => "t"}], "secret" => last_response_marker},
        "headers" => [{"x", last_response_marker}]
      },
      last_response_bytes: 123,
      timeouts: %{connect: 5_000, request: 30_000},
      protocol_version: "2025-11-25",
      protocol_era: :modern,
      dns_resolver: dns_resolver,
      submission_admission: admission,
      cleanup_permission: admission,
      transport_supervisor: self(),
      transport_ref: make_ref(),
      sse_pid: self(),
      tool_headers: %{"my_tool" => [%{"secret" => tool_headers_marker}]},
      tool_listing_generation: 2,
      tool_headers_generation: 3,
      modern_streams: %{1 => self(), "TAG-#{streams_marker}" => self()},
      use_sse: false,
      auth_completed: true,
      http_client: :httpc,
      auth_provider: SomeProvider,
      granted_scopes: ["scope-#{last_response_marker}"],
      deadline: 123_456,
      allowed_private_hosts: ["internal-#{dns_marker}.local"]
    }

    client_state = %Client{
      transport_mod: HTTP,
      transport_state: http_state,
      transport_opts: [
        transport: :http,
        url: "https://mcp.example.com/mcp?api_key=" <> @query_marker,
        protocol_mode: :prefer_modern
      ],
      server_info: %{name: server_info_marker, secret: server_info_marker},
      server_capabilities: %{tools: %{secret: server_info_marker}},
      client_info: %{name: "client-#{server_info_marker}"},
      pending_requests: %{1 => {self(), :single, "tools/call", %{"args" => pending_marker}}},
      pending_batches: %{2 => %{method: "tools/call", params: %{"q" => pending_marker}}},
      async_post_tasks: %{make_ref() => pending_marker},
      progress_requests: %{"token-#{pending_marker}" => 1},
      subscriptions: %{7 => %{result: pending_marker, pid: self()}},
      resource_subscriptions: %{desired: %{"uri-#{pending_marker}" => 1}, active: pending_marker},
      notification_listeners: %{"lis-#{pending_marker}" => %{ref: make_ref()}},
      receiver_task: %{pid: self(), payload: pending_marker},
      client_handler: {SomeHandler, %{secret: pending_marker}},
      server_request_tasks: %{self() => pending_marker},
      connection_status: :connected,
      protocol_version: "2025-11-25",
      reconnect_attempts: 1
    }

    formatted = Client.format_status(%{state: client_state, reason: {:error, @reason_marker}})

    assert %Client{} = formatted.state
    assert %HTTP{} = formatted.state.transport_state
    inner = formatted.state.transport_state

    # Native scrubbed struct schema is preserved.
    assert {"authorization", "[REDACTED]"} in inner.headers
    assert inner.last_response == Redaction.redacted()
    assert inner.last_response_bytes == 123
    assert inner.tool_headers == Redaction.redacted()
    assert inner.modern_streams == Redaction.redacted()
    assert inner.dns_resolver == Redaction.redacted()
    assert inner.submission_admission == Redaction.redacted()
    assert inner.endpoint == Redaction.redacted()
    refute inspect(inner.base_url) =~ userinfo_marker
    refute inspect(inner.base_url) =~ @query_marker
    refute inspect(inner.origin) =~ origin_query_marker

    # Allowlisted diagnostics stay visible.
    assert inner.timeouts == %{connect: 5_000, request: 30_000}
    assert inner.protocol_version == "2025-11-25"
    assert formatted.state.transport_mod == HTTP
    assert formatted.state.connection_status == :connected
    assert formatted.state.transport_opts[:protocol_mode] == :prefer_modern

    # Pending stored results and server metadata never pass through.
    assert formatted.state.server_info == Redaction.redacted()
    assert formatted.state.pending_requests == Redaction.redacted()
    assert formatted.state.pending_batches == Redaction.redacted()

    raw = IO.iodata_to_binary(:io_lib.format(~c"~p", [formatted]))
    printed = inspect(formatted, limit: :infinity, printable_limit: :infinity)

    for marker <- [
          dns_marker,
          admission_marker,
          last_response_marker,
          endpoint_marker,
          userinfo_marker,
          server_info_marker,
          pending_marker,
          tool_headers_marker,
          streams_marker,
          origin_query_marker,
          @query_marker,
          @bearer_marker,
          @reason_marker
        ] do
      refute raw =~ marker, "raw client status leaked #{marker}:\n#{raw}"
      refute printed =~ marker, "inspected client status leaked #{marker}:\n#{printed}"
    end
  end

  test "SSEClient allowlist redacts DNS/admission closures, pids, buffers and stored payloads" do
    dns_marker = "FORK-ALLOW-SSE-DNS-aa11"
    admission_marker = "FORK-ALLOW-SSE-ADMIT-bb22"
    buffer_marker = "FORK-ALLOW-SSE-BUF-cc33"
    event_marker = "FORK-ALLOW-SSE-EVENT-dd44"
    parent_marker = "FORK-ALLOW-SSE-PARENT-ee55"

    dns_resolver = fn host ->
      _ = {dns_marker, host}
      {:ok, [{127, 0, 0, 1}]}
    end

    admission = fn -> {:ok, admission_marker} end

    state = %SSEClient{
      url: "https://mcp.example.com/sse?api_key=" <> @query_marker,
      headers: [{"authorization", "Bearer " <> @bearer_marker}],
      headers_provider: fn -> {:ok, [{parent_marker, @closure_marker}]} end,
      ssl_opts: [key: "FORK-SYNTH-SSL"],
      parent: self(),
      ref: make_ref(),
      buffer: "data: #{buffer_marker}\n\n",
      retry_delay: 1_000,
      retry_count: 2,
      last_event_id: event_marker,
      connect_timeout: 5_000,
      handshake_timeout: 10_000,
      idle_timeout: 30_000,
      max_response_bytes: 1_000,
      dns_timeout_ms: 500,
      dns_resolver: dns_resolver,
      transport_supervisor: self(),
      submission_admission: admission,
      allowed_private_hosts: ["host-#{dns_marker}"],
      httpc_profile: :sse_0,
      reconnect: true
    }

    formatted = SSEClient.format_status(%{state: state, reason: {:error, @reason_marker}})

    assert %SSEClient{} = formatted.state
    assert {"authorization", "[REDACTED]"} in formatted.state.headers
    assert formatted.state.headers_provider == Redaction.redacted()
    assert formatted.state.buffer == Redaction.redacted()
    assert formatted.state.last_event_id == Redaction.redacted()
    assert formatted.state.dns_resolver == Redaction.redacted()
    assert formatted.state.submission_admission == Redaction.redacted()
    assert formatted.state.parent == Redaction.redacted()
    refute inspect(formatted.state.url) =~ @query_marker

    # Allowlisted diagnostics stay visible with native struct shape.
    assert formatted.state.retry_count == 2
    assert formatted.state.reconnect == true
    assert formatted.state.httpc_profile == :sse_0

    raw = IO.iodata_to_binary(:io_lib.format(~c"~p", [formatted]))
    printed = inspect(formatted, limit: :infinity, printable_limit: :infinity)

    for marker <- [
          dns_marker,
          admission_marker,
          buffer_marker,
          event_marker,
          parent_marker,
          @query_marker,
          @bearer_marker,
          @closure_marker,
          @reason_marker,
          "FORK-SYNTH-SSL"
        ] do
      refute raw =~ marker, "raw SSE status leaked #{marker}:\n#{raw}"
      refute printed =~ marker, "inspected SSE status leaked #{marker}:\n#{printed}"
    end
  end

  test "native Inspect privacy keeps struct/headers shape without markers" do
    http_state = %HTTP{
      base_url: "https://mcp.example.com",
      endpoint: "/mcp/v1",
      headers: [{"authorization", "Bearer " <> @bearer_marker}],
      access_token: @oauth_marker,
      last_response: %{"secret" => "FORK-NATIVE-LASTRESP"},
      dns_resolver: fn -> {:ok, "FORK-NATIVE-DNS"} end,
      submission_admission: fn -> {:ok, "FORK-NATIVE-ADMIT"} end,
      tool_headers: %{"t" => "FORK-NATIVE-TOOLHDR"},
      timeouts: %{request: 30_000},
      protocol_version: "2025-11-25"
    }

    client_state = %Client{
      transport_mod: HTTP,
      transport_state: http_state,
      transport_opts: [
        transport: :http,
        url: "https://mcp.example.com/mcp",
        protocol_mode: :prefer_modern
      ],
      server_info: %{name: "FORK-NATIVE-SERVERINFO"},
      pending_requests: %{1 => "FORK-NATIVE-PENDING"}
    }

    for inspected <- [
          inspect(Redaction.http(http_state), limit: :infinity, printable_limit: :infinity),
          inspect(Redaction.client(client_state), limit: :infinity, printable_limit: :infinity),
          inspect(
            Redaction.sse_client(%SSEClient{
              url: "https://mcp.example.com/sse",
              headers: [{"authorization", "Bearer " <> @bearer_marker}],
              buffer: "FORK-NATIVE-BUF",
              dns_resolver: fn -> "FORK-NATIVE-DNS" end
            }),
            limit: :infinity,
            printable_limit: :infinity
          )
        ] do
      for marker <- [
            @bearer_marker,
            @oauth_marker,
            "FORK-NATIVE-LASTRESP",
            "FORK-NATIVE-DNS",
            "FORK-NATIVE-ADMIT",
            "FORK-NATIVE-TOOLHDR",
            "FORK-NATIVE-SERVERINFO",
            "FORK-NATIVE-PENDING",
            "FORK-NATIVE-BUF"
          ] do
        refute inspected =~ marker, "native inspect leaked #{marker}:\n#{inspected}"
      end
    end

    scrubbed_http = Redaction.http(http_state)
    assert %HTTP{} = scrubbed_http
    assert {"authorization", "[REDACTED]"} in scrubbed_http.headers
    assert scrubbed_http.timeouts == %{request: 30_000}

    scrubbed_client = Redaction.client(client_state)
    assert %Client{} = scrubbed_client
    assert %HTTP{} = scrubbed_client.transport_state

    scrubbed_sse =
      Redaction.sse_client(%SSEClient{url: "https://mcp.example.com/sse", retry_count: 3})

    assert %SSEClient{} = scrubbed_sse
    assert scrubbed_sse.retry_count == 3
  end

  defp headers_provider(token) do
    fn -> {:ok, [{"authorization", "Bearer " <> token}]} end
  end

  defp markers do
    [
      @closure_marker,
      @bearer_marker,
      @apikey_marker,
      @oauth_marker,
      @query_marker,
      @reason_marker,
      @message_marker,
      @log_marker,
      "FORK-SYNTH-SSL",
      "FORK-SYNTH-SESSION",
      "FORK-SYNTH-CLIENT",
      "FORK-SYNTH-SECURITY",
      "FORK-SYNTH-OPT-SECRET"
    ]
  end
end
