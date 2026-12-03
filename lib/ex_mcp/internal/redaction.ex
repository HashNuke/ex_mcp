defmodule ExMCP.Internal.Redaction do
  @moduledoc false
  # What a client's state may show when it is inspected, returned by
  # :sys.get_status/1, or written to a crash report.
  #
  # Credentials do not come with a fixed name: an API key travels in a header
  # its service chose, a stdio server's secrets in environment variables of
  # any name, an OAuth provider keeps tokens in state of its own shape. So
  # this fails closed: header names stay visible but no header value does, and
  # of the client's start options only a known-safe set is shown as given.

  alias ExMCP.Transport.{HTTP, ReliabilityWrapper}
  alias ExMCP.Transport.HTTP.LegacySSE
  alias ExMCP.Transport.SSEClient

  @redacted "[REDACTED]"

  # Start options that never carry a credential.
  @safe_options [
    :transport,
    :transports,
    :url,
    :endpoint,
    :name,
    :protocol_mode,
    :protocol_version,
    :use_sse,
    :legacy_http_sse,
    :handshake_timeout,
    :era_probe_timeout,
    :establish_timeout,
    :timeout,
    :request_timeout,
    :stream_handshake_timeout,
    :stream_idle_timeout,
    :health_check_interval,
    :reconnect,
    :max_reconnect_attempts,
    :reconnect_backoff,
    :retry_policy,
    :process_group,
    :environment_policy,
    :cd,
    :max_frame_bytes,
    :max_request_bytes,
    :max_response_bytes,
    :max_stream_buffer_bytes,
    :conformance_mode,
    :era_cache_legacy_ttl,
    :reset_era_cache,
    :type
  ]

  # Keys of an HTTP `security:` map that never carry a credential.
  @safe_security_keys [:validate_origin, :allowed_origins, :trusted_origins, :cors, :origin]

  # Transport diagnostics that are safe to keep as-is in `:sys.get_status/1`
  # and crash reports. Everything else is scrubbed (URLs, header names) or
  # replaced with `[REDACTED]` (payloads, closures, pids, cached results).
  # The allowlist fails closed: a field not listed here never passes raw.
  @safe_http_keep [
    :timeouts,
    :protocol_version,
    :protocol_era,
    :retry_delay,
    :max_retry_delay,
    :max_response_bytes,
    :max_stream_buffer_bytes,
    :max_request_bytes,
    :dns_timeout_ms,
    :last_response_bytes,
    :use_sse,
    :auth_completed,
    :configured_session_ended,
    :sse_deferred_attempted,
    :tool_listing_generation,
    :tool_headers_generation,
    :http_client,
    :auth_provider
  ]

  @safe_legacy_sse_keep [
    :timeouts,
    :max_response_bytes,
    :max_stream_buffer_bytes,
    :max_request_bytes,
    :dns_timeout_ms
  ]

  @safe_sse_client_keep [
    :retry_delay,
    :retry_count,
    :connect_timeout,
    :handshake_timeout,
    :idle_timeout,
    :max_response_bytes,
    :max_buffer_bytes,
    :max_retry_delay,
    :consumer_ack_timeout,
    :dns_timeout_ms,
    :reconnect,
    :httpc_profile
  ]

  @safe_client_keep [
    :transport_mod,
    :connection_status,
    :reconnect_attempts,
    :reconnect_enabled,
    :max_reconnect_attempts,
    :reconnect_backoff,
    :health_check_interval,
    :protocol_version,
    :initialized,
    :manual_disconnect,
    :default_timeout,
    :notification_listener_generation,
    :last_activity
  ]

  @doc "The value printed in place of a secret."
  @spec redacted() :: String.t()
  def redacted, do: @redacted

  @doc "Header names with every value replaced."
  @spec headers(term()) :: term()
  def headers(headers) when is_list(headers) do
    Enum.map(headers, fn
      {name, _value} -> {name, @redacted}
      _other -> @redacted
    end)
  end

  def headers(nil), do: nil
  def headers(_other), do: @redacted

  @doc "nil stays nil; anything else is replaced."
  @spec secret(term()) :: term()
  def secret(nil), do: nil
  def secret(_value), do: @redacted

  @doc "A URL without its user info, query or fragment."
  @spec url(term()) :: term()
  def url(value) when is_binary(value) do
    case URI.parse(value) do
      %URI{scheme: scheme, host: host} = uri when is_binary(scheme) and is_binary(host) ->
        URI.to_string(%{uri | userinfo: nil, query: nil, fragment: nil})

      _not_absolute ->
        value
    end
  end

  def url(value), do: value

  @doc "A client's start options, with anything not known to be safe replaced."
  @spec options(term()) :: term()
  def options(opts) when is_list(opts) do
    Enum.map(opts, fn
      {key, value} when key in [:url, :endpoint] -> {key, url(value)}
      {key, value} when key in [:transport, :transports] -> {key, transport_spec(value)}
      {key, value} when key in @safe_options -> {key, value}
      {key, _value} when is_atom(key) -> {key, @redacted}
      other -> transport_spec(other)
    end)
  end

  def options(opts), do: secret(opts)

  defp transport_spec({transport, opts}) when is_atom(transport) and is_list(opts),
    do: {transport, options(opts)}

  defp transport_spec(specs) when is_list(specs) do
    if Keyword.keyword?(specs), do: options(specs), else: Enum.map(specs, &transport_spec/1)
  end

  defp transport_spec(transport) when is_atom(transport), do: transport
  defp transport_spec(_other), do: @redacted

  @doc "An HTTP `security:` map with its credentials replaced."
  @spec security(term()) :: term()
  def security(%{} = security) do
    Map.new(security, fn
      {key, value} when key in @safe_security_keys -> {key, value}
      {key, _value} -> {key, @redacted}
    end)
  end

  def security(security), do: secret(security)

  @doc "A transport state with its credentials replaced."
  @spec transport_state(module() | nil, term()) :: term()
  def transport_state(_transport_mod, %HTTP{} = state), do: http(state)
  def transport_state(_transport_mod, %LegacySSE{} = state), do: legacy_sse(state)
  def transport_state(_transport_mod, %SSEClient{} = state), do: sse_client(state)

  def transport_state(_transport_mod, %ReliabilityWrapper{} = state) do
    %{
      state
      | wrapped_state: transport_state(state.wrapped_module, state.wrapped_state),
        circuit_breaker_pid: secret(state.circuit_breaker_pid),
        health_check_pid: secret(state.health_check_pid),
        config: secret(state.config)
    }
  end

  # Unknown transports fail closed but keep their struct shape so the
  # scrubbed `%Client{}`/`%HTTP{}` schema from `format_status/1` is preserved.
  def transport_state(_transport_mod, state) when is_struct(state) do
    fields =
      state |> Map.from_struct() |> Map.new(fn {key, value} -> {key, secret(value)} end)

    struct!(state.__struct__, fields)
  rescue
    _failed -> secret(state)
  end

  def transport_state(_transport_mod, nil), do: nil
  def transport_state(_transport_mod, state), do: secret(state)

  @spec http(HTTP.t()) :: HTTP.t()
  def http(%HTTP{} = state) do
    fields =
      state |> Map.from_struct() |> Map.new(fn {key, value} -> {key, http_field(key, value)} end)

    struct!(HTTP, fields)
  end

  defp http_field(:headers, value), do: headers(value)
  defp http_field(:security, value), do: security(value)
  defp http_field(:base_url, value), do: url(value)
  defp http_field(:origin, value), do: url(value)
  defp http_field(:endpoint, value), do: secret(value)
  defp http_field(key, value) when key in @safe_http_keep, do: value
  defp http_field(_key, value), do: secret(value)

  @spec legacy_sse(LegacySSE.t()) :: LegacySSE.t()
  def legacy_sse(%LegacySSE{} = state) do
    fields =
      state
      |> Map.from_struct()
      |> Map.new(fn {key, value} -> {key, legacy_sse_field(key, value)} end)

    struct!(LegacySSE, fields)
  end

  defp legacy_sse_field(:headers, value), do: headers(value)
  defp legacy_sse_field(:security, value), do: security(value)
  defp legacy_sse_field(:base_url, value), do: url(value)
  defp legacy_sse_field(:sse_url, value), do: url(value)
  defp legacy_sse_field(:post_url, value), do: url(value)
  defp legacy_sse_field(key, value) when key in @safe_legacy_sse_keep, do: value
  defp legacy_sse_field(_key, value), do: secret(value)

  @spec sse_client(SSEClient.t()) :: SSEClient.t()
  def sse_client(%SSEClient{} = state) do
    fields =
      state
      |> Map.from_struct()
      |> Map.new(fn {key, value} -> {key, sse_client_field(key, value)} end)

    struct!(SSEClient, fields)
  end

  defp sse_client_field(:headers, value), do: headers(value)
  defp sse_client_field(:url, value), do: url(value)
  defp sse_client_field(key, value) when key in @safe_sse_client_keep, do: value
  defp sse_client_field(_key, value), do: secret(value)

  @doc "An `ExMCP.Client` state with its credentials replaced."
  @spec client(struct()) :: struct()
  def client(%{transport_opts: _opts, transport_state: _state} = client) do
    fields =
      client
      |> Map.from_struct()
      |> Map.new(fn
        {:transport_opts, value} ->
          {:transport_opts, options(value)}

        {:transport_state, _value} ->
          {:transport_state, transport_state(client.transport_mod, client.transport_state)}

        {key, value} when key in @safe_client_keep ->
          {key, value}

        {key, value} ->
          {key, secret(value)}
      end)

    struct!(client.__struct__, fields)
  end

  @doc """
  A GenServer `format_status/1` result with `redact` applied to its state, for
  crash reports and `:sys.get_status/1`.
  """
  @spec status(map(), (term() -> term())) :: map()
  def status(%{state: state} = status, redact), do: %{status | state: redact.(state)}
  def status(status, _redact), do: status
end
