defmodule ExMCP.Internal.DNSResolver do
  @moduledoc false

  @spec resolve(String.t(), non_neg_integer()) ::
          {:ok, [:inet.ip_address()]} | {:error, :dns_failed | :dns_timeout}
  def resolve(host, timeout_ms) when is_binary(host) and is_integer(timeout_ms) do
    case :inet.parse_address(String.to_charlist(host)) do
      {:ok, address} ->
        {:ok, [address]}

      {:error, :einval} ->
        resolve_hostname(host, timeout_ms)
    end
  end

  @doc false
  def resolve_direct(host) do
    hostname = String.to_charlist(host)

    case :inet.parse_address(hostname) do
      {:ok, address} ->
        {:ok, [address]}

      {:error, :einval} ->
        addresses =
          [:inet, :inet6]
          |> Enum.flat_map(fn family ->
            case :inet.getaddrs(hostname, family) do
              {:ok, found} -> found
              {:error, _} -> []
            end
          end)
          |> Enum.uniq()

        if addresses == [], do: {:error, :dns_failed}, else: {:ok, addresses}
    end
  end

  defp resolve_hostname(host, timeout_ms) do
    task = Task.async(fn -> resolve_direct(host) end)

    case Task.yield(task, timeout_ms) do
      {:ok, result} ->
        result

      {:exit, _} ->
        {:error, :dns_failed}

      nil ->
        Task.shutdown(task, :brutal_kill)
        {:error, :dns_timeout}
    end
  end
end
