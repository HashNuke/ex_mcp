defmodule ExMCP.Internal.SSE do
  @moduledoc false

  @type complete_event :: %{
          optional(:data) => String.t(),
          optional(:id) => String.t(),
          optional(:retry) => non_neg_integer(),
          optional(:event) => String.t()
        }

  @type stream_event :: %{optional(String.t()) => String.t()}

  @line_ending ~S/(?:\r\n|(?<!\r)\n|\r(?!\n|\z))/
  @event_separator Regex.compile!(@line_ending <> @line_ending)

  @spec parse_complete(String.t()) :: [complete_event()]
  def parse_complete(body) when is_binary(body) do
    body
    |> normalize_line_endings()
    |> String.split("\n\n")
    |> Enum.map(&parse_complete_block/1)
    |> Enum.reject(&(&1 == %{}))
  end

  def parse_complete(_body), do: []

  @spec parse_stream(String.t()) :: {[stream_event()], String.t()}
  def parse_stream(buffer) when is_binary(buffer) do
    {blocks, remaining} = take_complete_stream_blocks(buffer, [])

    events =
      blocks
      |> Enum.map(&parse_stream_block/1)
      |> Enum.reject(&(&1 == %{}))

    {events, remaining}
  end

  def parse_stream(_buffer), do: {[], ""}

  defp parse_complete_block(block) do
    block
    |> String.split("\n")
    |> Enum.reduce(%{}, &parse_complete_line/2)
  end

  defp parse_complete_line(line, acc) do
    cond do
      String.starts_with?(line, "data:") ->
        data = field_value(line, "data:")
        Map.update(acc, :data, data, fn existing -> existing <> "\n" <> data end)

      # The space after a field's colon is optional.
      String.starts_with?(line, "id:") ->
        Map.put(acc, :id, field_value(line, "id:"))

      String.starts_with?(line, "retry:") ->
        case Integer.parse(field_value(line, "retry:")) do
          {ms, ""} when ms >= 0 -> Map.put(acc, :retry, ms)
          _ -> acc
        end

      String.starts_with?(line, "event:") ->
        Map.put(acc, :event, field_value(line, "event:"))

      true ->
        acc
    end
  end

  defp field_value(line, name) do
    case binary_part(line, byte_size(name), byte_size(line) - byte_size(name)) do
      " " <> value -> value
      value -> value
    end
  end

  defp take_complete_stream_blocks(buffer, blocks) do
    case Regex.run(@event_separator, buffer, return: :index) do
      [{offset, separator_size}] ->
        block = binary_part(buffer, 0, offset)
        remaining_offset = offset + separator_size

        remaining =
          binary_part(buffer, remaining_offset, byte_size(buffer) - remaining_offset)

        take_complete_stream_blocks(remaining, [block | blocks])

      nil ->
        {Enum.reverse(blocks), buffer}
    end
  end

  defp parse_stream_block(block) do
    block
    |> normalize_line_endings()
    |> String.split("\n")
    |> Enum.reduce(%{}, fn line, event ->
      case parse_stream_field(line) do
        {:ok, key, value} ->
          Map.update(event, key, value, fn existing -> existing <> "\n" <> value end)

        _ignored_or_incomplete ->
          event
      end
    end)
  end

  defp parse_stream_field(":" <> _comment), do: :ignore
  defp parse_stream_field(""), do: :ignore

  defp parse_stream_field(line) do
    case String.split(line, ":", parts: 2) do
      [field, value] ->
        value =
          case value do
            " " <> rest -> rest
            _ -> value
          end

        {:ok, field, value}

      _ ->
        :incomplete
    end
  end

  defp normalize_line_endings(data) do
    data
    |> String.replace("\r\n", "\n")
    |> String.replace("\r", "\n")
  end
end
