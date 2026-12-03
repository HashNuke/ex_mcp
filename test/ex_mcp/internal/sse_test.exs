defmodule ExMCP.Internal.SSETest do
  use ExUnit.Case, async: true

  alias ExMCP.Internal.SSE

  describe "parse_complete/1" do
    test "parses CRLF-framed events and ignores comment keepalives" do
      body = ":\r\n\r\ndata: {\"ok\":true}\r\n\r\n"

      assert SSE.parse_complete(body) == [%{data: ~s({"ok":true})}]
    end

    test "parses complete SSE response bodies into atom-keyed events" do
      body = """
      event: message
      id: 1
      retry: 3000
      : ignored
      data: {"jsonrpc":"2.0"}

      """

      assert SSE.parse_complete(body) == [
               %{
                 event: "message",
                 id: "1",
                 retry: 3000,
                 data: ~s({"jsonrpc":"2.0"})
               }
             ]
    end

    test "preserves POST response data concatenation behavior" do
      body = """
      data: {"a":
      data: 1}

      """

      assert SSE.parse_complete(body) == [%{data: ~s({"a":\n1})}]
    end

    test "ignores empty and malformed complete blocks" do
      assert SSE.parse_complete("\n\n: comment\n\nnot-a-field\n\n") == []
      assert SSE.parse_complete(nil) == []
    end

    test "ignores negative and partially parsed retry values" do
      assert SSE.parse_complete("retry: -1\ndata: one\n\n") == [%{data: "one"}]
      assert SSE.parse_complete("retry: 999junk\ndata: two\n\n") == [%{data: "two"}]
    end

    test "the space after a field's colon is optional" do
      assert SSE.parse_complete("id:e1\nretry:250\nevent:message\ndata:x\n\n") ==
               [%{id: "e1", retry: 250, event: "message", data: "x"}]

      assert SSE.parse_complete("id:  two spaces\n\n") == [%{id: " two spaces"}]
    end

    test "preserves newlines between data fields including empty lines" do
      assert SSE.parse_complete("data: hello\ndata: world\n\n") == [%{data: "hello\nworld"}]
      assert SSE.parse_complete("data:\ndata:\n\n") == [%{data: "\n"}]
      assert SSE.parse_complete("data:\ndata: hello\n\n") == [%{data: "\nhello"}]
    end

    test "preserves all bytes after one optional ASCII space" do
      assert SSE.parse_complete("data:  hello\n\n") == [%{data: " hello"}]
      assert SSE.parse_complete("data:\thello\n\n") == [%{data: "\thello"}]
      assert SSE.parse_complete("data: data: hello\n\n") == [%{data: "data: hello"}]
    end
  end

  describe "parse_stream/1" do
    test "parses CRLF chunks and discards comment keepalives" do
      body = ":\r\n\r\ndata: {\"ok\":true}\r\n\r\n"

      assert SSE.parse_stream(body) == {[%{"data" => ~s({"ok":true})}], ""}
    end

    test "parses complete streaming events into string-keyed events" do
      body = "event: update\nid: 1\nretry: 5000\ndata: hello\n\n"

      assert SSE.parse_stream(body) ==
               {[
                  %{
                    "event" => "update",
                    "id" => "1",
                    "retry" => "5000",
                    "data" => "hello"
                  }
                ], ""}
    end

    test "preserves streaming repeated field newline behavior" do
      body = "data: hello\ndata: world\n\n"

      assert SSE.parse_stream(body) == {[%{"data" => "hello\nworld"}], ""}
    end

    test "returns partial event text as remaining buffer" do
      assert {[], "data: hello"} = SSE.parse_stream("data: hello")
    end

    test "returns incomplete line text as remaining buffer" do
      assert {[], "partial"} = SSE.parse_stream("partial")
    end

    test "preserves an event across every possible TCP chunk boundary" do
      event =
        "event: message\r\nid: evt-1\r\n" <>
          "data: {\"jsonrpc\":\"2.0\",\"result\":{\"value\":\"private\"}}\r\n\r\n"

      expected = [
        %{
          "event" => "message",
          "id" => "evt-1",
          "data" => ~s({"jsonrpc":"2.0","result":{"value":"private"}})
        }
      ]

      for offset <- 1..(byte_size(event) - 1) do
        first = binary_part(event, 0, offset)
        second = binary_part(event, offset, byte_size(event) - offset)

        assert {[], buffered} = SSE.parse_stream(first)
        assert {^expected, ""} = SSE.parse_stream(buffered <> second)
      end
    end

    test "ignores comments" do
      assert SSE.parse_stream(": keep-alive\n\n") == {[], ""}
    end

    test "preserves all bytes after one optional ASCII space" do
      assert SSE.parse_stream("data:  hello\n\n") == {[%{"data" => " hello"}], ""}
      assert SSE.parse_stream("data:\thello\n\n") == {[%{"data" => "\thello"}], ""}
      assert SSE.parse_stream("data: data: hello\n\n") == {[%{"data" => "data: hello"}], ""}
    end

    test "preserves newlines including empty data lines" do
      assert SSE.parse_stream("data:\ndata:\n\n") == {[%{"data" => "\n"}], ""}
      assert SSE.parse_stream("data:\ndata: hello\n\n") == {[%{"data" => "\nhello"}], ""}
    end
  end
end
