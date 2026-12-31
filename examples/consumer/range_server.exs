# A loopback HTTP range server with a strong ETag, used by the consumer examples' remote
# route and by the library's own tests. It serves one binary and can inject deterministic faults.
defmodule Vortex.Test.RangeServer do
  @moduledoc false

  def start(bytes) do
    {:ok, listener} =
      :gen_tcp.listen(0, [
        :binary,
        active: false,
        packet: :http_bin,
        ip: {127, 0, 0, 1},
        reuseaddr: true
      ])

    {:ok, {{127, 0, 0, 1}, port}} = :inet.sockname(listener)

    {:ok, state} =
      Agent.start_link(fn ->
        %{
          bytes: bytes,
          requests: [],
          fault: nil,
          etag: ~s("fixture-v1"),
          ignore_if_match: false
        }
      end)

    pid = spawn_link(fn -> accept(listener, state) end)
    {listener, pid, state, "http://127.0.0.1:#{port}"}
  end

  def stop({listener, _pid, state, _endpoint}) do
    :gen_tcp.close(listener)
    if Process.alive?(state), do: Agent.stop(state)
    :ok
  end

  def fault({_listener, _pid, state, _endpoint}, fault),
    do: Agent.update(state, &%{&1 | fault: fault})

  def replace({_listener, _pid, state, _endpoint}, etag),
    do: Agent.update(state, &%{&1 | etag: etag})

  def replace({_listener, _pid, state, _endpoint}, etag, bytes, opts \\ []) do
    ignore = Keyword.get(opts, :ignore_if_match, false)
    Agent.update(state, &%{&1 | etag: etag, bytes: bytes, ignore_if_match: ignore})
  end

  def requests({_listener, _pid, state, _endpoint}) do
    Agent.get(state, fn data ->
      data.requests
      |> Enum.reverse()
      |> Enum.map(fn {method, path, headers, _at_ms} -> {method, path, headers} end)
    end)
  end

  def request_log({_listener, _pid, state, _endpoint}) do
    Agent.get(state, fn data ->
      data.requests
      |> Enum.reverse()
      |> Enum.map(fn {method, path, headers, at_ms} ->
        %{method: method, path: path, headers: headers, at_ms: at_ms}
      end)
    end)
  end

  def clear_requests({_listener, _pid, state, _endpoint}),
    do: Agent.update(state, &%{&1 | requests: []})

  defp accept(listener, state) do
    case :gen_tcp.accept(listener) do
      {:ok, socket} ->
        pid =
          spawn(fn ->
            receive do
              :go ->
                try do
                  serve(socket, state)
                after
                  :gen_tcp.close(socket)
                end
            end
          end)

        :ok = :gen_tcp.controlling_process(socket, pid)
        send(pid, :go)
        accept(listener, state)

      {:error, :closed} ->
        :ok
    end
  end

  defp serve(socket, state) do
    with {:ok, {:http_request, method, path, _version}} <- :gen_tcp.recv(socket, 0, 2_000),
         {:ok, headers} <- headers(socket, %{}) do
      at_ms = System.monotonic_time(:millisecond)

      {fault, etag, bytes, ignore_if_match} =
        Agent.get_and_update(state, fn data ->
          new = %{data | requests: [{method, path, headers, at_ms} | data.requests]}
          {active, rest} = next_fault(data.fault)
          {{active, data.etag, data.bytes, data.ignore_if_match}, %{new | fault: rest}}
        end)

      respond(socket, method, bytes, headers, fault, etag, ignore_if_match)
    end
  end

  defp next_fault(:drop_once), do: {:drop_once, nil}
  # Only for a range that counts from the end.
  defp next_fault({:suffix, _} = fault), do: {fault, fault}
  defp next_fault({:script, []}), do: {nil, nil}
  defp next_fault({:script, [head | tail]}), do: {head, {:script, tail}}
  defp next_fault(other), do: {other, other}

  defp headers(socket, result) do
    case :gen_tcp.recv(socket, 0, 2_000) do
      {:ok, :http_eoh} ->
        {:ok, result}

      {:ok, {:http_header, _, name, _, value}} ->
        headers(socket, Map.put(result, name |> to_string() |> String.downcase(), value))

      error ->
        error
    end
  end

  defp respond(socket, method, bytes, headers, {:suffix, fault}, etag, ignore_if_match) do
    fault = if match?("bytes=-" <> _, headers["range"]), do: fault
    respond(socket, method, bytes, headers, fault, etag, ignore_if_match)
  end

  defp respond(socket, method, bytes, headers, {:barrier, owner, tag}, etag, ignore_if_match) do
    send(owner, {tag, :arrived, self(), headers})
    :inet.setopts(socket, active: :once)

    receive do
      :release ->
        :inet.setopts(socket, active: false)
        respond(socket, method, bytes, headers, nil, etag, ignore_if_match)

      {:tcp_closed, ^socket} ->
        send(owner, {tag, :client_closed})
        :ok

      {:tcp_error, ^socket, _reason} ->
        send(owner, {tag, :client_closed})
        :ok
    after
      5_000 ->
        :ok
    end
  end

  defp respond(socket, :HEAD, _bytes, _headers, :no_head, _etag, _ignore_if_match) do
    send_response(socket, "405 Method Not Allowed", [], "")
  end

  defp respond(socket, method, bytes, headers, fault, etag, ignore_if_match) do
    expected = Map.get(headers, "if-match", etag)

    cond do
      fault == :ignore ->
        send_response(socket, "200 OK", [], bytes)

      fault == :redirect ->
        send_response(socket, "302 Found", ["Location: http://other.invalid:1/x\r\n"], "")

      fault == :server_error ->
        send_response(socket, "503 Service Unavailable", [], "")

      fault == :rate_limit ->
        send_response(socket, "429 Too Many Requests", ["Retry-After: 0\r\n"], "")

      fault == :not_implemented ->
        send_response(socket, "501 Not Implemented", [], "")

      fault == :range_not_satisfiable ->
        send_response(socket, "416 Range Not Satisfiable", [], "")

      fault == :unauthorized ->
        send_response(socket, "401 Unauthorized", [], "")

      fault == :forbidden ->
        send_response(socket, "403 Forbidden", [], "")

      not ignore_if_match and expected != etag ->
        send_response(socket, "412 Precondition Failed", [], "")

      method == :HEAD and not is_map_key(headers, "range") ->
        # What an S3 client asks before it reads.
        headers = ["ETag: #{etag}\r\n", "Last-Modified: Thu, 01 Jan 2026 00:00:00 GMT\r\n"]
        send_response(socket, "200 OK", headers, "", byte_size(bytes))

      true ->
        size = byte_size(bytes)

        {start, finish} =
          case Regex.run(~r/\Abytes=(\d*)-(\d+)\z/, headers["range"]) do
            [_, "", count] -> {max(size - String.to_integer(count), 0), size - 1}
            [_, start, finish] -> {String.to_integer(start), String.to_integer(finish)}
          end

        length = finish - start + 1
        data = binary_part(bytes, start, length)

        range_header =
          case fault do
            :wrong_range -> "Content-Range: bytes #{start + 1}-#{finish}/#{size}\r\n"
            :malformed_range -> "Content-Range: bytes invalid\r\n"
            :no_content_range -> ""
            _ -> "Content-Range: bytes #{start}-#{finish}/#{size}\r\n"
          end

        etag_header =
          if fault == :weak_etag do
            "ETag: W/#{etag}\r\n"
          else
            "ETag: #{etag}\r\n"
          end

        # An S3 client needs the date.
        date = "Last-Modified: Thu, 01 Jan 2026 00:00:00 GMT\r\n"
        resp_headers = [range_header, etag_header, date]

        case fault do
          :drop_once ->
            send_response(
              socket,
              "206 Partial Content",
              resp_headers,
              binary_part(data, 0, div(length, 2)),
              length
            )

          :wrong_length ->
            send_response(socket, "206 Partial Content", resp_headers, data, length + 1)

          _ ->
            send_response(socket, "206 Partial Content", resp_headers, data)
        end
    end
  end

  defp send_response(socket, status, headers, bytes, length \\ nil) do
    :gen_tcp.send(socket, [
      "HTTP/1.1 ",
      status,
      "\r\nContent-Length: ",
      Integer.to_string(length || byte_size(bytes)),
      "\r\nConnection: close\r\n",
      headers,
      "\r\n",
      bytes
    ])
  end
end
