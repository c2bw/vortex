defmodule Vortex.Test.S3Server do
  @moduledoc false
  # A small S3 server on 127.0.0.1 that keeps objects in memory. It answers what the client
  # needs for reading, single and multipart uploads, and lets a test decide about any request.

  @doc """
  Starts a server. `fault` gets every request as a map with `:method`, `:key`, `:query`, `:headers`
  and `:size`, and returns `nil`, `{:wait, milliseconds}`, `{:reply, status, headers}` or `{:stall, status}`, which
  never sends the body it announces.
  """
  def start(fault \\ fn _request -> nil end) do
    options = [:binary, active: false, packet: :http_bin, ip: {127, 0, 0, 1}, backlog: 256]
    {:ok, listener} = :gen_tcp.listen(0, options)
    {:ok, port} = :inet.port(listener)

    {:ok, state} =
      Agent.start_link(fn ->
        %{objects: %{}, uploads: %{}, log: [], active: %{}, most: %{}, held: 0, fault: fault}
      end)

    spawn_link(fn -> accept(listener, state) end)
    %{listener: listener, state: state, endpoint: "http://127.0.0.1:#{port}"}
  end

  def stop(server), do: :gen_tcp.close(server.listener)

  def client(server, opts \\ []) do
    Vortex.Storage.new!(
      [
        backend: :s3,
        endpoint: server.endpoint,
        bucket: "b",
        region: "us-east-1",
        credentials: {"test", "test"},
        allow_http: true
      ] ++ opts
    )
  end

  def fault(server, fault), do: Agent.update(server.state, &%{&1 | fault: fault})
  def objects(server), do: Agent.get(server.state, & &1.objects)
  def uploads(server), do: Agent.get(server.state, & &1.uploads)
  def put(server, key, body), do: Agent.update(server.state, &store(&1, key, body, %{}))
  def log(server), do: Agent.get(server.state, &Enum.reverse(&1.log))

  @doc "The most requests of a kind (`:put`, `:part`, `:get`, ...) and bytes sent to it at once."
  def most(server), do: Agent.get(server.state, & &1.most)

  def reset(server), do: Agent.update(server.state, &%{&1 | log: [], most: %{}})

  defp accept(listener, state) do
    with {:ok, socket} <- :gen_tcp.accept(listener) do
      pid = spawn(fn -> receive(do: (:go -> serve(socket, state))) end)
      :ok = :gen_tcp.controlling_process(socket, pid)
      send(pid, :go)
      accept(listener, state)
    end
  end

  defp serve(socket, state) do
    :inet.setopts(socket, packet: :http_bin)

    with {:ok, {:http_request, method, {:abs_path, path}, _}} <- :gen_tcp.recv(socket, 0),
         {:ok, headers} <- headers(socket, %{}),
         size = String.to_integer(headers["content-length"] || "0"),
         request = request(method, path, headers, size),
         :ok = Agent.update(state, &arrive(&1, request)),
         {:ok, body} <- body(socket, size) do
      fault = Agent.get(state, & &1.fault).(request)
      with {:wait, time} <- fault, do: Process.sleep(time)

      {status, headers, reply} =
        case fault do
          {:reply, status, headers} -> {status, headers, ""}
          {:stall, status} -> {status, [{"content-length", 10}], ""}
          _ -> Agent.get_and_update(state, &answer(request, body, &1))
        end

      Agent.update(state, &leave(&1, request))
      headers = Map.new([{"content-length", byte_size(reply)} | headers])
      lines = for {name, value} <- headers, do: "#{name}: #{value}\r\n"
      reply = if method == :HEAD, do: "", else: reply

      with :ok <- :gen_tcp.send(socket, ["HTTP/1.1 #{status}\r\n", lines, "\r\n", reply]),
           do: serve(socket, state)
    else
      _ -> :gen_tcp.close(socket)
    end
  end

  defp request(method, path, headers, size) do
    uri = URI.parse(path)
    query = URI.decode_query(uri.query || "")

    kind =
      case {method, query} do
        {:PUT, %{"partNumber" => _}} -> :part
        {:PUT, _} -> :put
        {:POST, %{"uploads" => _}} -> :create
        {:POST, _} -> :complete
        {:DELETE, %{"uploadId" => _}} -> :abort
        {:GET, _} -> :get
        {:HEAD, _} -> :head
        {:DELETE, _} -> :delete
      end

    key = uri.path |> URI.decode() |> String.replace_prefix("/b/", "")
    %{method: method, kind: kind, key: key, query: query, headers: headers, size: size}
  end

  defp headers(socket, found) do
    case :gen_tcp.recv(socket, 0) do
      {:ok, {:http_header, _, name, _, value}} ->
        headers(socket, Map.put(found, name |> to_string() |> String.downcase(), value))

      {:ok, :http_eoh} ->
        :inet.setopts(socket, packet: :raw)
        {:ok, found}

      error ->
        error
    end
  end

  defp body(_socket, 0), do: {:ok, ""}
  defp body(socket, size), do: :gen_tcp.recv(socket, size)

  defp arrive(data, request) do
    active = Map.update(data.active, request.kind, 1, &(&1 + 1))
    held = data.held + request.size

    most =
      Map.update(data.most, request.kind, active[request.kind], &max(&1, active[request.kind]))

    most = Map.update(most, :bytes, held, &max(&1, held))
    %{data | log: [request | data.log], active: active, held: held, most: most}
  end

  defp leave(data, request) do
    active = Map.update!(data.active, request.kind, &(&1 - 1))
    %{data | active: active, held: data.held - request.size}
  end

  defp store(data, key, body, meta) do
    etag = ~s("#{Base.encode16(:crypto.hash(:md5, body), case: :lower)}")
    put_in(data.objects[key], %{body: body, etag: etag, meta: meta})
  end

  defp meta(headers), do: Map.filter(headers, fn {name, _} -> name =~ "x-amz-meta-" end)

  defp create(data, key, body, headers, condition, reply) do
    if condition == "*" and is_map_key(data.objects, key) do
      {{"412 Precondition Failed", [], ""}, data}
    else
      data = store(data, key, body, headers)
      {{"200 OK", [{"etag", data.objects[key].etag}], reply}, data}
    end
  end

  defp answer(%{kind: :put, key: key, headers: headers}, body, data),
    do: create(data, key, body, meta(headers), headers["if-none-match"], "")

  defp answer(%{kind: :create, key: key, headers: headers}, _body, data) do
    id = "upload-#{map_size(data.uploads) + 1}"

    reply =
      "<InitiateMultipartUploadResult><Bucket>b</Bucket><Key>k</Key>" <>
        "<UploadId>#{id}</UploadId></InitiateMultipartUploadResult>"

    upload = %{key: key, parts: %{}, meta: meta(headers), state: :open}
    {{"200 OK", [], reply}, put_in(data.uploads[id], upload)}
  end

  defp answer(%{kind: :part, query: %{"uploadId" => id, "partNumber" => part}}, body, data) do
    if data.uploads[id].state == :open do
      data = put_in(data.uploads[id].parts[String.to_integer(part)], body)
      {{"200 OK", [{"etag", ~s("part-#{part}")}], ""}, data}
    else
      {{"404 Not Found", [], ""}, data}
    end
  end

  defp answer(
         %{kind: :complete, key: key, query: %{"uploadId" => id}, headers: headers},
         body,
         data
       ) do
    upload = data.uploads[id]
    listed = Regex.scan(~r/<PartNumber>(\d+)<.*?part-(\d+)/, body, capture: :all_but_first)
    numbers = Enum.map(1..map_size(upload.parts)//1, &to_string/1)

    if listed == Enum.map(numbers, &[&1, &1]) do
      whole = for {_, part} <- Enum.sort(upload.parts), into: "", do: part
      data = put_in(data.uploads[id], %{upload | state: :completed, parts: %{}})
      reply = "<CompleteMultipartUploadResult><ETag>\"e\"</ETag></CompleteMultipartUploadResult>"
      create(data, key, whole, upload.meta, headers["if-none-match"], reply)
    else
      {{"400 Bad Request", [], "<Error><Code>InvalidPartOrder</Code></Error>"}, data}
    end
  end

  defp answer(%{kind: :abort, query: %{"uploadId" => id}}, _body, data) do
    upload = %{data.uploads[id] | state: :aborted, parts: %{}}
    {{"204 No Content", [], ""}, put_in(data.uploads[id], upload)}
  end

  defp answer(%{kind: :delete, key: key}, _body, data),
    do: {{"204 No Content", [], ""}, %{data | objects: Map.delete(data.objects, key)}}

  defp answer(%{kind: kind, key: key, headers: headers}, _body, data)
       when kind in [:get, :head] do
    {data.objects[key] |> read(headers, kind), data}
  end

  defp read(nil, _headers, _kind), do: {"404 Not Found", [], ""}

  defp read(%{body: body, etag: etag, meta: meta}, headers, kind) do
    size = byte_size(body)

    common = [
      {"etag", etag},
      {"last-modified", "Thu, 01 Jan 2026 00:00:00 GMT"} | Map.to_list(meta)
    ]

    range =
      case Regex.run(~r/\Abytes=(\d*)-(\d*)\z/, headers["range"] || "", capture: :all_but_first) do
        nil -> nil
        ["", count] -> {max(size - String.to_integer(count), 0), size - 1}
        [first, last] -> {String.to_integer(first), min(String.to_integer(last), size - 1)}
      end

    case range do
      _ when is_map_key(headers, "if-match") and :erlang.map_get("if-match", headers) != etag ->
        {"412 Precondition Failed", [], ""}

      nil when kind == :head ->
        {"200 OK", [{"content-length", size} | common], ""}

      nil ->
        {"200 OK", common, body}

      {first, last} when first > last ->
        {"416 Range Not Satisfiable", [], ""}

      {first, last} ->
        header = {"content-range", "bytes #{first}-#{last}/#{size}"}
        {"206 Partial Content", [header | common], binary_part(body, first, last - first + 1)}
    end
  end
end
