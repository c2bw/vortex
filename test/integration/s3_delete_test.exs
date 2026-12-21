defmodule Vortex.S3DeleteTest do
  use ExUnit.Case, async: false

  alias Vortex.{Array, Error, Session, Storage}

  @moduletag :s3

  setup do
    %{client: client()}
  end

  test "a deleted object is gone and its neighbours stay", %{client: client} do
    folder = "delete/neighbours/"
    names = ~w(a.vortex a.vortex.old a.vorte a/b.vortex b.vortex)
    for name <- names, do: write!(client, folder <> name, [1])

    assert :ok = Storage.delete(client, folder <> "a.vortex")
    assert {:error, %Error{code: :not_found}} = open(client, folder <> "a.vortex")
    assert keys(client, folder) == Enum.sort(for n <- names -- ["a.vortex"], do: folder <> n)
    assert read(client, folder <> "a.vortex.old") == [1]

    # Names of folders are not keys, and nothing below them goes away.
    assert :ok = Storage.delete(client, folder <> "a")
    assert {:error, %Error{code: :io}} = Storage.delete(client, folder)
    assert length(keys(client, folder)) == 4
  end

  test "deleting again, or what never existed, succeeds", %{client: client} do
    key = "delete/twice.vortex"
    write!(client, key, [1])
    assert :ok = Storage.delete(client, key)
    assert :ok = Storage.delete(client, key)
    assert :ok = Storage.delete!(client, "delete/never.vortex")
    # Also when the server answers that the key is missing.
    assert :ok = Storage.delete(client, "delete/strict-delete.vortex")
  end

  test "keys with special characters", %{client: client} do
    # The emulator checks the signature of every deletion.
    folder = "delete/runs/"
    names = ["run_id=abc/a b+c.vortex", "é&$@,;:'()!.vortex", "100%.vortex", "a~b#c?[d].vortex"]

    for name <- names do
      write!(client, folder <> name, [1])
      write!(client, folder <> name <> ".old", [2])
    end

    for name <- names do
      assert :ok = Storage.delete(client, folder <> name)
      assert {:error, %Error{code: :not_found}} = open(client, folder <> name)
      assert read(client, folder <> name <> ".old") == [2]
    end

    assert :ok = Storage.delete(client, folder <> "run_id=abc/a b+c.vortex")

    # Listed keys are in the stored form. Decoded, they name the same object again.
    listed = keys(client, folder)
    assert length(listed) == 4
    assert (folder <> "100%25.vortex.old") in listed
    for key <- listed, do: assert(:ok = Storage.delete(client, URI.decode(key)))
    assert keys(client, folder) == []
  end

  test "write, delete and write again without :overwrite", %{client: client} do
    key = "delete/again.vortex"
    write!(client, key, [1])
    assert {:error, %Error{code: :already_exists}} = write(client, key, [2])
    assert :ok = Storage.delete(client, key)
    write!(client, key, [2])
    assert read(client, key) == [2]
  end

  test "an open file notices, and nothing of the object stays cached", %{client: client} do
    key = "delete/open.vortex"
    ids = Enum.to_list(1..1_000)
    write!(client, key, ids)
    write!(client, "delete/other.vortex", ids)
    other = Vortex.open!(Storage.object(client, "delete/other.vortex"))
    file = Vortex.open!(Storage.object(client, key))
    for opened <- [file, file, other], do: assert(Vortex.count!(Vortex.scan(opened)) == 1_000)
    for opened <- [file, other], do: assert({:ok, _} = Vortex.take(opened, [5]))

    assert :ok = Storage.delete(client, key)
    assert {:error, %Error{code: :source_changed}} = Vortex.take(file, [5])

    # The ranges of other objects stay cached.
    {:ok, before} = Storage.stats(client)
    assert {:ok, _} = Vortex.take(other, [5])
    assert {:ok, %{requests: requests, cache_hits: hits}} = Storage.stats(client)
    assert requests == before.requests and hits > before.cache_hits
  end

  test "a versioned bucket keeps the object for files that are open" do
    client = client(bucket: "vortex-versioned")
    write!(client, "a.vortex", [1])
    file = Vortex.open!(Storage.object(client, "a.vortex"))
    assert :ok = Storage.delete(client, "a.vortex")
    assert {:error, %Error{code: :not_found}} = open(client, "a.vortex")
    assert Storage.list!(client) == []
    assert file |> Vortex.read!() |> Array.to_columns!() == %{"id" => [1]}
  end

  test "a missing bucket" do
    client = client(bucket: "vortex-no-such-bucket")
    assert {:error, %Error{code: :not_found} = error} = Storage.delete(client, "a.vortex")
    assert {:error, listed} = Storage.list(client, "a.vortex")
    assert error.details == listed.details
    assert error.message =~ "the bucket does not exist"
    assert error.source == "a.vortex"
    assert_raise Error, ~r/bucket does not exist/, fn -> Storage.delete!(client, "a.vortex") end
  end

  test "refused access keeps the object, and updated credentials apply", %{client: client} do
    key = "delete/access.vortex"
    write!(client, key, [1])

    for credentials <- [
          {"test", "wrong"},
          {"unknown", "test"},
          {"expired", "expired-secret", "expired-token"}
        ] do
      wrong = client(credentials: credentials)
      assert {:error, %Error{code: :permission_denied}} = Storage.delete(wrong, key)
      assert {:ok, %{requests: 1}} = Storage.stats(wrong)
      assert read(client, key) == [1]
      assert :ok = Storage.update_credentials(wrong, {"cred-a", "secret-a"})
      assert :ok = Storage.delete(wrong, "delete/absent.vortex")
    end

    denied = "delete/denied-delete.vortex"
    write!(client, denied, [1])
    assert {:error, %Error{code: :permission_denied}} = Storage.delete(client, denied)
    assert read(client, denied) == [1]
  end

  test "a conflict in the server is an :io error", %{client: client} do
    assert {:error, %Error{code: :io}} = Storage.delete(client, "delete/busy-delete.vortex")
    assert :ok = Storage.delete(client, "delete/busy-delete.vortex")
  end

  test "a timeout can be retried, and the client's session applies" do
    {:ok, session} = Session.new(max_active_jobs: 1)
    client = client(session: session)
    key = "delete/slow-delete.vortex"
    write!(client, key, [1])

    slow = Task.async(fn -> Storage.delete(client, key, timeout: 300) end)
    await(fn -> match?({:ok, %{session: %{active_jobs: 1}}}, Session.metrics(session)) end)
    # Waits for the only job of the session.
    assert {:error, %Error{code: :busy}} = Storage.delete(client, "delete/none", timeout: 20)

    assert {:error, %Error{code: :timeout, retryable: true} = error} = Task.await(slow)
    assert error.operation == :delete
    assert :ok = Storage.delete(client, key)
    assert {:error, %Error{code: :not_found}} = open(client, key)
    assert {:ok, %{session: %{active_jobs: 0}}} = Session.metrics(session)

    assert_raise ArgumentError, fn -> Storage.delete(client, key, timeout: 0) end
    assert_raise ArgumentError, fn -> Storage.delete(client, key, recursive: true) end
  end

  test "an empty key, a closed client and the :http backend send nothing", %{client: client} do
    for key <- ["", "/", "a/", "/a", "a//b", "..", "a/../b", "a\n"] do
      assert {:error, %Error{code: :io}} = Storage.delete(client, key)
    end

    assert {:ok, %{requests: 0}} = Storage.stats(client)

    {:ok, http} =
      Storage.new(endpoint: System.fetch_env!("VORTEX_S3_ENDPOINT"), allow_http: true)

    assert {:error, %Error{code: :unsupported_operation}} = Storage.delete(http, "a.vortex")
    assert {:ok, %{requests: 0}} = Storage.stats(http)

    assert :ok = Storage.close(client)
    assert {:error, %Error{code: :closed}} = Storage.delete(client, "a.vortex")
  end

  test "telemetry names the operation", %{client: client} do
    event = [:vortex, :storage, :transfer]
    :telemetry.attach("delete-test", event, &__MODULE__.forward/4, self())
    on_exit(fn -> :telemetry.detach("delete-test") end)

    assert :ok = Storage.delete(client, "delete/absent.vortex")
    assert_received {:transfer, %{attempts: 1}, %{operation: :delete, outcome: :ok, backend: :s3}}
    # Refused by the emulator the first time.
    assert {:error, _} = Storage.delete(client, "delete/telemetry/denied-delete.vortex")
    assert_received {:transfer, %{attempts: 1}, %{operation: :delete, outcome: :error}}
  end

  def forward(_event, counts, meta, test), do: send(test, {:transfer, counts, meta})

  defp client(opts \\ []) do
    client =
      [
        backend: :s3,
        endpoint: System.fetch_env!("VORTEX_S3_ENDPOINT"),
        bucket: System.fetch_env!("VORTEX_S3_BUCKET"),
        region: "us-east-1",
        credentials: {"test", "test"},
        allow_http: true
      ]
      |> Keyword.merge(opts)
      |> Storage.new!()

    on_exit(fn -> Storage.close(client) end)
    client
  end

  defp write(client, key, ids),
    do: Storage.write(client, key, Array.from_columns!(id: ids))

  defp write!(client, key, ids), do: assert({:ok, _} = write(client, key, ids))
  defp open(client, key), do: Vortex.open(Storage.object(client, key))

  defp read(client, key) do
    client |> Storage.object(key) |> Vortex.read!() |> Array.to_columns!() |> Map.fetch!("id")
  end

  defp keys(client, prefix), do: for(%{key: key} <- Storage.list!(client, prefix), do: key)

  defp await(fun), do: assert(Vortex.Test.Provider.await(fun))
end
