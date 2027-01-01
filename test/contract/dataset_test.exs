defmodule Vortex.DatasetTest do
  use ExUnit.Case, async: true

  require Vortex
  alias Vortex.{Array, Dataset, Error, Expr, Session}

  @moduletag :tmp_dir

  defp write(dir, path, columns, opts \\ []) do
    path = Path.join(dir, path)
    File.mkdir_p!(Path.dirname(path))
    Vortex.write!(path, columns, opts)
    path
  end

  defp columns(array), do: Array.to_columns!(array)
  defp code({:error, %Error{code: code}}), do: code

  # A random condition and what it gives for a row: true, false or nil.
  defp condition(depth) do
    case if(depth == 0, do: 0, else: :rand.uniform(8)) do
      n when n in [1, 2, 3] ->
        {{left, l}, {right, r}} = {condition(depth - 1), condition(depth - 1)}
        {Expr.all_of([left, right]), &both(l.(&1), r.(&1))}

      n when n in [4, 5, 6] ->
        {{left, l}, {right, r}} = {condition(depth - 1), condition(depth - 1)}
        {Expr.any_of([left, right]), &negate(both(negate(l.(&1)), negate(r.(&1))))}

      7 ->
        {inner, value} = condition(depth - 1)
        {Expr.negate(inner), &negate(value.(&1))}

      _ ->
        {name, value} = Enum.random(a: 1, a: 2, a: 3, b: "x", b: "y", k: 2, k: 4)
        column = Expr.col(name)

        Enum.random([
          {Expr.eq(column, value), &(&1[name] && &1[name] == value)},
          {Expr.gt(column, value), &(&1[name] && &1[name] > value)},
          {Expr.is_null(column), &is_nil(&1[name])}
        ])
    end
  end

  defp both(false, _), do: false
  defp both(_, false), do: false
  defp both(nil, _), do: nil
  defp both(_, right), do: right

  defp negate(nil), do: nil
  defp negate(value), do: not value

  describe "partition columns" do
    setup %{tmp_dir: dir} do
      for {year, month, ids} <- [{2025, "12", 1..2}, {2026, "01", 3..4}, {2026, "02", 5..6}],
          do: write(dir, "year=#{year}/month=#{month}/part.vortex", id: ids)

      %{events: Dataset.open!(dir)}
    end

    test "come after the columns of the files", %{events: events} do
      assert Vortex.schema(events) == [{"id", :i64}, {"year", :i64}, {"month", :i64}]
      assert Vortex.columns(events) == ["id", "year", "month"]

      assert columns(Vortex.read!(events)) == %{
               "id" => [1, 2, 3, 4, 5, 6],
               "year" => [2025, 2025, 2026, 2026, 2026, 2026],
               "month" => [12, 12, 1, 1, 2, 2]
             }

      assert events |> Vortex.stream!(batch_size: 1) |> Enum.map(&columns/1) |> length() == 6
    end

    test "work in filters, selections and aggregates", %{events: events} do
      late = Vortex.filter(events, Vortex.expr(year == 2026 and id != 4))
      assert Vortex.count!(late) == 3

      selected = Vortex.select(late, key: Vortex.expr(year * 100 + month), id: Vortex.expr(id))

      assert columns(Vortex.collect!(selected)) == %{
               "key" => [202_601, 202_602, 202_602],
               "id" => [3, 5, 6]
             }

      assert Vortex.sum!(late, :month) == 5
      assert Vortex.max!(events, :year) == 2026
      assert Vortex.count!(Vortex.filter(events, Vortex.expr(month > id))) == 2
      assert Vortex.count!(Vortex.filter(events, Vortex.expr(month > id or year == 2026))) == 6

      assert events |> Vortex.group_by!(:year, n: :count, last: {:last, :id}) |> Array.to_rows!() ==
               [
                 %{"year" => 2025, "n" => 2, "last" => 2},
                 %{"year" => 2026, "n" => 4, "last" => 6}
               ]
    end

    test "let a filter skip files without opening them", %{events: events, tmp_dir: dir} do
      File.write!(Path.join(dir, "year=2025/month=12/part.vortex"), "damaged")
      assert Vortex.count!(Vortex.filter(events, Vortex.expr(year > 2025))) == 4
      assert Vortex.count!(Vortex.filter(events, Vortex.expr(id > 0 and month in [1, 2]))) == 4

      assert {:error, %Error{source: source}} =
               Vortex.count(Vortex.filter(events, Vortex.expr(id > 0)))

      assert source =~ "year=2025"
    end

    test "give a typed, empty result when no file matches", %{events: events} do
      none = Vortex.filter(events, Vortex.expr(year == 1999))
      assert Vortex.count!(none) == 0
      assert columns(Vortex.collect!(none)) == %{"id" => [], "year" => [], "month" => []}
      assert none |> Vortex.stream!() |> Enum.map(&Array.length/1) |> Enum.sum() == 0
      assert Vortex.aggregate!(none, n: :count, top: {:max, :id}) == %{n: 0, top: nil}
      assert code(Vortex.count(Vortex.filter(events, Vortex.expr(year == "x")))) == :type_mismatch
      assert code(Vortex.collect(Vortex.select(none, [:nope]))) == :invalid_expression
    end

    test "skip files for conditions that also need other columns", %{events: events, tmp_dir: dir} do
      sources = fn query -> query |> Dataset.prune() |> elem(0) |> Enum.map(&elem(&1, 0)) end
      [first, second, third] = Dataset.sources(events)
      filter = &Vortex.filter(events, &1)

      for {condition, files} <- [
            {Vortex.expr((month == 1 and id > 3) or (month == 2 and id > 5)), [second, third]},
            {Vortex.expr((month == 1 and id > 3) or (id > 5 and (month == 2 or year == 2025))),
             [first, second, third]},
            {Vortex.expr(id > 0 and ((month == 1 and id > 3) or month == 2)), [second, third]},
            {Vortex.expr(year == 2026 and ((month == 1 and id > 3) or (month > 1 and id < 3))),
             [second, third]},
            {Vortex.expr((month == 1 and id > 3) or id > 5), [first, second, third]},
            {Vortex.expr(not (month == 1 and id > 3)), [first, second, third]},
            {Vortex.expr(not (month == 1 or id > 3)), [first, second, third]},
            # The weaker condition fails for one folder, but the year still decides.
            {Vortex.expr(year == 2026 and ((div(10, month - 12) > 1 and id > 3) or month == 2)),
             [second, third]}
          ],
          do: assert(sources.(filter.(condition)) == files, inspect(condition))

      File.write!(first, "damaged")
      assert Vortex.count!(filter.(Vortex.expr((month == 1 and id > 3) or month == 2))) == 3

      # Files that are left out do not hide an invalid condition.
      wrong = Vortex.expr((year == 1999 and id > "x") or (year == 1998 and id > 3))
      File.rm!(first)
      valid = Dataset.open!(dir)
      assert code(Vortex.count(Vortex.filter(valid, wrong))) == :type_mismatch
      wrong = Vortex.expr((year == "x" and id > 1) or (year == 1998 and id > 3))
      assert code(Vortex.count(Vortex.filter(valid, wrong))) == :type_mismatch
      wrong = Vortex.expr((year == 1999 and nope > 1) or (year == 1998 and id > 3))
      assert code(Vortex.count(Vortex.filter(valid, wrong))) == :invalid_expression
    end

    test "never lose a row to a skipped file", %{tmp_dir: dir} do
      :rand.seed(:exsss, {1, 2, 3})
      base = Path.join(dir, "logic")
      maybe = fn values -> if :rand.uniform(5) == 1, do: nil, else: Enum.random(values) end

      rows =
        for id <- 1..120, do: %{id: id, a: maybe.(1..4), b: maybe.(["x", "y"]), k: maybe.(1..5)}

      Vortex.write!(base, rows, partition_by: [:a, :b])
      dataset = Dataset.open!(base)
      files = length(dataset.files)

      skipped =
        for _ <- 1..150 do
          {condition, true?} = condition(4)
          query = Vortex.filter(dataset, condition)
          expected = for row <- rows, true?.(row) == true, do: row.id

          assert Enum.sort(columns(Vortex.collect!(query))["id"]) == expected, inspect(condition)
          files - length(elem(Dataset.prune(query), 0))
        end

      assert Enum.count(skipped, &(&1 > 0)) > 30
    end

    test "can be chosen, typed or ignored", %{tmp_dir: dir} do
      assert Vortex.schema(Dataset.open!(dir, partition_columns: false)) == [{"id", :i64}]
      typed = Dataset.open!(dir, partition_columns: [month: :utf8])
      assert Vortex.schema(typed) == [{"id", :i64}, {"month", :utf8}]
      assert Vortex.count!(Vortex.filter(typed, Vortex.expr(month == "01"))) == 2
      assert code(Dataset.open(dir, partition_columns: [year: :i8])) == :schema_mismatch
      assert 2 == dir |> Dataset.open!(partitions: [year: 2026]) |> Dataset.sources() |> length()
    end

    test "leave a column of the files alone", %{tmp_dir: dir} do
      path = write(dir, "own/id=9/part.vortex", id: [1])
      assert Vortex.schema(Dataset.open!([path], [])) == [{"id", :i64}]
    end
  end

  describe "folders" do
    test "with characters of patterns in their names", %{tmp_dir: dir} do
      for name <- ["s*", "sibling", "a[1]", "{x,y}", "q?", "back\\slash"],
          do: write(dir, "#{name}/below/part.vortex", id: [name])

      for name <- ["s*", "a[1]", "{x,y}", "q?", "back\\slash"] do
        assert columns(Vortex.read!(Dataset.open!(Path.join(dir, name)))) == %{"id" => [name]}
      end

      # Anything that is not a folder is still a pattern.
      assert dir |> Path.join("s*/**/*.vortex") |> Dataset.open!() |> Vortex.count!() == 2
    end

    test "leave out hidden files and folders", %{tmp_dir: dir} do
      write(dir, "a.vortex", id: [1])
      write(dir, ".hidden/b.vortex", id: [2])
      write(dir, "sub/.c.vortex", id: [3])
      File.mkdir_p!(Path.join(dir, "folder.vortex"))
      assert columns(Vortex.read!(Dataset.open!(dir))) == %{"id" => [1]}
    end

    test "are searched below links, in order, as the pattern does", %{tmp_dir: dir} do
      base = Path.join(dir, "base")
      write(dir, "elsewhere/linked.vortex", id: [1])

      for name <- [
            "b.vortex",
            "a/z.vortex",
            "a.vortex",
            "a/b/c.vortex",
            "é/日.vortex",
            "a b/x.vortex"
          ],
          do: write(base, name, id: [1])

      File.write!(Path.join(base, "a/notes.txt"), "")
      File.write!(Path.join(base, "a/x.VORTEX"), "")
      File.ln_s!(Path.join(dir, "elsewhere"), Path.join(base, "folder"))
      File.ln_s!(Path.join(dir, "elsewhere/linked.vortex"), Path.join(base, "file.vortex"))
      File.ln_s!(Path.join(dir, "nowhere"), Path.join(base, "broken.vortex"))
      File.mkdir_p!(Path.join(base, "empty.vortex"))

      found = Dataset.sources(Dataset.open!(base))
      names = ["b.vortex", "a/z.vortex", "a.vortex", "a/b/c.vortex", "é/日.vortex", "a b/x.vortex"]
      names = names ++ ["folder/linked.vortex", "file.vortex"]
      assert found == names |> Enum.map(&Path.join(base, &1)) |> Enum.sort()
      # One slash at the end does not show in the names.
      assert Dataset.sources(Dataset.open!(base <> "/")) == found
      # A link to a folder around it ends when the system refuses to follow it any further.
      File.ln_s!(base, Path.join(base, "loop"))
      assert found -- Dataset.sources(Dataset.open!(base)) == []
      File.rm!(Path.join(base, "loop"))
      assert code(Dataset.open(Path.join(base, "empty.vortex"))) == :not_found
    end

    test "are chosen by the value that was written", %{tmp_dir: dir} do
      base = Path.join(dir, "values")
      kinds = ["a:b", "c/d", "50%", "", nil, "plain"]
      Vortex.write!(base, [kind: kinds, id: 1..6], partition_by: :kind)

      for {kind, id} <- Enum.zip(kinds, 1..6) do
        assert columns(Vortex.read!(Dataset.open!(base, partitions: [kind: kind])))["id"] == [id]
      end

      # Also as the folder is named.
      assert base |> Dataset.open!(partitions: [kind: "a%3Ab"]) |> Vortex.count!() == 1
      assert code(Dataset.open(base, partitions: [kind: "other"])) == :not_found
    end

    test "of a column that starts with a dot are not hidden", %{tmp_dir: dir} do
      base = Path.join(dir, "dots")
      Vortex.write!(base, [{".k", ["x", "y"]}, {"id", [1, 2]}], partition_by: ".k")
      assert columns(Vortex.read!(Dataset.open!(base))) == %{".k" => ["x", "y"], "id" => [1, 2]}
    end
  end

  describe "missing: nil" do
    setup %{tmp_dir: dir} do
      one = write(dir, "1.vortex", id: 1..2, user: [%{name: "ada"}, %{name: "bob"}])
      two = write(dir, "2.vortex", id: [3, nil], note: ["new", nil])
      %{files: [one, two]}
    end

    test "fills columns that some files lack", %{files: files} do
      assert code(files |> Dataset.open!() |> Vortex.collect()) == :schema_mismatch
      dataset = Dataset.open!(files, missing: nil)

      assert Vortex.schema(dataset) == [
               {"id", {:nullable, :i64}},
               {"user", {:nullable, {:struct, [{"name", :utf8}]}}},
               {"note", {:nullable, :utf8}}
             ]

      assert columns(Vortex.collect!(dataset)) == %{
               "id" => [1, 2, 3, nil],
               "user" => [%{"name" => "ada"}, %{"name" => "bob"}, nil, nil],
               "note" => [nil, nil, "new", nil]
             }

      name = Vortex.select(dataset, name: Vortex.expr(user.name))
      assert columns(Vortex.collect!(name)) == %{"name" => ["ada", "bob", nil, nil]}
      assert Vortex.count!(Vortex.filter(dataset, Vortex.expr(note == "new"))) == 1
      assert Vortex.count!(Vortex.filter(dataset, Vortex.expr(is_nil(note) and id >= 2))) == 1
      assert Vortex.sum!(dataset, :id) == 6

      assert dataset |> Vortex.group_by!(:note, n: :count) |> columns() == %{
               "note" => [nil, "new"],
               "n" => [3, 1]
             }
    end

    test "still needs matching types", %{files: files, tmp_dir: dir} do
      other = write(dir, "3.vortex", id: ["text"])

      assert {:error, %Error{code: :schema_mismatch} = error} =
               Dataset.open(files ++ [other], missing: nil)

      assert error.message =~ "3.vortex"
      assert error.message =~ "id"
    end
  end

  describe "reading several files at a time" do
    test "keeps the order and the limits", %{tmp_dir: dir} do
      files =
        for n <- 1..30,
            do:
              write(dir, "#{n}.vortex", id: List.duplicate(n, 10), x: Enum.map(1..10, &(&1 / n)))

      ids = Enum.flat_map(1..30, &List.duplicate(&1, 10))

      for concurrency <- [1, 4, 16] do
        dataset = Dataset.open!(files, concurrency: concurrency)
        assert dataset |> Vortex.read!(columns: [:id]) |> columns() == %{"id" => ids}

        assert dataset
               |> Vortex.limit(25)
               |> Vortex.select([:id])
               |> Vortex.collect!()
               |> columns() == %{"id" => Enum.take(ids, 25)}

        assert Vortex.count!(Vortex.filter(dataset, Vortex.expr(id > 20))) == 100
        assert Vortex.sum!(dataset, :id) == Enum.sum(ids)
        assert Vortex.sum!(Vortex.limit(dataset, 25), :id) == 35 + 10
        assert {:error, %Error{code: :resource_limit}} = Vortex.collect(dataset, max_rows: 299)

        assert Vortex.aggregate!(Vortex.limit(dataset, 25), n: :count, last: {:last, :id}) == %{
                 n: 25,
                 last: 3
               }

        assert dataset |> Vortex.group_by!(:id, n: :count) |> columns() == %{
                 "id" => Enum.to_list(1..30),
                 "n" => List.duplicate(10, 30)
               }

        assert {:error, %Error{code: :resource_limit}} =
                 Vortex.group_by(dataset, :id, [n: :count], max_rows: 29)
      end
    end

    test "returns the first error and leaves no messages", %{tmp_dir: dir} do
      files = for n <- 1..10, do: write(dir, "#{n}.vortex", id: [n])
      dataset = Dataset.open!(files)
      File.write!(Enum.at(files, 4), "damaged")
      File.rm!(Enum.at(files, 7))
      assert {:error, %Error{source: source}} = Vortex.collect(dataset)
      assert source == Enum.at(files, 4)
      refute_receive _, 50
    end

    test "merges extremes of dates and decimals by value", %{tmp_dir: dir} do
      files =
        for {n, day, amount} <- [{1, ~D[2026-02-01], "9.50"}, {2, ~D[2026-01-31], "10.25"}],
            do: write(dir, "#{n}.vortex", day: [day], amount: [Decimal.new(amount)])

      dataset = Dataset.open!(files)
      assert Vortex.min!(dataset, :day) == ~D[2026-01-31]
      assert Vortex.max!(dataset, :day) == ~D[2026-02-01]
      assert Decimal.equal?(Vortex.sum!(dataset, :amount), "19.75")
      assert Decimal.equal?(Vortex.max!(dataset, :amount), "10.25")
      assert Decimal.equal?(Vortex.min!(dataset, :amount), "9.5")
    end
  end

  describe "a session" do
    test "limits every read of a dataset and gives its timeout", %{tmp_dir: dir} do
      files =
        for n <- 1..12,
            do:
              write(dir, "s#{n}.vortex",
                id: Enum.to_list(1..2_000),
                k: [n] |> Stream.cycle() |> Enum.take(2_000)
              )

      {:ok, session} = Session.new(max_active_jobs: 1)
      dataset = Dataset.open!(files, session: session, missing: nil)
      count = fn -> elem(Session.metrics(session), 1).session.admitted end
      assert count.() >= 12

      for query <- [
            &Vortex.count!/1,
            &Vortex.sum!(&1, :id),
            &Vortex.collect!/1,
            &Vortex.top!(&1, 2, :id),
            &Vortex.group_by!(&1, :k, n: :count),
            &(&1 |> Vortex.filter(Vortex.expr(id > 5)) |> Vortex.stream!() |> Enum.to_list())
          ] do
        before = count.()
        query.(dataset)
        # Each file is opened and read under it.
        assert count.() - before >= 24
      end

      assert {:ok, %{session: %{active_jobs: 0, queued_jobs: 0}}} = Session.metrics(session)

      {:ok, strict} = Session.new(max_active_jobs: 1, max_queued: 0)
      crowded = Dataset.open!(files, session: strict)
      assert code(Vortex.collect(crowded)) == :busy
      {:ok, strict} = Session.new(max_active_jobs: 1, max_queued: 0)
      assert Vortex.count!(Dataset.open!(files, session: strict, concurrency: 1)) == 24_000

      Session.close(session)
      assert code(Dataset.open(files, session: session)) == :closed
      assert_raise ArgumentError, fn -> Dataset.open(files, session: :none) end
      assert_raise ArgumentError, fn -> Dataset.open(files, timeout: 0) end
      assert Vortex.count!(Dataset.open!(files, timeout: 5_000)) == 24_000
    end
  end

  test "a total over files overflows as it does in one file", %{tmp_dir: dir} do
    high = 9_000_000_000_000_000_000
    signed = for n <- 1..2, do: write(dir, "s#{n}.vortex", n: [high])
    assert code(Vortex.sum(Dataset.open!(signed), :n)) == :overflow
    low = for n <- 1..2, do: write(dir, "l#{n}.vortex", n: [-high])
    assert code(Vortex.sum(Dataset.open!(low), :n)) == :overflow

    unsigned =
      for n <- 1..2 do
        path = Path.join(dir, "u#{n}.vortex")
        Vortex.write!(path, [n: [high]], schema: [n: :u64])
        path
      end

    assert Vortex.sum!(Dataset.open!(unsigned), :n) == 2 * high
  end

  test "top works over partitions, also when no file or few rows match", %{tmp_dir: dir} do
    base = Path.join(dir, "top")
    Vortex.write!(base, [g: [1, 1, 2, 3], v: [5, nil, 7, 1]], partition_by: :g)
    dataset = Dataset.open!(base)
    top = &(&1 |> Vortex.top!(&2, &3) |> columns())

    assert top.(dataset, 2, desc: :v) == %{"v" => [7, 5], "g" => [2, 1]}
    # More than a million rows when counted for each file.
    assert top.(dataset, 1_000_000, desc: :g, asc: :v) == %{
             "v" => [1, 7, 5, nil],
             "g" => [3, 2, 1, 1]
           }

    none = Vortex.filter(dataset, Vortex.expr(g == 9))
    assert top.(none, 2, :v) == %{"v" => [], "g" => []}
  end

  test "the processes that read files get no copy of the list of files", %{tmp_dir: dir} do
    base = Path.join(dir, "many")
    Vortex.write!(base, [g: [1, 2], id: [10, 20]], partition_by: :g)
    write(base, "g=1/other.vortex", id: [11])
    dataset = Dataset.open!(base)
    # As many files as a large dataset has, of which the filter leaves two.
    {[skipped], _} = Dataset.prune(Vortex.filter(dataset, Vortex.expr(g == 2)))
    many = %{dataset | files: dataset.files ++ List.duplicate(skipped, 50_000)}

    id = {__MODULE__, make_ref()}
    :ok = :telemetry.attach(id, [:vortex, :scan, :stop], &__MODULE__.heap/4, self())
    on_exit(fn -> :telemetry.detach(id) end)
    table = many |> Vortex.filter(Vortex.expr(g == 1)) |> Vortex.collect!()
    assert Enum.sort(Array.to_columns!(table)["id"]) == [10, 11]

    # In words. Each file of the list takes more than five.
    for _ <- 1..2 do
      assert_received {:heap, pid, words} when pid != self()
      assert words < 100_000
    end
  end

  # Other tests run queries at the same time.
  def heap(_event, _measurements, _metadata, test) do
    if test in Process.get(:"$callers", []) do
      {:total_heap_size, words} = Process.info(self(), :total_heap_size)
      send(test, {:heap, self(), words})
    end
  end

  test "a filtered stream starts on later files early", %{tmp_dir: dir} do
    files =
      for n <- 0..9, do: write(dir, "a#{n}.vortex", id: Enum.to_list((n * 100)..(n * 100 + 99)))

    query = files |> Dataset.open!() |> Vortex.filter(Vortex.expr(id != 50))

    ids = fn stream -> Enum.flat_map(stream, &Array.to_columns!(&1)["id"]) end
    all = Enum.to_list(0..999) -- [50]
    assert ids.(Vortex.stream!(query)) == all
    assert ids.(Vortex.stream!(query, batch_size: 7)) == all
    assert ids.(Vortex.stream!(query, prefetch: 2)) == all
    assert query |> Vortex.stream!() |> Enum.take(1) |> ids.() == Enum.take(all, 99)

    # A bad file is reported when the stream gets to it, after the rows before it.
    File.write!(Enum.at(files, 2), "not a vortex file")
    parent = self()

    assert_raise Error, fn ->
      query |> Vortex.stream!() |> Enum.each(&send(parent, {:rows, Array.length(&1)}))
    end

    assert_received {:rows, 99}
    assert_received {:rows, 100}
    refute_received {:rows, _}
  end

  describe "a filter with a limit" do
    test "returns the first rows, wherever they are", %{tmp_dir: dir} do
      # Matches lie early, late, evenly or nowhere; the last files hold many.
      matches = %{even: fn _, i -> rem(i, 10) == 0 end, late: fn n, _ -> n > 16 end}
      matches = Map.merge(matches, %{none: fn _, _ -> false end, early: fn n, _ -> n == 1 end})

      files =
        for n <- 1..20 do
          rows =
            for i <- 1..50,
                do: {n * 100 + i, Map.new(matches, &{elem(&1, 0), elem(&1, 1).(n, i)})}

          kinds = for kind <- Map.keys(matches), do: {kind, Enum.map(rows, &elem(&1, 1)[kind])}
          write(dir, "l#{n}.vortex", [{:id, Enum.map(rows, &elem(&1, 0))} | kinds])
        end

      for concurrency <- [2, 8], kind <- Map.keys(matches) do
        dataset = Dataset.open!(files, concurrency: concurrency)
        query = dataset |> Vortex.filter(Expr.col(kind)) |> Vortex.select([:id])
        all = for n <- 1..20, i <- 1..50, matches[kind].(n, i), do: n * 100 + i

        for count <- [0, 1, 6, 52, 1000] do
          limited = Vortex.limit(query, count)
          expected = Enum.take(all, count)
          assert columns(Vortex.collect!(limited))["id"] == expected
          assert Vortex.count!(limited) == length(expected)

          for opts <- [[], [prefetch: 2, batch_size: 7]] do
            assert limited |> Vortex.stream!(opts) |> Enum.flat_map(&columns(&1)["id"]) ==
                     expected
          end
        end
      end
    end

    test "reports no failure from rows past the limit", %{tmp_dir: dir} do
      # Every file has five matches. The seventh has a row far behind them that fails.
      files =
        for n <- 1..12 do
          ids = Enum.map(1..5, &(n * 10 + &1))
          rest = if n == 7, do: 300_000, else: 0
          d = List.duplicate(1, 5 + rest) ++ [if(n == 7, do: 0, else: 1)]
          columns = [id: ids ++ List.duplicate(0, rest + 1), d: d]
          write(dir, "f#{n}.vortex", columns, chunk_rows: 1000)
        end

      query =
        files
        |> Dataset.open!(concurrency: 8)
        |> Vortex.filter(Vortex.expr(div(id, d) > 0))
        |> Vortex.select([:id])

      ids = for n <- 1..12, i <- 1..5, do: n * 10 + i

      stream =
        &(&1 |> Vortex.stream!(batch_size: 1) |> Enum.flat_map(fn b -> columns(b)["id"] end))

      # What the files give one at a time.
      for count <- [3, 29, 30, 31, 33, 35, 36, 60] do
        limited = Vortex.limit(query, count)
        one_by_one = %{limited | file: %{limited.file | concurrency: 1}}
        expected = Vortex.collect(one_by_one)
        assert match?({:ok, _}, expected) == count <= 35

        case expected do
          {:ok, table} ->
            assert columns(table)["id"] == Enum.take(ids, count)
            assert columns(Vortex.collect!(limited)) == columns(table)
            assert stream.(limited) == Enum.take(ids, count)

          {:error, error} ->
            assert {:error, %Error{} = found} = Vortex.collect(limited)
            assert {found.code, found.source} == {error.code, error.source}
            assert_raise Error, fn -> stream.(limited) end
        end
      end

      # Neither does a damaged file, once the ones before it have enough.
      File.write!(Enum.at(files, 3), "damaged")
      limited = Vortex.limit(query, 15)
      assert Vortex.count!(limited) == 15
      assert columns(Vortex.collect!(limited))["id"] == Enum.take(ids, 15)
      assert stream.(limited) == Enum.take(ids, 15)
      damaged = Enum.at(files, 3)
      assert {:error, %Error{source: ^damaged}} = Vortex.count(Vortex.limit(query, 16))
      assert {:error, %Error{source: ^damaged}} = Vortex.collect(Vortex.limit(query, 16))
      assert_raise Error, fn -> stream.(Vortex.limit(query, 16)) end
      refute_receive _, 50
    end

    test "opens one file when that has enough, and more as it takes longer", %{tmp_dir: dir} do
      files = for n <- 1..40, do: write(dir, "o#{n}.vortex", id: [n, n])
      {:ok, session} = Session.new()
      dataset = Dataset.open!(files, concurrency: 8, session: session)
      admitted = fn -> elem(Session.metrics(session), 1).session.admitted end

      opened = fn query, run ->
        before = admitted.()
        run.(query)
        admitted.() - before
      end

      first = dataset |> Vortex.filter(Vortex.expr(id > 0)) |> Vortex.limit(2)
      # One to open the file and one to read it.
      assert opened.(first, &Vortex.collect!/1) == 2
      assert opened.(first, &Vortex.count!/1) == 2
      # The end of a stream takes no more files either.
      assert opened.(first, &Enum.to_list(Vortex.stream!(&1))) <= 3

      # Sessions that let no request wait turn none away.
      for {active, queued} <- [{1, 0}, {3, 0}, {1, 1}, {1, 3}, {2, 2}, {4, 4}] do
        {:ok, strict} = Session.new(max_active_jobs: active, max_queued: queued)
        dataset = Dataset.open!(files, concurrency: 8, session: strict)

        for least <- [0, 39], count <- [3, 50] do
          query = dataset |> Vortex.filter(Expr.gt(Expr.col(:id), least)) |> Vortex.limit(count)
          expected = Enum.take(for(n <- 1..40//1, n > least, _ <- 1..2, do: n), count)
          assert columns(Vortex.collect!(query))["id"] == expected
          assert Vortex.count!(query) == length(expected)
        end
      end
    end
  end

  describe "partition_by" do
    @rows [
      %{day: ~D[2026-12-20], kind: "a/b c", id: 1},
      %{day: ~D[2026-12-21], kind: "x=y", id: 2},
      %{day: ~D[2026-12-20], kind: "a/b c", id: 3},
      %{day: ~D[2026-12-21], kind: nil, id: 4}
    ]

    test "writes one file per value, which a dataset reads back", %{tmp_dir: dir} do
      base = Path.join(dir, "events")
      assert :ok = Vortex.write(base, @rows, partition_by: [:day, :kind])
      assert File.exists?(Path.join(base, "day=2026-12-20/kind=a%2Fb c/part-0.vortex"))

      dataset = Dataset.open!(base)

      assert Vortex.schema(dataset) == [
               {"id", :i64},
               {"day", {:date, :days}},
               {"kind", {:nullable, :utf8}}
             ]

      rows = dataset |> Vortex.read!() |> Array.to_rows!() |> Enum.sort_by(& &1["id"])
      assert rows == for(row <- @rows, do: Map.new(row, fn {k, v} -> {to_string(k), v} end))

      assert Vortex.count!(
               Vortex.filter(dataset, Vortex.expr(day == ~D[2026-12-21] and is_nil(kind)))
             ) == 1

      # Existing files are kept unless asked.
      assert code(Vortex.write(base, @rows, partition_by: [:day, :kind])) == :already_exists
      assert :ok = Vortex.write(base, @rows, partition_by: [:day, :kind], overwrite: true)

      assert :ok =
               Vortex.write(base, @rows, partition_by: [:day, :kind], file_name: "more.vortex")

      assert Vortex.count!(Dataset.open!(base)) == 8
    end

    test "keeps folder names with odd characters apart", %{tmp_dir: dir} do
      base = Path.join(dir, "odd")
      rows = [%{"a b" => 1, "a/b" => 2, id: 1}, %{"a b" => 3, "a/b" => 4, id: 2}]
      assert :ok = Vortex.write(base, rows, partition_by: ["a/b", "a b"])
      read = base |> Dataset.open!() |> Vortex.read!()
      assert Array.to_columns!(read) == %{"id" => [1, 2], "a/b" => [2, 4], "a b" => [1, 3]}
      assert Enum.map(Vortex.schema(Dataset.open!(base)), &elem(&1, 0)) == ["id", "a/b", "a b"]
    end

    test "keeps text apart from missing values that share its name for folders", %{tmp_dir: dir} do
      null = "__HIVE_DEFAULT_PARTITION__"
      text = {:nullable, :utf8}
      # The encoded name as text, and names that differ a little, are values of their own.
      values = [
        null,
        nil,
        "%5F_HIVE_DEFAULT_PARTITION__",
        String.downcase(null),
        null <> "_",
        nil
      ]

      rows =
        for {value, id} <- Enum.with_index(values), do: %{"id" => id, "k" => value, "l" => null}

      base = Path.join(dir, "text and null")
      Vortex.write!(base, rows, partition_by: [:k, :l], schema: [id: :i64, k: text, l: text])

      # Others read the folder of missing values, which has nothing else.
      assert [missing] = Path.wildcard(Path.join(base, "k=#{null}/*/*.vortex"))
      assert columns(Vortex.read!(missing)) == %{"id" => [1, 5]}

      read =
        &(&1 |> Vortex.collect!() |> Array.to_rows!() |> Enum.sort_by(fn row -> row["id"] end))

      dataset = Dataset.open!(base)
      assert read.(dataset) == rows

      for value <- Enum.uniq(values) do
        expected = Enum.filter(rows, &(&1["k"] == value))

        filter =
          if value, do: Vortex.expr(k == ^value and l == ^null), else: Vortex.expr(is_nil(k))

        assert dataset |> Vortex.filter(filter) |> read.() == expected

        # These may also be given as they stand in the names of folders, as the encoded one does.
        if value != "%5F_HIVE_DEFAULT_PARTITION__",
          do: assert(base |> Dataset.open!(partitions: [k: value]) |> read.() == expected)
      end

      assert dataset |> Vortex.filter(Vortex.expr(not is_nil(k))) |> Vortex.count!() == 4
      assert code(Dataset.open(base, partitions: [l: nil])) == :not_found
    end

    test "writes missing values alone as Hive does", %{tmp_dir: dir} do
      base = Path.join(dir, "null")
      schema = [id: :i64, n: {:nullable, :i64}]
      Vortex.write!(base, [%{id: 1, n: nil}, %{id: 2, n: 7}], partition_by: :n, schema: schema)
      assert File.exists?(Path.join(base, "n=__HIVE_DEFAULT_PARTITION__/part-0.vortex"))

      assert base |> Dataset.open!() |> Vortex.collect!() |> columns() |> Map.fetch!("n") == [
               7,
               nil
             ]

      # A name of a folder is no value of it.
      assert code(Dataset.open(base, partitions: [n: "__HIVE_DEFAULT_PARTITION__"])) == :not_found
    end

    test "streams batches and queries", %{tmp_dir: dir} do
      base = Path.join(dir, "stream")
      batches = Stream.map(1..20, fn n -> [id: [n, n + 100], shard: [rem(n, 3), 7]] end)
      assert :ok = Vortex.write(base, batches, partition_by: :shard)
      dataset = Dataset.open!(base)
      assert length(Dataset.sources(dataset)) == 4
      assert Vortex.count!(Vortex.filter(dataset, Vortex.expr(shard == 7))) == 20

      copy = Path.join(dir, "copy")

      assert :ok =
               Vortex.write(copy, Vortex.filter(dataset, Vortex.expr(shard < 7)),
                 partition_by: "shard"
               )

      assert Vortex.sum!(Dataset.open!(copy), :id) == Enum.sum(1..20)
    end

    test "writes the same files as one write per value", %{tmp_dir: dir} do
      rows = for id <- 1..3_000, do: %{id: id, k: rem(id * 7, 100), name: "name-#{rem(id, 13)}"}
      table = Array.from_rows!(rows)
      expected = Enum.group_by(rows, & &1.k, &%{"id" => &1.id, "name" => &1.name})

      # A session that takes one job at a time, and turns away what does not start at once.
      {:ok, small} = Vortex.Session.new(max_active_jobs: 1, max_queued: 0)

      for {name, opts} <- [{"plain", []}, {"small", [session: small]}] do
        base = Path.join(dir, name)
        partition = [partition_by: :k]
        assert {:ok, summary} = Vortex.Partitions.write(base, {:array, table}, partition, opts)
        files = base |> Path.join("*/part-0.vortex") |> Path.wildcard()
        assert %{files: 100, rows: 3_000} = summary
        assert summary.bytes == files |> Enum.map(&File.stat!(&1).size) |> Enum.sum()

        for {k, rows} <- expected do
          path = Path.join(base, "k=#{k}/part-0.vortex")
          assert path |> Vortex.read!() |> Array.to_rows!() == rows
        end
      end
    end

    test "does not turn away another write in a session without a queue", %{tmp_dir: dir} do
      table = Array.from_columns!(id: 1..2_000, k: Enum.map(1..2_000, &rem(&1, 20)))

      for {jobs, queued, writers} <- [{2, 0, 2}, {4, 0, 4}, {8, 0, 2}, {4, 3, 6}, {2, 16, 8}],
          round <- 1..2 do
        {:ok, session} = Vortex.Session.new(max_active_jobs: jobs, max_queued: queued)

        results =
          1..writers
          |> Enum.map(fn writer ->
            base = Path.join(dir, "#{jobs}-#{queued}-#{round}-#{writer}")
            opts = [partition_by: :k, durability: :none, session: session]
            Task.async(fn -> Vortex.write(base, table, opts) end)
          end)
          |> Task.await_many(60_000)

        assert Enum.uniq(results) == [:ok]
      end
    end

    test "reports the first file that fails, whatever else fails", %{tmp_dir: dir} do
      base = Path.join(dir, "first")
      for k <- [23, 25, 40, 41], do: File.mkdir_p!(Path.join(base, "k=#{k}/part-0.vortex/x"))
      Vortex.write!(base, [id: [0, 0], k: [12, 30]], partition_by: :k)
      replaced = Path.join(base, "k=12/part-0.vortex")
      blocked = Path.join(base, "k=23/part-0.vortex")

      for _ <- 1..10 do
        assert {:error, %Error{source: ^blocked} = error} =
                 Vortex.write(base, [id: 10..59, k: 10..59], partition_by: :k, overwrite: true)

        # The file after it is replaced only if it was started before the failure.
        assert error.details.remaining in [
                 [replaced],
                 [replaced, Path.join(base, "k=30/part-0.vortex")]
               ]

        left =
          for path <- Path.wildcard(Path.join(base, "*/*.vortex")), File.regular?(path), do: path

        assert left == [replaced, Path.join(base, "k=30/part-0.vortex")]
      end
    end

    test "takes back its new files when a later one cannot be published", %{tmp_dir: dir} do
      base = Path.join(dir, "back")

      names = fn ->
        base
        |> Path.join("**/*.vortex")
        |> Path.wildcard()
        |> Enum.map(&Path.relative_to(&1, base))
      end

      rows = [id: 1..4, k: 1..4]
      # A folder in the way of the third file, which only publishing finds.
      File.mkdir_p!(Path.join(base, "k=3/part-0.vortex/x"))
      blocked = Path.join(base, "k=3/part-0.vortex")

      assert {:error, %Error{source: ^blocked} = error} =
               Vortex.write(base, rows, partition_by: :k, overwrite: true)

      refute is_map_key(error.details, :remaining)
      assert names.() == ["k=3/part-0.vortex"]

      # A file that was replaced stays, and the error says so.
      Vortex.write!(base, [id: [0], k: [1]], partition_by: :k)

      assert {:error, %Error{source: ^blocked} = error} =
               Vortex.write(base, rows, partition_by: :k, overwrite: true)

      replaced = Path.join(base, "k=1/part-0.vortex")
      assert error.details.remaining == [replaced]
      assert error.message =~ "some files of this call remain"
      assert names.() == ["k=1/part-0.vortex", "k=3/part-0.vortex"]
      assert replaced |> Vortex.read!() |> columns() == %{"id" => [1]}

      # Without :overwrite, an existing file stops the write and is left alone.
      assert {:error, %Error{code: :already_exists}} = Vortex.write(base, rows, partition_by: :k)
      assert replaced |> Vortex.read!() |> columns() == %{"id" => [1]}
      assert names.() == ["k=1/part-0.vortex", "k=3/part-0.vortex"]
    end

    test "leaves nothing behind when it fails", %{tmp_dir: dir} do
      base = Path.join(dir, "failed")

      files = fn ->
        Path.wildcard(Path.join(base, "**/*"), match_dot: true) |> Enum.filter(&File.regular?/1)
      end

      # Aborted writers delete their files in the background.
      settled = fn ->
        Enum.find_value(1..200, files.(), fn _ -> files.() == [] || (Process.sleep(10) && nil) end)
      end

      failing =
        Stream.map(1..3, fn n -> if n == 3, do: raise("stop"), else: [id: [n], k: [n]] end)

      assert_raise RuntimeError, fn -> Vortex.write(base, failing, partition_by: :k) end
      assert settled.() == true

      assert {:error, %Error{code: :resource_limit} = error} =
               Vortex.write(base, [id: 1..10, k: 1..10], partition_by: :k, max_partitions: 5)

      assert error.message =~ "max_partitions: 5"

      assert code(Vortex.write(base, [id: 1..2, k: [1.5, 2.5]], partition_by: :k)) ==
               :unsupported_type

      assert code(Vortex.write(base, [id: 1..2], partition_by: :k)) == :invalid_expression
      assert settled.() == true
      assert_raise ArgumentError, fn -> Vortex.write(base, [id: 1..2], partition_by: :id) end

      assert_raise ArgumentError, fn ->
        Vortex.write(base, [id: 1..2, k: 1..2], partition_by: :k, file_name: "../x.vortex")
      end
    end
  end
end
