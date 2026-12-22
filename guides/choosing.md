# When to use Vortex

Vortex is a file format for tables, with an engine that filters, selects and aggregates while it
reads. This library fits best when an Elixir program reads parts of large tables again and again.

| Your task | Good choice | Why |
| --- | --- | --- |
| Look up rows, or read few columns or few matching rows, of files that change rarely | **Vortex** | It reads only the parts that can match, and finds rows by number quickly |
| Write tables from Elixir as they arrive, and query them later | **Vortex** | Writing streams, and a dataset queries a folder of files as one table |
| Simple totals, groups and top lists for a web page or a job | **Vortex** | They run natively, over one file or many, with limits and deadlines |
| Join, reshape or explore tables, or compute many new columns | **Explorer** | It is a full dataframe library. `Vortex.Explorer` hands it what Vortex has filtered |
| SQL, joins of large tables, or queries that must spill to disk | **DuckDB** | It is a database engine. It reads and writes Vortex files with its `vortex` extension |
| Exchange files with other companies, warehouses and tools | **Parquet** | Nearly everything reads it. Vortex support is still rare |
| Train or run models | **Nx** | `Vortex.Nx` turns columns into tensors |
| Rows that change one at a time | **PostgreSQL**, or another database | Vortex files are written once and never changed |
| A few thousand rows that fit in memory | **Lists and maps** | They need no library. Converting a table to terms takes longer than reading it |

Before you decide, try a file of your own data. The size and speed of files depend on the values,
their order and the columns you ask for. A column that most queries filter by should be sorted, or
nearly so, when the file is written.

What this library does not do: joins, SQL, transactions, changing files in place, table catalogs,
or work spread over several machines.
