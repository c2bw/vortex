defmodule Vortex.Runtime do
  @moduledoc """
  Process-wide native runtime limits and counters.

  The native runtime runs up to 16 jobs and 16 prefetch workers at once. Requests beyond
  the job cap wait in arrival order until their own deadline. A request that is still
  waiting then returns `:busy` with `details: %{queued: true}`: it never started, so it
  is safe to retry. When the queue is full, requests return `:busy` immediately.
  Per-session limits (see `Vortex.Session`) apply beneath these caps.

  ## Configuration

  Read once, when the native library is loaded:

      config :vortex,
        worker_threads: 4,
        max_queued_jobs: 0

    * `:worker_threads` - threads that decode, filter and encode, 1 to 256. The default is
      half of the CPUs available to the VM, from 2 to 8, and always leaves one CPU free;
    * `:max_queued_jobs` - requests that may wait for the runtime, 0 to 65,536 (default
      1,024). `0` makes requests beyond the job cap fail fast.

  4 to 32 more threads, depending on the CPUs, serve blocking file operations. Sorting a table in
  memory and merging the groups of several files each run on their caller, with the help of
  threads that all callers share: at most 7, or one less than `:worker_threads` if that is more.

  `stats/0` returns values that span every session in the VM:

    * `:active_jobs` / `:job_capacity` - admitted native jobs and the cap;
    * `:queued_jobs` / `:queue_capacity` - requests waiting for admission and the cap;
    * `:worker_threads` - size of the native executor;
    * `:prefetch_workers` / `:prefetch_capacity` - cursors currently prefetching;
    * `:files`, `:arrays`, `:plans`, `:cursors`, `:writers`, `:storage_clients`,
      `:jobs`, `:stages` - live native resources, decremented only when the BEAM drops
      the final reference;
    * `:array_bytes` - sum of physical size estimates of live arrays; buffers shared
      between arrays (a slice and its parent) may be counted more than once, and lazy
      file-backed arrays report the size known when they were created, which may be 0;
    * `:reader_bytes` - estimate of what open files keep of dictionaries and statistics for
      later queries, at most 64 MiB;
    * `:pending_cleanup` - destructor work deferred to a blocking thread;
    * `:cancellations`, `:timeouts`, `:busy_rejections` - cumulative outcome counts.
  """

  alias Vortex.Native

  @job_capacity 16
  @prefetch_capacity 16

  @doc "Returns process-wide native counters. See the module documentation."
  @spec stats() :: map()
  def stats do
    {:ok, active} = Native.active_jobs()
    {:ok, {queued, max_queued, workers}} = Native.runtime_limits()

    Native.runtime_stats()
    |> Map.merge(%{
      active_jobs: active,
      job_capacity: @job_capacity,
      queued_jobs: queued,
      queue_capacity: max_queued,
      worker_threads: workers,
      prefetch_workers: Native.prefetch_workers(),
      prefetch_capacity: @prefetch_capacity
    })
  end
end
