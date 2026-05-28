# lib/przma/pzdb/sync_queue.ex
#
# ETS-backed queue of Lance tables that need syncing to remote storage.
#
# Each entry records which table has unsynced local changes:
#   key   = {did, table_path}          (table_path is relative, e.g. "did:web:alice.com/calendar/core/events")
#   value = %{since_version, pending_count, last_enqueued_at, did, table_path}
#
# since_version = the Lance manifest version at the time of the oldest
# unsynced write. Passed to pzdb_sync_table as an optimisation hint:
# if the local table hasn't advanced past this version the sync is skipped.
# Use 0 to force a full sync regardless.
#
# Thread-safety: ETS is opened with write_concurrency + read_concurrency.
# All concurrent writers (pzdb.ex write/3) insert directly via :ets without
# going through the GenServer. The GenServer only owns the table (for lifetime).

defmodule PRZMA.PzDb.SyncQueue do
  use GenServer
  require Logger

  @table :pzdb_sync_queue

  # ── PUBLIC API ─────────────────────────────────────────────────────────────

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @doc """
  Mark a table as needing sync after a successful local write.
  since_version is the Lance manifest version at time of enqueue.
  Concurrent-safe: uses ETS directly, not GenServer.call.
  """
  def enqueue(did, table_path, since_version) when is_binary(did) and is_binary(table_path) do
    now = System.monotonic_time(:millisecond)
    key = {did, table_path}

    case :ets.lookup(@table, key) do
      [{^key, existing}] ->
        # Keep the smallest since_version so we always sync from the oldest
        # unsynced point if multiple writes happen before the next sync run.
        new_since = min(existing.since_version, since_version)
        :ets.insert(@table, {key, %{existing |
          since_version:    new_since,
          pending_count:    existing.pending_count + 1,
          last_enqueued_at: now,
        }})
      [] ->
        :ets.insert(@table, {key, %{
          did:              did,
          table_path:       table_path,
          since_version:    since_version,
          pending_count:    1,
          last_enqueued_at: now,
        }})
    end
    :ok
  end

  @doc "Remove a table from the queue after a successful sync."
  def dequeue(did, table_path) do
    :ets.delete(@table, {did, table_path})
    :ok
  end

  @doc "All pending sync entries."
  def pending do
    :ets.tab2list(@table) |> Enum.map(fn {_k, v} -> v end)
  end

  @doc "Pending entries for a specific DID."
  def pending_for(did) do
    :ets.match_object(@table, {{did, :_}, :_})
    |> Enum.map(fn {_k, v} -> v end)
  end

  @doc "Number of distinct tables waiting for sync."
  def count do
    :ets.info(@table, :size)
  end

  @doc "Flush all entries — used in tests."
  def flush do
    :ets.delete_all_objects(@table)
    :ok
  end

  # ── GENSERVER — owns the ETS table ────────────────────────────────────────

  @impl true
  def init(_opts) do
    :ets.new(@table, [
      :named_table, :public, :set,
      {:write_concurrency, true},
      {:read_concurrency, true},
    ])
    {:ok, %{}}
  end
end
