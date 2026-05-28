# lib/przma/pzdb/sync_engine.ex
#
# Offline-first sync orchestrator.
#
# Responsibilities:
#   1. Track whether remote storage is reachable (online/offline state).
#   2. Drain the SyncQueue whenever the node transitions online.
#   3. Probe remote storage periodically to detect reconnection.
#   4. Execute table syncs concurrently (bounded by @sync_concurrency).
#
# Sync pipeline per table:
#   SyncQueue.pending_for(did) → NIF.pzdb_sync_table(local, remote, path, since_v) →
#   SyncQueue.dequeue(did, path) on success → telemetry emit
#
# The remote_base is read at runtime from application config so it can be
# set per deployment mode without recompiling:
#
#   config :przma, sync: [remote_base: "s3://my-bucket/vaults"]   # BYOS / cloud
#   config :przma, sync: [remote_base: "/mnt/backup/vaults"]      # OwnDomain testing
#
# When remote_base is nil (default) the engine is a no-op — all writes stay
# local and the queue accumulates until config is provided.

defmodule PRZMA.PzDb.SyncEngine do
  use GenServer
  require Logger

  alias PRZMA.PzDb.SyncQueue
  alias PRZMA.PzDb.Namespace
  alias PRZMA.Calendar.NIF

  @probe_interval_ms  30_000    # check remote every 30 s
  @sync_concurrency       5     # simultaneous table syncs
  @sync_timeout_ms  120_000     # 2 min per table (large tables)

  @base_path Application.compile_env(:przma, [:vault, :base_path], "/var/przma/vaults")

  defp vault_base_path do
    Application.get_env(:przma, :vault, [])
    |> Keyword.get(:base_path, @base_path)
  end

  # ── PUBLIC API ─────────────────────────────────────────────────────────────

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @doc "Trigger sync for all pending tables belonging to a DID."
  def trigger_sync(did) do
    GenServer.cast(__MODULE__, {:sync_did, did})
  end

  @doc "Trigger sync for all pending tables across all DIDs."
  def sync_all do
    GenServer.cast(__MODULE__, :sync_all)
  end

  @doc "Notify the engine that storage just came back online (called by HealthMonitor)."
  def set_online(online?) when is_boolean(online?) do
    GenServer.cast(__MODULE__, {:set_online, online?})
  end

  @doc "Current engine status map."
  def status do
    GenServer.call(__MODULE__, :status)
  end

  # ── GENSERVER ──────────────────────────────────────────────────────────────

  @impl true
  def init(_opts) do
    schedule_probe()
    {:ok, %{
      online:          false,
      syncing:         false,
      syncs_completed: 0,
      syncs_failed:    0,
      last_sync_at:    nil,
    }}
  end

  @impl true
  def handle_cast({:sync_did, did}, state) do
    if state.online and not is_nil(remote_base()) and not state.syncing do
      spawn_sync(SyncQueue.pending_for(did), state)
    else
      {:noreply, state}
    end
  end

  def handle_cast(:sync_all, state) do
    if state.online and not is_nil(remote_base()) and not state.syncing do
      spawn_sync(SyncQueue.pending(), state)
    else
      Logger.debug("SyncEngine: sync_all deferred (offline, no remote, or already syncing)")
      {:noreply, state}
    end
  end

  def handle_cast({:set_online, true}, state) do
    Logger.info("SyncEngine: storage online — draining sync queue",
      pending_tables: SyncQueue.count())
    spawn_sync(SyncQueue.pending(), %{state | online: true})
  end

  def handle_cast({:set_online, false}, state) do
    Logger.info("SyncEngine: storage offline — writes will queue locally")
    {:noreply, %{state | online: false}}
  end

  # Sent by the sync Task when it finishes
  def handle_cast({:sync_done, completed, failed}, state) do
    {:noreply, %{state |
      syncing:         false,
      syncs_completed: state.syncs_completed + completed,
      syncs_failed:    state.syncs_failed + failed,
      last_sync_at:    System.os_time(:second),
    }}
  end

  @impl true
  def handle_call(:status, _from, state) do
    {:reply, %{
      online:          state.online,
      pending_tables:  SyncQueue.count(),
      syncs_completed: state.syncs_completed,
      syncs_failed:    state.syncs_failed,
      last_sync_at:    state.last_sync_at,
      remote_base:     remote_base(),
    }, state}
  end

  @impl true
  def handle_info(:probe, state) do
    new_state = case probe_remote() do
      :ok when not state.online ->
        Logger.info("SyncEngine: remote reachable — coming online")
        %{state | online: true}

      :ok ->
        state

      {:error, _reason} when state.online ->
        Logger.warning("SyncEngine: remote unreachable — going offline")
        %{state | online: false}

      {:error, _reason} ->
        state
    end
    schedule_probe()

    # Drain any accumulated queue on every probe tick while online
    if new_state.online and not new_state.syncing and not is_nil(remote_base()) do
      spawn_sync(SyncQueue.pending(), new_state)
    else
      {:noreply, new_state}
    end
  end

  # ── PRIVATE ────────────────────────────────────────────────────────────────

  # Spawn a Task to do the actual sync work so the GenServer stays responsive.
  defp spawn_sync([], state), do: {:noreply, state}
  defp spawn_sync(entries, state) do
    me     = self()
    remote = remote_base()
    Logger.info("SyncEngine: syncing #{length(entries)} tables")
    Task.start(fn ->
      {c, f} = run_sync(entries, remote)
      GenServer.cast(me, {:sync_done, c, f})
    end)
    {:noreply, %{state | syncing: true}}
  end

  defp run_sync(entries, remote) do
    entries
    |> Task.async_stream(
        fn entry ->
          sync_one_table(entry.did, entry.table_path, entry.since_version, remote)
        end,
        max_concurrency: @sync_concurrency,
        timeout:         @sync_timeout_ms,
        on_timeout:      :kill_task
      )
    |> Enum.reduce({0, 0}, fn
        {:ok, {:ok, result}}, {ok, err} ->
          SyncQueue.dequeue(result.did, result.table_path)
          emit_sync_ok(result)
          {ok + 1, err}

        {:ok, {:error, reason}}, {ok, err} ->
          Logger.warning("SyncEngine: table sync failed", reason: inspect(reason))
          {ok, err + 1}

        {:exit, :timeout}, {ok, err} ->
          Logger.warning("SyncEngine: table sync timed out")
          {ok, err + 1}

        _, {ok, err} ->
          {ok, err}
      end)
  end

  defp sync_one_table(_did, _table_path, _since_version, nil), do: {:error, :no_remote}
  defp sync_one_table(did, table_path, since_version, remote_base) do
    effective_remote = resolve_remote(remote_base, did)
    case NIF.pzdb_sync_table(vault_base_path(), effective_remote, table_path, since_version) do
      {:ok, json} ->
        result = Jason.decode!(json, keys: :atoms)
        {:ok, Map.merge(result, %{did: did, table_path: table_path})}

      {:error, msg} ->
        Logger.warning("SyncEngine: NIF pzdb_sync_table failed",
          did: did, table: table_path, reason: msg)
        {:error, msg}
    end
  end

  # For S3 remotes, inject the {inst_hash[12]}/{user_hash[16]} namespace so each
  # instance×user pair gets isolated storage. Local paths are used as-is.
  defp resolve_remote("s3://" <> _ = remote, user_did) do
    bucket = remote |> String.trim_leading("s3://") |> String.split("/") |> hd()
    instance_did = Application.get_env(:przma, :instance_did, "did:web:przma.app")
    Namespace.s3_connect_uri(bucket, instance_did, user_did)
  end
  defp resolve_remote(remote, _user_did), do: remote

  defp probe_remote do
    case remote_base() do
      nil ->
        {:error, :not_configured}

      base when is_binary(base) ->
        if String.starts_with?(base, "s3://") do
          # Phase 5: probe S3 with a lightweight HeadObject / ListBuckets call.
          # For now we optimistically report the S3 path as reachable so the
          # engine transitions online and attempts syncs. Sync failures are
          # caught per-table and retried on the next probe interval.
          :ok
        else
          case File.stat(base) do
            {:ok, %{type: :directory}} -> :ok
            {:ok, _}                   -> {:error, :not_a_directory}
            {:error, reason}           -> {:error, reason}
          end
        end
    end
  end

  defp remote_base do
    Application.get_env(:przma, :sync, []) |> Keyword.get(:remote_base)
  end

  defp schedule_probe do
    Process.send_after(self(), :probe, @probe_interval_ms)
  end

  defp emit_sync_ok(result) do
    :telemetry.execute(
      [:pzdb, :sync, :ok],
      %{rows_synced: result[:rows_synced] || 0,
        duration_ms: result[:duration_ms] || 0},
      %{table_path: result[:table_path] || ""}
    )
  end
end
