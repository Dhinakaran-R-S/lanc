# test/przma/pzdb/integration_test.exs
#
# End-to-end integration tests for the full pzdb stack.
#
# ┌──────────────────────────────────────────────────────────────────────────┐
# │  Run with:  mix test --include integration                               │
# │             mix test.integration                                         │
# │                                                                          │
# │  Required env vars (see .env.test.example):                             │
# │    PRZMA_VAULT_BASE      = /tmp/przma_test_vaults   (or C:\Temp\...)    │
# │    PRZMA_REMOTE_BASE     = s3://perkeep/przma-test-vaults                │
# │    PZDB_S3_ENDPOINT      = https://in-maa-1.linodeobjects.com           │
# │    AWS_DEFAULT_REGION    = in-maa-1                                      │
# │    AWS_ACCESS_KEY_ID     = ...                                           │
# │    AWS_SECRET_ACCESS_KEY = ...                                           │
# │                                                                          │
# │  Also requires compiled NIF in priv/przma_nif_enterprise.so             │
# │  Build: cd przma-vault/przma-nif && cargo build --release               │
# │         cp target/release/libprzma_nif_enterprise.so ../../../priv/     │
# └──────────────────────────────────────────────────────────────────────────┘
#
# Three vault APIs under test:
#   Vault 1 — pzdb://local/   Local LanceDB on disk
#   Vault 2 — pzdb://s3/      Linode Object Storage via offline sync
#   Vault 3 — pzdb://cas/     BLAKE3 content-addressed blob storage

defmodule PRZMA.PzDb.IntegrationTest do
  use ExUnit.Case, async: false

  @moduletag :integration

  alias PRZMA.PzDb
  alias PRZMA.PzDb.{SyncQueue, SyncEngine, Dispatcher, Uri, Namespace}
  alias PRZMA.Calendar.NIF

  # ── TEST IDENTITY ────────────────────────────────────────────────────────────

  @instance_did  "did:web:przma-test-instance.przma.net"
  @did           "did:web:integration-test.przma.net"
  @did_safe      "integration-test.przma.net"
  @bucket        System.get_env("PRZMA_S3_BUCKET", "perkeep")
  @remote_base   System.get_env("PRZMA_REMOTE_BASE")
  @vault_base    System.get_env("PRZMA_VAULT_BASE",
                   System.tmp_dir!() |> Path.join("przma_integration_vaults"))

  # ── SAMPLE RECORDS ──────────────────────────────────────────────────────────

  defp event(id, title, starts_at \\ 1_748_000_000) do
    %{
      "id"         => id,
      "title"      => title,
      "starts_at"  => starts_at,
      "ends_at"    => starts_at + 3600,
      "deleted_at" => nil,
    }
  end

  defp entry(id, body) do
    %{
      "id"         => id,
      "body"       => body,
      "created_at" => System.os_time(:second),
      "deleted_at" => nil,
    }
  end

  defp message(id, text) do
    %{
      "id"         => id,
      "text"       => text,
      "sent_at"    => System.os_time(:second),
      "deleted_at" => nil,
    }
  end

  # ── SETUP ────────────────────────────────────────────────────────────────────

  setup_all do
    # Point the application at a clean temp directory for this test run
    test_base = Path.join(@vault_base, "run_#{System.os_time(:millisecond)}")
    File.mkdir_p!(test_base)
    Application.put_env(:przma, :vault, [base_path: test_base])

    on_exit(fn ->
      # Clean up local test data
      File.rm_rf!(test_base)
    end)

    {:ok, vault_base: test_base}
  end

  setup do
    :sys.replace_state(PRZMA.PzDb.HealthMonitor, fn _state ->
      %{
        circuit:            :closed,
        error_count:        0,
        error_window_start: System.os_time(:second),
        recovery_probes:    0,
        latency_samples:    [],
        total_writes:       0,
        total_errors:       0,
      }
    end)
    SyncEngine.set_online(true)
    SyncQueue.flush()
    :ok
  end

  # ══════════════════════════════════════════════════════════════════════════════
  # VAULT 1 — LOCAL LANCE  (pzdb://local/)
  # ══════════════════════════════════════════════════════════════════════════════

  describe "Vault 1 — Local LanceDB (pzdb://local/)" do
    @tag :nif_required
    test "provision vault creates all standard tables", %{vault_base: base} do
      Application.put_env(:przma, :vault, [base_path: base])

      assert {:ok, result} = PzDb.provision_vault(@did)
      assert result.tables_provisioned > 0

      # Idempotent — second call must not fail
      assert {:ok, _} = PzDb.provision_vault(@did)
    end

    @tag :nif_required
    test "write and read a calendar event (local vault)", %{vault_base: base} do
      Application.put_env(:przma, :vault, [base_path: base])

      uri = "pzdb://local/#{@did}/calendar/core/events/evt-local-001"
      rec = event("evt-local-001", "Team Standup", 1_748_100_000)

      assert {:ok, wr} = PzDb.write(uri, rec, encrypt: false)
      assert wr["version"] >= 1
      assert wr["record_id"] == "evt-local-001"

      assert {:ok, rr} = PzDb.read(uri, skip_cache: true)
      assert rr.found == true
      assert rr.record["id"]    == "evt-local-001"
      assert rr.record["title"] == "Team Standup"
    end

    @tag :nif_required
    test "batch write multiple events", %{vault_base: base} do
      Application.put_env(:przma, :vault, [base_path: base])

      table_uri = "pzdb://local/#{@did}/calendar/core/events/batch-placeholder"
      records   = Enum.map(1..5, fn i ->
        event("evt-batch-#{i}", "Batch event #{i}", 1_748_000_000 + i * 3600)
      end)

      assert {:ok, result} = PzDb.batch_write(table_uri, records, encrypt: false)
      assert result["count"] == 5
    end

    @tag :nif_required
    test "soft-delete stamps deleted_at", %{vault_base: base} do
      Application.put_env(:przma, :vault, [base_path: base])

      uri = "pzdb://local/#{@did}/vault/core/entries/entry-del-001"
      rec = entry("entry-del-001", "To be deleted")

      assert {:ok, _} = PzDb.write(uri, rec, encrypt: false)
      assert {:ok, _} = PzDb.delete(uri, @did)

      # Read should return not-found (deleted_at is set, query filters it)
      # OR return the record with deleted_at != nil depending on filter
      assert {:ok, rr} = PzDb.read(uri, skip_cache: true)
      if rr.found do
        assert rr.record["deleted_at"] != nil
      end
    end

    @tag :nif_required
    test "query with SQL filter returns only matching records", %{vault_base: base} do
      Application.put_env(:przma, :vault, [base_path: base])

      table_uri = "pzdb://local/#{@did}/calendar/core/events/q-placeholder"

      # Write events at different timestamps
      Enum.each(1..4, fn i ->
        ts  = 1_748_000_000 + i * 86_400   # 1 day apart
        uri = "pzdb://local/#{@did}/calendar/core/events/evt-q-#{i}"
        PzDb.write(uri, event("evt-q-#{i}", "Event #{i}", ts), encrypt: false)
      end)

      # Query: events after the 2nd day
      cutoff = 1_748_000_000 + 2 * 86_400
      assert {:ok, result} = PzDb.query(table_uri,
        filter: "starts_at > #{cutoff}",
        limit:  100
      )
      records = result["records"] || []
      # Should return events 3 and 4 only
      assert length(records) >= 2
      Enum.each(records, fn r ->
        assert r["starts_at"] > cutoff
      end)
    end

    @tag :nif_required
    test "concurrent writes to the same table are serialised safely", %{vault_base: base} do
      Application.put_env(:przma, :vault, [base_path: base])

      tasks = Enum.map(1..20, fn i ->
        Task.async(fn ->
          uri = "pzdb://local/#{@did}/chat/core/messages/msg-concurrent-#{i}"
          PzDb.write(uri, message("msg-concurrent-#{i}", "Message #{i}"), encrypt: false)
        end)
      end)

      results = Task.await_many(tasks, 30_000)
      succeeded = Enum.count(results, &match?({:ok, _}, &1))
      assert succeeded >= 15, "at least 15/20 concurrent writes should succeed, got #{succeeded}"
    end

    @tag :nif_required
    test "version increases with each write", %{vault_base: base} do
      Application.put_env(:przma, :vault, [base_path: base])

      uri = "pzdb://local/#{@did}/vault/core/entries/ver-track"
      rec = entry("ver-track", "initial body")

      assert {:ok, wr1} = PzDb.write(uri, rec, encrypt: false)
      assert {:ok, wr2} = PzDb.write(uri, Map.put(rec, "body", "updated body"), encrypt: false)

      assert wr2["version"] > wr1["version"]
    end

    @tag :nif_required
    test "read cache returns same version", %{vault_base: base} do
      Application.put_env(:przma, :vault, [base_path: base])

      uri = "pzdb://local/#{@did}/vault/core/entries/cache-check"
      rec = entry("cache-check", "cache me")
      assert {:ok, _} = PzDb.write(uri, rec, encrypt: false)

      # First read warms cache
      assert {:ok, r1} = PzDb.read(uri)
      # Second read may hit cache
      assert {:ok, r2} = PzDb.read(uri)
      # Version must be consistent
      assert r1.version == r2.version
      assert r1.record["id"] == "cache-check"
    end
  end

  # ══════════════════════════════════════════════════════════════════════════════
  # VAULT 2 — OFFLINE SYNC → LINODE S3  (pzdb://local/ → s3://)
  # ══════════════════════════════════════════════════════════════════════════════

  describe "Vault 2 — Offline sync to Linode S3" do
    setup do
      unless @remote_base do
        # Skip all tests in this describe if PRZMA_REMOTE_BASE is not set
        IO.puts("\n  [SKIP] PRZMA_REMOTE_BASE not set — skipping S3 sync tests")
      end
      :ok
    end

    @tag :nif_required
    test "offline writes accumulate in SyncQueue (not lost)", %{vault_base: base} do
      Application.put_env(:przma, :vault, [base_path: base])
      SyncEngine.set_online(false)
      :timer.sleep(100)

      # Write 5 events to the same table
      Enum.each(1..5, fn i ->
        uri = "pzdb://local/#{@did}/calendar/core/events/offline-evt-#{i}"
        PzDb.write(uri, event("offline-evt-#{i}", "Offline #{i}"), encrypt: false)
      end)

      # Same table → single queue entry, pending_count = 5
      entries = SyncQueue.pending_for(@did)
      assert length(entries) == 1
      entry = hd(entries)
      assert entry.pending_count == 5
      assert entry.table_path =~ "calendar_core_events"
    end

    @tag :nif_required
    test "different tables produce separate queue entries", %{vault_base: base} do
      Application.put_env(:przma, :vault, [base_path: base])
      SyncEngine.set_online(false)
      :timer.sleep(50)

      PzDb.write(
        "pzdb://local/#{@did}/calendar/core/events/multi-t-1",
        event("multi-t-1", "Event"),
        encrypt: false
      )
      PzDb.write(
        "pzdb://local/#{@did}/vault/core/entries/multi-t-2",
        entry("multi-t-2", "Entry"),
        encrypt: false
      )

      entries = SyncQueue.pending_for(@did)
      paths   = Enum.map(entries, & &1.table_path)
      assert Enum.any?(paths, &String.contains?(&1, "events"))
      assert Enum.any?(paths, &String.contains?(&1, "entries"))
    end

    @tag :nif_required
    @tag :s3
    test "sync drains queue and pushes to Linode", %{vault_base: base} do
      if @remote_base do
      Application.put_env(:przma, :vault, [base_path: base])
      Application.put_env(:przma, :sync, [remote_base: @remote_base])
      SyncEngine.set_online(false)
      :timer.sleep(50)

      # Write events locally (offline)
      events_written = Enum.map(1..3, fn i ->
        id  = "sync-evt-#{System.os_time(:millisecond)}-#{i}"
        uri = "pzdb://local/#{@did}/calendar/core/events/#{id}"
        PzDb.write(uri, event(id, "Sync test #{i}"), encrypt: false)
        id
      end)
      assert length(events_written) == 3
      assert SyncQueue.count() >= 1

      # Trigger sync — transitions to online and drains queue
      SyncEngine.set_online(true)
      # Allow async sync to complete (may take a few seconds for S3)
      :timer.sleep(10_000)

      # Queue should be empty after successful sync
      remaining = SyncQueue.pending_for(@did)
      assert remaining == [],
        "Expected empty queue after sync, got: #{inspect(remaining)}"
      end  # if @remote_base
    end

    @tag :nif_required
    @tag :s3
    test "sync is idempotent — running twice does not error", %{vault_base: base} do
      if @remote_base do
      Application.put_env(:przma, :vault, [base_path: base])
      Application.put_env(:przma, :sync, [remote_base: @remote_base])

      id  = "idempotent-#{System.os_time(:millisecond)}"
      uri = "pzdb://local/#{@did}/vault/core/entries/#{id}"
      PzDb.write(uri, entry(id, "Idempotent test"), encrypt: false)

      table_path = "#{@did_safe}_vault_core_entries"

      # First sync
      assert {:ok, r1} = NIF.pzdb_sync_table(base, @remote_base, table_path, 0)
      result1 = Jason.decode!(r1)
      assert result1["rows_synced"] >= 1

      # Second sync — no new local data, should skip or sync 0 rows
      assert {:ok, r2} = NIF.pzdb_sync_table(base, @remote_base, table_path,
        result1["local_version"])
      result2 = Jason.decode!(r2)
      assert result2["skipped"] == true or result2["rows_synced"] == 0
      end  # if @remote_base
    end

    @tag :nif_required
    @tag :s3
    test "failed sync leaves entry in queue for retry" do
      SyncQueue.flush()
      bad_remote = "s3://nonexistent-bucket-przma-xyz/vaults"

      SyncQueue.enqueue(@did, "#{@did_safe}_calendar_core_events", 0)
      assert SyncQueue.count() >= 1

      # Attempt sync to a bucket that doesn't exist
      result = NIF.pzdb_sync_table(
        @vault_base, bad_remote, "#{@did_safe}_calendar_core_events", 0
      )
      # Should return an error, not crash
      assert match?({:error, _}, result)

      # Entry must still be in the queue
      assert SyncQueue.count() >= 1
    end

    @tag :nif_required
    @tag :s3
    test "read delta shows records added since version", %{vault_base: base} do
      Application.put_env(:przma, :vault, [base_path: base])

      table_path = "#{@did_safe}_calendar_core_events"

      # Write first record and capture version
      id1  = "delta-#{System.os_time(:millisecond)}-1"
      uri1 = "pzdb://local/#{@did}/calendar/core/events/#{id1}"
      assert {:ok, wr1} = PzDb.write(uri1, event(id1, "Before version"), encrypt: false)
      v1 = wr1["version"]

      # Write second record
      id2  = "delta-#{System.os_time(:millisecond)}-2"
      uri2 = "pzdb://local/#{@did}/calendar/core/events/#{id2}"
      assert {:ok, _} = PzDb.write(uri2, event(id2, "After version"), encrypt: false)

      # Read delta: only records after v1
      assert {:ok, json} = NIF.pzdb_read_delta(base, table_path, v1, 50)
      result = Jason.decode!(json)
      ids = Enum.map(result["records"] || [], & &1["id"])
      assert id2 in ids
    end
  end

  # ══════════════════════════════════════════════════════════════════════════════
  # VAULT 3 — CAS  (pzdb://cas/)
  # ══════════════════════════════════════════════════════════════════════════════

  describe "Vault 3 — CAS blob storage (pzdb://cas/)" do
    @tag :nif_required
    test "store binary blob and retrieve by hash", %{vault_base: base} do
      Application.put_env(:przma, :vault, [base_path: base])

      # Arrow IPC buffer simulation — any binary works
      blob = :crypto.strong_rand_bytes(512)

      assert {:ok, hash} = NIF.pzdb_cas_store(base, blob)
      assert byte_size(hash) == 64
      assert String.match?(hash, ~r/\A[0-9a-f]{64}\z/)

      assert {:ok, retrieved} = NIF.pzdb_cas_lookup(base, hash)
      assert retrieved == blob
    end

    @tag :nif_required
    test "same content always produces the same hash (content-addressed)", %{vault_base: base} do
      Application.put_env(:przma, :vault, [base_path: base])

      data = "PRZMA vault content — deterministic"

      assert {:ok, h1} = NIF.pzdb_cas_store(base, data)
      assert {:ok, h2} = NIF.pzdb_cas_store(base, data)
      assert h1 == h2
    end

    @tag :nif_required
    test "different content produces different hashes", %{vault_base: base} do
      Application.put_env(:przma, :vault, [base_path: base])

      assert {:ok, h1} = NIF.pzdb_cas_store(base, "content A")
      assert {:ok, h2} = NIF.pzdb_cas_store(base, "content B")
      assert h1 != h2
    end

    @tag :nif_required
    test "store is idempotent — no duplicate files", %{vault_base: base} do
      Application.put_env(:przma, :vault, [base_path: base])

      data = :crypto.strong_rand_bytes(128)
      assert {:ok, h} = NIF.pzdb_cas_store(base, data)

      # Count files in CAS directory
      shard    = String.slice(h, 0, 2)
      cas_path = Path.join([base, "cas", shard])
      count_before = cas_path |> File.ls!() |> length()

      # Store again
      assert {:ok, ^h} = NIF.pzdb_cas_store(base, data)

      count_after = cas_path |> File.ls!() |> length()
      assert count_after == count_before
    end

    @tag :nif_required
    test "pzdb://cas/ URI parses correctly" do
      hash = String.duplicate("a", 64)
      uri  = "pzdb://cas/#{hash}"

      assert {:ok, parsed} = Uri.parse(uri)
      assert parsed.backend == :cas
      assert parsed.hash    == hash
      assert parsed.table_path == ""
      assert parsed.record_id  == nil
    end

    @tag :nif_required
    test "Dispatcher.cas_store and cas_lookup roundtrip", %{vault_base: base} do
      Application.put_env(:przma, :vault, [base_path: base])

      payload = Jason.encode!(%{"id" => "test", "data" => "roundtrip"})
      assert {:ok, hash}      = Dispatcher.cas_store(payload)
      assert {:ok, retrieved} = Dispatcher.cas_lookup(hash)
      assert retrieved == payload
    end

    @tag :nif_required
    test "cas_lookup returns not_found for unknown hash", %{vault_base: base} do
      Application.put_env(:przma, :vault, [base_path: base])

      bad_hash = String.duplicate("0", 64)
      assert {:error, "not_found"} = NIF.pzdb_cas_lookup(base, bad_hash)
    end

    @tag :nif_required
    test "cas_lookup rejects invalid hash" do
      assert {:error, _} = NIF.pzdb_cas_lookup(@vault_base, "tooshort")
      assert {:error, _} = NIF.pzdb_cas_lookup(@vault_base, String.duplicate("z", 64))
    end

    @tag :nif_required
    test "CAS URI resolves to Dispatcher.cas_lookup", %{vault_base: base} do
      Application.put_env(:przma, :vault, [base_path: base])

      data = "CAS vault integration"
      assert {:ok, hash} = Dispatcher.cas_store(data)

      uri = "pzdb://cas/#{hash}"
      assert {:ok, retrieved} = Dispatcher.read(uri)
      assert retrieved == data
    end
  end

  # ══════════════════════════════════════════════════════════════════════════════
  # INDEXING — query and filter
  # ══════════════════════════════════════════════════════════════════════════════

  describe "Indexing and querying" do
    @tag :nif_required
    test "query without filter returns all active records", %{vault_base: base} do
      Application.put_env(:przma, :vault, [base_path: base])
      did  = "did:web:query-test.przma.net"
      tbl  = "pzdb://local/#{did}/calendar/core/events/qall-placeholder"

      # Write 5 records
      Enum.each(1..5, fn i ->
        uri = "pzdb://local/#{did}/calendar/core/events/qall-#{i}"
        PzDb.write(uri, event("qall-#{i}", "Query all #{i}"), encrypt: false)
      end)

      assert {:ok, result} = PzDb.query(tbl, limit: 100)
      records = result["records"] || []
      assert length(records) >= 5
    end

    @tag :nif_required
    test "filter by timestamp range", %{vault_base: base} do
      Application.put_env(:przma, :vault, [base_path: base])
      did = "did:web:filter-test.przma.net"
      tbl = "pzdb://local/#{did}/calendar/core/events/qfilter-placeholder"

      now = 1_748_000_000
      Enum.each(1..6, fn i ->
        ts  = now + i * 3_600   # 1 hour apart
        uri = "pzdb://local/#{did}/calendar/core/events/qf-#{i}"
        PzDb.write(uri, event("qf-#{i}", "Event #{i}", ts), encrypt: false)
      end)

      # Filter: starts_at > now + 3 hours (records 4, 5, 6)
      cutoff = now + 3 * 3_600
      assert {:ok, result} = PzDb.query(tbl,
        filter: "starts_at > #{cutoff}",
        limit: 50
      )
      records = result["records"] || []
      assert length(records) == 3
      Enum.each(records, fn r ->
        assert r["starts_at"] > cutoff
      end)
    end

    @tag :nif_required
    test "limit parameter is respected", %{vault_base: base} do
      Application.put_env(:przma, :vault, [base_path: base])
      did = "did:web:limit-test.przma.net"
      tbl = "#{did}/calendar/core/events/qlimit-placeholder"

      Enum.each(1..10, fn i ->
        uri = "pzdb://local/#{did}/calendar/core/events/qlim-#{i}"
        PzDb.write(uri, event("qlim-#{i}", "Limit #{i}"), encrypt: false)
      end)

      assert {:ok, result} = PzDb.query(tbl, limit: 3)
      records = result["records"] || []
      assert length(records) <= 3
    end

    @tag :nif_required
    test "query returns empty list for non-matching filter", %{vault_base: base} do
      Application.put_env(:przma, :vault, [base_path: base])
      did = "did:web:empty-filter.przma.net"
      tbl = "#{did}/calendar/core/events/qempty-placeholder"

      uri = "pzdb://local/#{did}/calendar/core/events/qempty-1"
      PzDb.write(uri, event("qempty-1", "Only event", 1_000_000), encrypt: false)

      # Filter that matches nothing
      assert {:ok, result} = PzDb.query(tbl,
        filter: "starts_at > 9999999999",
        limit: 50
      )
      assert (result["records"] || []) == []
    end
  end

  # ══════════════════════════════════════════════════════════════════════════════
  # DATA SECURITY — namespace hashing, URI security, field isolation
  # ══════════════════════════════════════════════════════════════════════════════

  describe "Data security" do
    @tag :nif_required
    test "namespace_hash is deterministic" do
      assert {:ok, h1} = NIF.pzdb_namespace_hash(@did, 16)
      assert {:ok, h2} = NIF.pzdb_namespace_hash(@did, 16)
      assert h1 == h2
      assert byte_size(h1) == 16
      assert String.match?(h1, ~r/\A[0-9a-f]{16}\z/)
    end

    @tag :nif_required
    test "different DIDs produce different namespace hashes" do
      assert {:ok, h1} = NIF.pzdb_namespace_hash("did:web:alice.przma.net", 16)
      assert {:ok, h2} = NIF.pzdb_namespace_hash("did:web:bob.przma.net", 16)
      assert h1 != h2
    end

    @tag :nif_required
    test "inst_hash (12 chars) and user_hash (16 chars) are correct length" do
      assert {:ok, inst} = NIF.pzdb_namespace_hash(@instance_did, 12)
      assert {:ok, user} = NIF.pzdb_namespace_hash(@did, 16)
      assert byte_size(inst) == 12
      assert byte_size(user) == 16
    end

    @tag :nif_required
    test "pzdb_build_s3_uri embeds deterministic hashes" do
      assert {:ok, uri} = NIF.pzdb_build_s3_uri(@bucket, @instance_did, @did)
      assert String.starts_with?(uri, "s3://#{@bucket}/")

      parts = String.split(uri, "/")
      assert length(parts) >= 5
      inst_hash = Enum.at(parts, 3)
      user_hash = Enum.at(parts, 4)
      assert byte_size(inst_hash) == 12
      assert byte_size(user_hash) == 16

      # Deterministic: same call returns same URI
      assert {:ok, ^uri} = NIF.pzdb_build_s3_uri(@bucket, @instance_did, @did)
    end

    @tag :nif_required
    test "pzdb://s3/ URI resolves to correct connect_uri and table_path" do
      {:ok, inst_h} = NIF.pzdb_namespace_hash(@instance_did, 12)
      {:ok, user_h} = NIF.pzdb_namespace_hash(@did, 16)

      s3_uri = "pzdb://s3/#{@bucket}/#{inst_h}/#{user_h}/#{@did}/calendar/core/events/evt-001"

      assert {:ok, parsed} = Uri.parse(s3_uri)
      assert parsed.backend  == :s3
      assert parsed.bucket   == @bucket
      assert parsed.inst_hash == inst_h
      assert parsed.user_hash == user_h
      assert parsed.table_path == "#{@did_safe}_calendar_core_events"
      assert parsed.record_id  == "evt-001"
      assert Uri.connect_uri(parsed, "/ignored") == "s3://#{@bucket}/#{inst_h}/#{user_h}"
    end

    @tag :nif_required
    test "pzdb://flight/ URI parses correctly but returns not_implemented" do
      uri = "pzdb://flight/db.przma.net:50051/prod/#{@did}/calendar/core/events/e1"

      assert {:ok, parsed} = Uri.parse(uri)
      assert parsed.backend    == :flight
      assert parsed.table_path == "#{@did_safe}_calendar_core_events"
      assert parsed.record_id  == "e1"

      # Dispatcher rejects flight writes
      assert {:error, :not_implemented} = Dispatcher.upsert(
        uri, Jason.encode!(%{"id" => "e1"}), Jason.encode!(["id"])
      )
    end

    @tag :nif_required
    test "CAS URI is write-protected from pzdb.ex write/3" do
      hash = String.duplicate("a", 64)
      cas_uri = "pzdb://cas/#{hash}"

      result = PzDb.write(cas_uri, %{"id" => "x"})
      assert match?({:error, :invalid_operation_for_cas}, result)
    end

    @tag :nif_required
    test "DID data isolation — different DIDs cannot access each other's tables",
        %{vault_base: base} do
      Application.put_env(:przma, :vault, [base_path: base])

      # Write to alice's vault
      alice_uri = "pzdb://local/did:web:alice.przma.net/vault/core/entries/alice-secret"
      PzDb.write(alice_uri, entry("alice-secret", "Alice private data"), encrypt: false)

      # Bob's URI points to a different table path — alice's data is not there
      bob_uri = "pzdb://local/did:web:bob.przma.net/vault/core/entries/alice-secret"
      assert {:ok, rr} = PzDb.read(bob_uri, skip_cache: true)
      assert rr.found == false
    end

    @tag :nif_required
    test "write version increases monotonically under concurrent writes", %{vault_base: base} do
      Application.put_env(:przma, :vault, [base_path: base])
      did = "did:web:mono-test.przma.net"

      results = 1..10
        |> Enum.map(fn i ->
          Task.async(fn ->
            uri = "pzdb://local/#{did}/vault/core/entries/mono-#{i}"
            PzDb.write(uri, entry("mono-#{i}", "Monotonic #{i}"), encrypt: false)
          end)
        end)
        |> Task.await_many(15_000)

      versions = results
        |> Enum.filter(&match?({:ok, _}, &1))
        |> Enum.map(fn {:ok, wr} -> wr["version"] end)

      # All versions must be unique (no two writes get the same Lance version)
      assert length(Enum.uniq(versions)) == length(versions)
    end
  end

  # ══════════════════════════════════════════════════════════════════════════════
  # URI PARSING — all four backends
  # ══════════════════════════════════════════════════════════════════════════════

  describe "URI parsing — all backends" do
    test "pzdb://local/ explicit backend" do
      uri = "pzdb://local/#{@did}/calendar/core/events/e1"
      assert {:ok, p} = Uri.parse(uri)
      assert p.backend     == :local
      assert p.did         == @did
      assert p.table_path  == "#{@did_safe}_calendar_core_events"
      assert p.record_id   == "e1"
    end

    test "legacy pzdb://{did}/... format (backward compat)" do
      uri = "pzdb://#{@did}/calendar/core/events/e2"
      assert {:ok, p} = Uri.parse(uri)
      assert p.backend    == :local
      assert p.record_id  == "e2"
    end

    test "pzdb://s3/ with 12+16 char hashes" do
      inst = String.duplicate("a", 12)
      user = String.duplicate("b", 16)
      uri  = "pzdb://s3/#{@bucket}/#{inst}/#{user}/#{@did}/vault/core/entries/en1"
      assert {:ok, p} = Uri.parse(uri)
      assert p.backend    == :s3
      assert p.bucket     == @bucket
      assert p.inst_hash  == inst
      assert p.user_hash  == user
      assert p.table_path == "#{@did_safe}_vault_core_entries"
      assert p.record_id  == "en1"
    end

    test "pzdb://s3/ rejects wrong hash lengths" do
      assert {:error, _} = Uri.parse(
        "pzdb://s3/#{@bucket}/short/#{String.duplicate("b", 16)}/#{@did}/c/c/t/r"
      )
      assert {:error, _} = Uri.parse(
        "pzdb://s3/#{@bucket}/#{String.duplicate("a", 12)}/short/#{@did}/c/c/t/r"
      )
    end

    test "pzdb://flight/ parses host, port, namespace" do
      uri = "pzdb://flight/lance.przma.net:50051/prod/#{@did}/chat/core/messages/m1"
      assert {:ok, p} = Uri.parse(uri)
      assert p.backend   == :flight
      assert p.host      == "lance.przma.net"
      assert p.port      == 50051
      assert p.namespace == "prod"
      assert p.record_id == "m1"
    end

    test "pzdb://cas/ parses 64-char BLAKE3 hash" do
      hash = String.duplicate("f", 64)
      uri  = "pzdb://cas/#{hash}"
      assert {:ok, p} = Uri.parse(uri)
      assert p.backend    == :cas
      assert p.hash       == hash
      assert p.table_path == ""
      assert p.record_id  == nil
    end

    test "pzdb://cas/ rejects invalid hash" do
      assert {:error, _} = Uri.parse("pzdb://cas/tooshort")
      assert {:error, _} = Uri.parse("pzdb://cas/#{String.duplicate("Z", 64)}")
    end

    test "unknown backend returns error" do
      assert {:error, :unknown_backend} = Uri.parse("pzdb://grpc/somewhere")
    end

    test "non-pzdb URI returns not_pzdb error" do
      assert {:error, {:not_pzdb, _}} = Uri.parse("https://przma.net/vault/data")
    end

    @tag :nif_required
    test "pzdb_resolve_uri NIF returns correct JSON" do
      base = "/var/przma/vaults"
      uri  = "pzdb://local/#{@did}/calendar/core/events/e99"

      assert {:ok, json} = NIF.pzdb_resolve_uri(uri, base)
      parsed = Jason.decode!(json)
      assert parsed["backend"]     == "local"
      assert parsed["connect_uri"] == base
      assert parsed["table_path"]  == "#{@did}/calendar/core/events"
      assert parsed["record_id"]   == "e99"
    end

    @tag :nif_required
    test "pzdb_resolve_uri for S3 URI" do
      inst_h = String.duplicate("a", 12)
      user_h = String.duplicate("b", 16)
      uri    = "pzdb://s3/#{@bucket}/#{inst_h}/#{user_h}/#{@did}/calendar/core/events/e1"

      assert {:ok, json} = NIF.pzdb_resolve_uri(uri, "/unused")
      parsed = Jason.decode!(json)
      assert parsed["backend"]     == "s3"
      assert parsed["connect_uri"] == "s3://#{@bucket}/#{inst_h}/#{user_h}"
      assert parsed["table_path"]  == "#{@did}/calendar/core/events"
      assert parsed["record_id"]   == "e1"
    end
  end

  # ══════════════════════════════════════════════════════════════════════════════
  # SYNC ENGINE STATUS
  # ══════════════════════════════════════════════════════════════════════════════

  describe "SyncEngine lifecycle" do
    test "status map is well-formed" do
      status = SyncEngine.status()
      assert is_map(status)
      assert is_boolean(status.online)
      assert is_integer(status.pending_tables)
      assert is_integer(status.syncs_completed)
      assert is_integer(status.syncs_failed)
    end

    test "trigger_sync on unknown DID is a no-op (does not crash)" do
      SyncEngine.set_online(false)
      :timer.sleep(50)
      assert :ok = SyncEngine.trigger_sync("did:web:nobody.przma.net")
      :timer.sleep(50)
    end

    test "set_online false/true transitions are idempotent" do
      SyncEngine.set_online(false)
      :timer.sleep(50)
      SyncEngine.set_online(false)
      :timer.sleep(50)
      assert SyncEngine.status().online == false

      SyncEngine.set_online(true)
      :timer.sleep(50)
      SyncEngine.set_online(true)
      :timer.sleep(50)
      assert SyncEngine.status().online == true
    end
  end
end
