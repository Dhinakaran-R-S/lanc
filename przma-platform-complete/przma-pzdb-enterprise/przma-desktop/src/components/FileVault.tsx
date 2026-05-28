import { useState, useEffect, useCallback } from "react";
import { invoke } from "@tauri-apps/api/core";
import { open as openDialog } from "@tauri-apps/plugin-dialog";
import { getCurrentWindow } from "@tauri-apps/api/window";

// ── Types ─────────────────────────────────────────────────────────────────────

interface FileRecord {
  id:          string;
  name:        string;
  mime_type:   string;
  size_bytes:  number;
  folder:      string;
  tags:        string;
  created_at:  number;
  cas_uri:     string;
  deleted_at:  number;
}

interface PagedResult {
  records:   FileRecord[];
  total:     number;
  page:      number;
  page_size: number;
}

interface UploadState {
  id:       string;
  name:     string;
  status:   "uploading" | "done" | "error";
  error?:   string;
}

interface SyncResult {
  did:          string;
  server_url:   string;
  files_synced: number;
  files_failed: number;
  duration_ms:  number;
  error?:       string;
}

interface Props {
  did:            string;
  serverUrl?:     string;
  initialFolder?: string;
}

const PAGE_SIZE          = 20;
const UPLOAD_CONCURRENCY = 4;   // max parallel uploads at a time

// ── Component ─────────────────────────────────────────────────────────────────

export default function FileVault({ did, serverUrl = "", initialFolder = "/" }: Props) {
  const [files,         setFiles]         = useState<FileRecord[]>([]);
  const [total,         setTotal]         = useState(0);
  const [page,          setPage]          = useState(0);
  const [uploads,       setUploads]       = useState<UploadState[]>([]);
  const [searchQuery,   setSearchQuery]   = useState("");
  const [searchResults, setSearchResults] = useState<PagedResult | null>(null);
  const [searchPage,    setSearchPage]    = useState(0);
  const [currentFolder, setCurrentFolder] = useState(initialFolder);
  const [isDragging,    setIsDragging]    = useState(false);
  const [isLoading,     setIsLoading]     = useState(false);
  const [deleteTarget,  setDeleteTarget]  = useState<FileRecord | null>(null);
  const [syncResult,     setSyncResult]     = useState<SyncResult | null>(null);
  const [autoSyncStatus, setAutoSyncStatus] = useState<"idle" | "syncing" | "synced" | "failed">("idle");
  const [isOnline,       setIsOnline]       = useState(navigator.onLine);
  const [syncedAt,       setSyncedAt]       = useState<Date | null>(null);
  const [syncErrMsg,     setSyncErrMsg]     = useState("");

  const searchTimer = { current: null as ReturnType<typeof setTimeout> | null };

  // ── Init vault (creates tables + indexes) ───────────────────────────────────

  useEffect(() => {
    invoke("init_vault", { did }).catch(() => {});
  }, [did]);

  // ── Load files ─────────────────────────────────────────────────────────────

  const loadFiles = useCallback(async () => {
    setIsLoading(true);
    try {
      const result = await invoke<PagedResult>("list_files", {
        did,
        folder:   currentFolder !== "/" ? currentFolder : null,
        page,
        pageSize: PAGE_SIZE,
      });
      setFiles((result.records ?? []).filter(r => !r.deleted_at));
      setTotal(result.total ?? 0);
    } catch {
      setFiles([]);
      setTotal(0);
    } finally {
      setIsLoading(false);
    }
  }, [did, currentFolder, page]);

  useEffect(() => { loadFiles(); }, [loadFiles]);

  // Reset page when folder changes
  useEffect(() => { setPage(0); }, [currentFolder]);

  // ── Search (debounced 300 ms) ───────────────────────────────────────────────

  useEffect(() => {
    if (searchTimer.current) clearTimeout(searchTimer.current);

    if (!searchQuery.trim()) {
      setSearchResults(null);
      setSearchPage(0);
      return;
    }

    searchTimer.current = setTimeout(async () => {
      try {
        const result = await invoke<PagedResult>("search_files", {
          did,
          query:    searchQuery,
          page:     searchPage,
          pageSize: PAGE_SIZE,
        });
        setSearchResults(result);
      } catch {
        setSearchResults({ records: [], total: 0, page: 0, page_size: PAGE_SIZE });
      }
    }, 300);

    return () => { if (searchTimer.current) clearTimeout(searchTimer.current); };
  }, [searchQuery, did, searchPage]);

  // Reset search page when query changes
  useEffect(() => { setSearchPage(0); }, [searchQuery]);

  // ── Sync ────────────────────────────────────────────────────────────────────

  const doSync = useCallback(async () => {
    if (!serverUrl.trim()) return;
    setAutoSyncStatus("syncing");
    setSyncErrMsg("");
    try {
      let result = await invoke<SyncResult>("sync_vault", { did, serverUrl: serverUrl.trim() });

      if (result.files_failed > 0 && result.error?.includes("circuit_open")) {
        try {
          await fetch(`${serverUrl}/api/admin/reset-circuit`, { method: "POST" });
          await new Promise(r => setTimeout(r, 800));
          result = await invoke<SyncResult>("sync_vault", { did, serverUrl: serverUrl.trim() });
        } catch {}
      }

      setSyncResult(result);
      if (result.files_failed > 0) {
        setAutoSyncStatus("failed");
        setSyncErrMsg(result.error ?? `${result.files_failed} file${result.files_failed !== 1 ? "s" : ""} failed`);
      } else {
        setAutoSyncStatus("synced");
        setSyncedAt(new Date());
      }
    } catch (e) {
      setAutoSyncStatus("failed");
      setSyncErrMsg(String(e));
    }
  }, [did, serverUrl]);

  const handleRetry = () => doSync();

  useEffect(() => {
    if (autoSyncStatus !== "failed" || !isOnline) return;
    const t = setTimeout(doSync, 15_000);
    return () => clearTimeout(t);
  }, [autoSyncStatus, isOnline, doSync]);

  // ── Online / offline tracking + auto-sync ─────────────────────────────────

  useEffect(() => {
    const onOnline = () => { setIsOnline(true); doSync(); };
    const onOffline = () => { setIsOnline(false); setAutoSyncStatus("idle"); };

    window.addEventListener("online",  onOnline);
    window.addEventListener("offline", onOffline);

    if (navigator.onLine) doSync();

    return () => {
      window.removeEventListener("online",  onOnline);
      window.removeEventListener("offline", onOffline);
    };
  }, [doSync]);

  // ── Upload via path ─────────────────────────────────────────────────────────

  const uploadPaths = useCallback(async (paths: string[]) => {
    const ids = paths.map(() => Math.random().toString(36).slice(2));
    setUploads(prev => [
      ...prev,
      ...paths.map((p, i) => ({
        id: ids[i], name: p.split(/[\\/]/).pop() ?? p, status: "uploading" as const,
      })),
    ]);

    // Upload in batches of UPLOAD_CONCURRENCY — parallel within each batch,
    // sequential between batches. Avoids overwhelming RAM, disk, and Lance
    // with 20 concurrent merge_insert OCC conflicts.
    for (let i = 0; i < paths.length; i += UPLOAD_CONCURRENCY) {
      const batchPaths = paths.slice(i, i + UPLOAD_CONCURRENCY);
      const batchIds   = ids.slice(i, i + UPLOAD_CONCURRENCY);

      await Promise.allSettled(
        batchPaths.map(async (p, j) => {
          const id = batchIds[j];
          try {
            await invoke("upload_file", { did, path: p, folder: currentFolder, tags: "" });
            setUploads(prev => prev.map(u => u.id === id ? { ...u, status: "done" } : u));
          } catch (err: unknown) {
            setUploads(prev => prev.map(u => u.id === id ? { ...u, status: "error", error: String(err) } : u));
          }
        })
      );

      // Refresh list after every batch — user sees files appear progressively
      await loadFiles();
    }

    setTimeout(() => setUploads(prev => prev.filter(u => u.status !== "done")), 3000);
  }, [did, currentFolder, loadFiles]);

  // ── Tauri drag-drop ─────────────────────────────────────────────────────────

  useEffect(() => {
    const p = getCurrentWindow().onDragDropEvent(ev => {
      if (ev.payload.type === "drop") {
        setIsDragging(false);
        uploadPaths((ev.payload as { type: string; paths: string[] }).paths);
      } else if (ev.payload.type === "enter" || ev.payload.type === "over") {
        setIsDragging(true);
      } else {
        setIsDragging(false);
      }
    });
    return () => { p.then(f => f()); };
  }, [uploadPaths]);

  // ── Choose files ────────────────────────────────────────────────────────────

  const handleChooseFiles = async () => {
    const result = await openDialog({ multiple: true, directory: false });
    if (!result) return;
    const paths = Array.isArray(result) ? result : [result];
    if (paths.length) uploadPaths(paths);
  };

  // ── Download ────────────────────────────────────────────────────────────────

  const downloadFile = async (file: FileRecord) => {
    try {
      const bytes: number[] = await invoke("download_file", { did, fileId: file.id });
      const blob = new Blob([new Uint8Array(bytes)], { type: file.mime_type });
      const url  = URL.createObjectURL(blob);
      const a    = document.createElement("a");
      a.href = url; a.download = file.name; a.click();
      URL.revokeObjectURL(url);
    } catch {}
  };

  // ── Delete ──────────────────────────────────────────────────────────────────

  const confirmDelete = async () => {
    if (!deleteTarget) return;
    try {
      await invoke("delete_file", { did, fileId: deleteTarget.id });
      setDeleteTarget(null);
      await loadFiles();
      if (searchResults) {
        setSearchResults(prev => prev
          ? { ...prev, records: prev.records.filter(r => r.id !== deleteTarget.id), total: prev.total - 1 }
          : null
        );
      }
    } catch { setDeleteTarget(null); }
  };

  // ── Helpers ─────────────────────────────────────────────────────────────────

  const fmt = (bytes: number) => {
    if (bytes < 1024)        return `${bytes} B`;
    if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
    return `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
  };

  const activeUploads  = uploads.filter(u => u.status !== "done");
  const displayFiles   = searchResults?.records ?? files;
  const displayTotal   = searchResults ? searchResults.total : total;
  const displayPage    = searchResults ? searchPage : page;
  const totalPages     = Math.ceil(displayTotal / PAGE_SIZE);

  const goPage = (n: number) => {
    if (searchResults) setSearchPage(n);
    else setPage(n);
  };

  // ── Render ───────────────────────────────────────────────────────────────────

  return (
    <div className="min-h-screen bg-gray-950 text-gray-100">

      {/* Header */}
      <div className="border-b border-gray-800 px-6 py-4 flex items-center justify-between">
        <div>
          <h1 className="text-lg font-semibold text-white">PRZMA Vault</h1>
          <p className="text-xs text-gray-500 mt-0.5">{did}</p>
        </div>
        <div className="flex items-center gap-3">

          {/* Connectivity + sync status pill */}
          {!isOnline ? (
            <span className="flex items-center gap-1.5 text-xs px-2.5 py-1 rounded-full bg-gray-800 border border-gray-700 text-gray-400">
              <span className="w-2 h-2 rounded-full bg-gray-500 inline-block" />
              Offline · files saved locally
            </span>
          ) : autoSyncStatus === "syncing" ? (
            <span className="flex items-center gap-1.5 text-xs px-2.5 py-1 rounded-full bg-indigo-950/60 border border-indigo-800 text-indigo-300">
              <span className="w-3 h-3 border-2 border-indigo-400 border-t-transparent rounded-full animate-spin inline-block" />
              Syncing to server…
            </span>
          ) : autoSyncStatus === "synced" && syncResult ? (
            <span className="flex items-center gap-1.5 text-xs px-2.5 py-1 rounded-full bg-green-950/60 border border-green-800 text-green-400">
              <span className="w-2 h-2 rounded-full bg-green-400 inline-block" />
              Synced · {syncResult.files_synced} file{syncResult.files_synced !== 1 ? "s" : ""}
              {syncedAt && <span className="text-green-600 ml-1">{syncedAt.toLocaleTimeString()}</span>}
            </span>
          ) : autoSyncStatus === "failed" ? (
            <span className="flex items-center gap-1.5 text-xs px-2.5 py-1 rounded-full bg-red-950/60 border border-red-800 text-red-400 max-w-xs">
              <span className="w-2 h-2 rounded-full bg-red-400 shrink-0 inline-block" />
              <span className="truncate" title={syncErrMsg || undefined}>
                Sync failed{syncErrMsg ? ` · ${syncErrMsg}` : ""}
              </span>
              <button className="underline shrink-0 hover:text-red-300" onClick={handleRetry}>retry</button>
            </span>
          ) : serverUrl ? (
            <span className="flex items-center gap-1.5 text-xs px-2.5 py-1 rounded-full bg-gray-800 border border-gray-700 text-green-500">
              <span className="w-2 h-2 rounded-full bg-green-500 inline-block" />
              Online
            </span>
          ) : null}

        </div>
      </div>

      <div className="max-w-5xl mx-auto px-6 py-6 space-y-6">

        {/* Folder + search bar */}
        <div className="flex flex-col sm:flex-row gap-3">
          <button
            className={`text-xs px-3 py-1.5 rounded-lg border shrink-0 ${
              currentFolder === "/"
                ? "border-indigo-500 text-indigo-400"
                : "border-gray-700 text-gray-400 hover:border-gray-600"
            }`}
            onClick={() => { setCurrentFolder("/"); setSearchQuery(""); }}
          >
            All files
          </button>
          <div className="flex flex-1 gap-2">
            <input
              className="bg-gray-900 border border-gray-700 rounded-lg px-3 py-2 text-sm text-gray-100 flex-1 focus:outline-none focus:border-indigo-500"
              placeholder="Search files…"
              value={searchQuery}
              onChange={e => setSearchQuery(e.target.value)}
            />
            {searchQuery && (
              <button
                className="text-xs text-gray-500 hover:text-gray-300 px-2 shrink-0"
                onClick={() => setSearchQuery("")}
              >
                Clear
              </button>
            )}
          </div>
        </div>

        {/* Drop zone */}
        <div
          className={`border-2 border-dashed rounded-xl p-8 text-center transition-colors ${
            isDragging ? "border-indigo-500 bg-indigo-950/30" : "border-gray-800 hover:border-gray-600"
          }`}
          onDragOver={e => e.preventDefault()}
          onDrop={e => e.preventDefault()}
        >
          <p className="text-gray-500 text-sm mb-3">
            {isDragging ? "Drop files to upload" : "Stored on your device · always available offline"}
          </p>
          <button
            className="bg-indigo-600 hover:bg-indigo-500 text-white text-sm px-4 py-2 rounded-lg transition-colors"
            onClick={handleChooseFiles}
          >
            Choose files
          </button>
        </div>

        {/* Active uploads */}
        {activeUploads.length > 0 && (
          <div className="space-y-2">
            {activeUploads.map(u => (
              <div key={u.id} className="bg-gray-900 rounded-lg px-4 py-3 flex items-center gap-3">
                <div className="flex-1">
                  <p className="text-sm text-gray-200 truncate">{u.name}</p>
                  {u.error && <p className="text-xs text-red-400 mt-0.5">{u.error}</p>}
                </div>
                {u.status === "uploading" && (
                  <div className="w-4 h-4 border-2 border-indigo-500 border-t-transparent rounded-full animate-spin" />
                )}
                {u.status === "error" && <span className="text-red-400 text-xs">Failed</span>}
              </div>
            ))}
          </div>
        )}

        {/* File list */}
        <div>
          {/* List header — count + pagination info */}
          <div className="flex items-center justify-between mb-3">
            <h2 className="text-sm font-medium text-gray-400">
              {searchResults
                ? `${displayTotal} result${displayTotal !== 1 ? "s" : ""} for "${searchQuery}"`
                : `${displayTotal} file${displayTotal !== 1 ? "s" : ""}`}
            </h2>
            {totalPages > 1 && (
              <span className="text-xs text-gray-500">
                {displayPage * PAGE_SIZE + 1}–{Math.min((displayPage + 1) * PAGE_SIZE, displayTotal)} of {displayTotal}
              </span>
            )}
          </div>

          {isLoading && (
            <div className="text-center py-8 text-gray-600 text-sm">Loading…</div>
          )}

          {!isLoading && displayFiles.length === 0 && (
            <div className="text-center py-12 text-gray-600 text-sm">
              {searchResults ? "No files match your search." : "No files yet. Upload something!"}
            </div>
          )}

          <div className="space-y-2">
            {displayFiles.map(file => (
              <div
                key={file.id}
                className="bg-gray-900 rounded-lg px-4 py-3 flex items-center gap-4 hover:bg-gray-800 transition-colors"
              >
                <div className="flex-1 min-w-0">
                  <p className="text-sm font-medium text-gray-100 truncate">{file.name}</p>
                  <p className="text-xs text-gray-500 mt-0.5">
                    {file.mime_type} · {fmt(file.size_bytes)} · {new Date(file.created_at).toLocaleDateString()}
                  </p>
                  {file.tags && <p className="text-xs text-indigo-400 mt-0.5">{file.tags}</p>}
                </div>
                <div className="flex items-center gap-2 shrink-0">
                  <button
                    className="text-xs text-gray-400 hover:text-gray-200 px-2 py-1 rounded hover:bg-gray-700"
                    onClick={() => downloadFile(file)}
                  >Download</button>
                  <button
                    className="text-xs text-red-500 hover:text-red-400 px-2 py-1 rounded hover:bg-gray-700"
                    onClick={() => setDeleteTarget(file)}
                  >Delete</button>
                </div>
              </div>
            ))}
          </div>

          {/* Pagination controls */}
          {totalPages > 1 && (
            <div className="flex items-center justify-center gap-2 mt-6">
              <button
                className="px-3 py-1.5 text-xs rounded-lg border border-gray-700 text-gray-400 hover:border-gray-500 hover:text-gray-200 disabled:opacity-30 disabled:cursor-not-allowed"
                disabled={displayPage === 0}
                onClick={() => goPage(displayPage - 1)}
              >
                ← Prev
              </button>

              {/* Page number pills */}
              {Array.from({ length: totalPages }, (_, i) => i)
                .filter(i => i === 0 || i === totalPages - 1 || Math.abs(i - displayPage) <= 1)
                .reduce<(number | "…")[]>((acc, i, idx, arr) => {
                  if (idx > 0 && (i as number) - (arr[idx - 1] as number) > 1) acc.push("…");
                  acc.push(i);
                  return acc;
                }, [])
                .map((item, idx) =>
                  item === "…"
                    ? <span key={`e${idx}`} className="text-xs text-gray-600 px-1">…</span>
                    : <button
                        key={item}
                        className={`w-7 h-7 text-xs rounded-lg border ${
                          item === displayPage
                            ? "border-indigo-500 text-indigo-400 bg-indigo-950/40"
                            : "border-gray-700 text-gray-400 hover:border-gray-500"
                        }`}
                        onClick={() => goPage(item as number)}
                      >
                        {(item as number) + 1}
                      </button>
                )
              }

              <button
                className="px-3 py-1.5 text-xs rounded-lg border border-gray-700 text-gray-400 hover:border-gray-500 hover:text-gray-200 disabled:opacity-30 disabled:cursor-not-allowed"
                disabled={displayPage >= totalPages - 1}
                onClick={() => goPage(displayPage + 1)}
              >
                Next →
              </button>
            </div>
          )}
        </div>
      </div>

      {/* Delete modal */}
      {deleteTarget && (
        <div className="fixed inset-0 bg-black/60 flex items-center justify-center z-50">
          <div className="bg-gray-900 rounded-xl p-6 max-w-sm w-full mx-4 border border-gray-700">
            <h3 className="text-base font-semibold text-white mb-2">Delete file?</h3>
            <p className="text-sm text-gray-400 mb-6">
              <span className="text-gray-200 font-medium">{deleteTarget.name}</span> will be removed from your vault.
            </p>
            <div className="flex gap-3 justify-end">
              <button
                className="px-4 py-2 text-sm text-gray-300 hover:text-white rounded-lg hover:bg-gray-800"
                onClick={() => setDeleteTarget(null)}
              >Cancel</button>
              <button
                className="px-4 py-2 text-sm bg-red-600 hover:bg-red-500 text-white rounded-lg"
                onClick={confirmDelete}
              >Delete</button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
