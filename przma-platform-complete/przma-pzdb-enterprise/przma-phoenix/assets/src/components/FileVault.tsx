/**
 * FileVault.tsx
 *
 * Offline-first file upload and browsing UI.
 *
 * Features:
 *   - Drag-and-drop or click-to-select file upload
 *   - Per-file upload progress bar
 *   - Folder navigation
 *   - Real-time search (debounced, searches title + tags + content preview)
 *   - Live sync status badge (polls /api/status every 10 s)
 *   - Download and delete
 *
 * Usage:
 *   <FileVault did="did:web:alice.com" apiBase="http://localhost:4000" />
 *
 * The component calls:
 *   GET    {apiBase}/api/status               — server health + sync state
 *   POST   {apiBase}/api/files                — upload
 *   GET    {apiBase}/api/files                — list
 *   GET    {apiBase}/api/files/search         — search
 *   GET    {apiBase}/api/files/:id/download   — download
 *   DELETE {apiBase}/api/files/:id            — delete
 */

import {
  useState,
  useEffect,
  useRef,
  useCallback,
  type ChangeEvent,
  type DragEvent,
} from "react";

// ─── Types ────────────────────────────────────────────────────────────────────

interface FileRecord {
  id: string;
  name: string;
  mime_type: string;
  size_bytes: number;
  folder: string;
  tags: string;
  cas_uri: string;
  created_at: number;
  updated_at: number;
  deleted_at: number;
}

interface UploadState {
  file: File;
  progress: number; // 0–100
  status: "pending" | "uploading" | "done" | "error";
  error?: string;
  result?: { file_id: string; cas_hash: string };
}

interface SystemStatus {
  ok: boolean;
  vault_base: string | null;
  remote_base: string | null;
  health: {
    circuit: string;
    error_rate: number;
    p99_latency_ms: number;
    total_writes: number;
    total_errors: number;
  };
  sync: {
    online: boolean;
    pending_tables: number;
    syncs_completed: number;
    syncs_failed: number;
    last_sync_at: number | null;
    remote_base: string | null;
  };
}

interface Props {
  did: string;
  apiBase?: string;
  folder?: string;
}

// ─── Constants ────────────────────────────────────────────────────────────────

const MIME_ICONS: Record<string, string> = {
  "image/":       "🖼️",
  "video/":       "🎬",
  "audio/":       "🎵",
  "text/":        "📄",
  "application/pdf":                         "📕",
  "application/vnd.ms-excel":               "📊",
  "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": "📊",
  "application/msword":                      "📝",
  "application/vnd.openxmlformats-officedocument.wordprocessingml.document": "📝",
  "application/zip":                         "🗜️",
  "application/json":                        "🔧",
};

function fileIcon(mime: string): string {
  for (const [prefix, icon] of Object.entries(MIME_ICONS)) {
    if (mime.startsWith(prefix)) return icon;
  }
  return "📎";
}

function formatBytes(n: number): string {
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
  return `${(n / (1024 * 1024)).toFixed(1)} MB`;
}

function formatDate(ms: number): string {
  return new Date(ms).toLocaleDateString(undefined, {
    month: "short",
    day: "numeric",
    year: "numeric",
  });
}

// ─── Sync badge ──────────────────────────────────────────────────────────────

function SyncBadge({
  status,
  serverReachable,
}: {
  status: SystemStatus | null;
  serverReachable: boolean;
}) {
  if (!serverReachable) {
    return (
      <span className="flex items-center gap-1.5 text-xs text-gray-500">
        <span className="w-2 h-2 rounded-full bg-gray-600" />
        Offline
      </span>
    );
  }

  if (!status) {
    return (
      <span className="flex items-center gap-1.5 text-xs text-gray-500">
        <span className="w-2 h-2 rounded-full bg-gray-500 animate-pulse" />
        Connecting…
      </span>
    );
  }

  const { health, sync } = status;

  if (health.circuit === "open") {
    return (
      <span
        className="flex items-center gap-1.5 text-xs text-red-400"
        title={`Storage circuit open — ${health.total_errors} errors`}
      >
        <span className="w-2 h-2 rounded-full bg-red-500" />
        Storage error
      </span>
    );
  }

  if (!sync.remote_base) {
    return (
      <span
        className="flex items-center gap-1.5 text-xs text-yellow-500"
        title="No remote configured — set PRZMA_REMOTE_BASE to enable S3 sync"
      >
        <span className="w-2 h-2 rounded-full bg-yellow-500" />
        Local only
      </span>
    );
  }

  if (!sync.online) {
    const pending = sync.pending_tables;
    return (
      <span
        className="flex items-center gap-1.5 text-xs text-orange-400"
        title={`Remote configured but unreachable — ${pending} table${pending !== 1 ? "s" : ""} queued`}
      >
        <span className="w-2 h-2 rounded-full bg-orange-400 animate-pulse" />
        Queued to sync ({pending})
      </span>
    );
  }

  const pending = sync.pending_tables;
  if (pending > 0) {
    return (
      <span
        className="flex items-center gap-1.5 text-xs text-blue-400"
        title={`Syncing ${pending} table${pending !== 1 ? "s" : ""} to ${sync.remote_base}`}
      >
        <span className="w-2 h-2 rounded-full bg-blue-400 animate-pulse" />
        Syncing…
      </span>
    );
  }

  return (
    <span
      className="flex items-center gap-1.5 text-xs text-emerald-400"
      title={`Synced to ${sync.remote_base} — ${sync.syncs_completed} completed`}
    >
      <span className="w-2 h-2 rounded-full bg-emerald-500" />
      Backed up
    </span>
  );
}

// ─── Main component ───────────────────────────────────────────────────────────

export default function FileVault({
  did,
  apiBase = "",
  folder: initialFolder = "/",
}: Props) {
  const [files, setFiles] = useState<FileRecord[]>([]);
  const [uploads, setUploads] = useState<UploadState[]>([]);
  const [searchQuery, setSearchQuery] = useState("");
  const [searchResults, setSearchResults] = useState<FileRecord[] | null>(null);
  const [currentFolder, setCurrentFolder] = useState(initialFolder);
  const [isDragging, setIsDragging] = useState(false);
  const [isLoading, setIsLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [deleteConfirm, setDeleteConfirm] = useState<string | null>(null);
  const [folderInput, setFolderInput] = useState(initialFolder);
  const [sysStatus, setSysStatus] = useState<SystemStatus | null>(null);
  const [serverReachable, setServerReachable] = useState(true);

  const fileInputRef = useRef<HTMLInputElement>(null);
  const searchTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);

  // ── Poll /api/status every 10 s ─────────────────────────────────────────────

  const fetchStatus = useCallback(async () => {
    try {
      const res = await fetch(`${apiBase}/api/status`);
      const json: SystemStatus = await res.json();
      if (json.ok) {
        setSysStatus(json);
        setServerReachable(true);
      }
    } catch {
      setServerReachable(false);
      setSysStatus(null);
    }
  }, [apiBase]);

  useEffect(() => {
    fetchStatus();
    const id = setInterval(fetchStatus, 10_000);
    return () => clearInterval(id);
  }, [fetchStatus]);

  // ── Load files ──────────────────────────────────────────────────────────────

  const loadFiles = useCallback(async () => {
    setIsLoading(true);
    setError(null);
    try {
      const params = new URLSearchParams({ did, limit: "200" });
      if (currentFolder !== "/") params.set("folder", currentFolder);
      const res = await fetch(`${apiBase}/api/files?${params}`);
      const json = await res.json();
      if (json.ok) {
        // Server filters deleted_at = 0; frontend guard: !0 === true, !timestamp === false
        const records: FileRecord[] = (json.data?.records ?? []).filter(
          (r: FileRecord) => !r.deleted_at
        );
        setFiles(records);
      } else {
        setError(json.error ?? "Failed to load files");
      }
    } catch {
      // Local vault unreachable — sync badge already reflects offline state
    } finally {
      setIsLoading(false);
    }
  }, [did, apiBase, currentFolder]);

  useEffect(() => {
    loadFiles();
  }, [loadFiles]);

  // ── Search (debounced 300 ms) ────────────────────────────────────────────────

  useEffect(() => {
    if (searchTimerRef.current) clearTimeout(searchTimerRef.current);

    if (!searchQuery.trim()) {
      setSearchResults(null);
      return;
    }

    searchTimerRef.current = setTimeout(async () => {
      try {
        const params = new URLSearchParams({ did, q: searchQuery, limit: "50" });
        const res = await fetch(`${apiBase}/api/files/search?${params}`);
        const json = await res.json();
        if (json.ok) {
          setSearchResults(json.data?.records ?? []);
        }
      } catch {
        // silently ignore search errors
      }
    }, 300);

    return () => {
      if (searchTimerRef.current) clearTimeout(searchTimerRef.current);
    };
  }, [searchQuery, did, apiBase]);

  // ── Upload ──────────────────────────────────────────────────────────────────

  const uploadFile = useCallback(
    async (file: File, uploadIndex: number) => {
      const formData = new FormData();
      formData.append("file", file);
      formData.append("did", did);
      formData.append("folder", currentFolder);

      setUploads((prev) =>
        prev.map((u, i) =>
          i === uploadIndex ? { ...u, status: "uploading", progress: 0 } : u
        )
      );

      return new Promise<void>((resolve) => {
        const xhr = new XMLHttpRequest();

        xhr.upload.onprogress = (e) => {
          if (e.lengthComputable) {
            const pct = Math.round((e.loaded / e.total) * 100);
            setUploads((prev) =>
              prev.map((u, i) =>
                i === uploadIndex ? { ...u, progress: pct } : u
              )
            );
          }
        };

        xhr.onload = () => {
          try {
            const json = JSON.parse(xhr.responseText);
            if (json.ok) {
              setUploads((prev) =>
                prev.map((u, i) =>
                  i === uploadIndex
                    ? { ...u, status: "done", progress: 100, result: json }
                    : u
                )
              );
              loadFiles();
              // Refresh sync status after upload to reflect new pending tables
              fetchStatus();
            } else {
              setUploads((prev) =>
                prev.map((u, i) =>
                  i === uploadIndex
                    ? { ...u, status: "error", error: json.error ?? `HTTP ${xhr.status}` }
                    : u
                )
              );
              setError(`Upload failed: ${json.error ?? `HTTP ${xhr.status}`}`);
            }
          } catch {
            const errMsg = `Parse error (HTTP ${xhr.status}): ${xhr.responseText.slice(0, 200)}`;
            setUploads((prev) =>
              prev.map((u, i) =>
                i === uploadIndex ? { ...u, status: "error", error: errMsg } : u
              )
            );
            setError(errMsg);
          }
          resolve();
        };

        xhr.onerror = () => {
          const errMsg = "Saved locally — will sync when you're back online";
          setUploads((prev) =>
            prev.map((u, i) =>
              i === uploadIndex ? { ...u, status: "error", error: errMsg } : u
            )
          );
          resolve();
        };

        xhr.open("POST", `${apiBase}/api/files`);
        xhr.send(formData);
      });
    },
    [did, currentFolder, apiBase, loadFiles, fetchStatus]
  );

  const handleFiles = useCallback(
    async (fileList: FileList) => {
      const newUploads: UploadState[] = Array.from(fileList).map((f) => ({
        file: f,
        progress: 0,
        status: "pending",
      }));

      setUploads((prev) => {
        const base = prev.filter((u) => u.status !== "done");
        return [...base, ...newUploads];
      });

      const startIndex = uploads.filter((u) => u.status !== "done").length;

      for (let i = 0; i < newUploads.length; i++) {
        await uploadFile(fileList[i], startIndex + i);
      }
    },
    [uploads, uploadFile]
  );

  const onInputChange = (e: ChangeEvent<HTMLInputElement>) => {
    if (e.target.files?.length) handleFiles(e.target.files);
  };

  const onDrop = (e: DragEvent<HTMLDivElement>) => {
    e.preventDefault();
    setIsDragging(false);
    if (e.dataTransfer.files?.length) handleFiles(e.dataTransfer.files);
  };

  // ── Delete ───────────────────────────────────────────────────────────────────

  const confirmDelete = async (fileId: string) => {
    try {
      const res = await fetch(
        `${apiBase}/api/files/${fileId}?did=${encodeURIComponent(did)}`,
        { method: "DELETE" }
      );
      const json = await res.json();
      if (json.ok) {
        setFiles((prev) => prev.filter((f) => f.id !== fileId));
      } else {
        setError(json.error ?? "Delete failed");
      }
    } catch {
      setError("Network error during delete");
    } finally {
      setDeleteConfirm(null);
    }
  };

  // ── Download ─────────────────────────────────────────────────────────────────

  const downloadFile = (fileId: string, name: string) => {
    const url = `${apiBase}/api/files/${fileId}/download?did=${encodeURIComponent(did)}`;
    const a = document.createElement("a");
    a.href = url;
    a.download = name;
    a.click();
  };

  // ── Render ───────────────────────────────────────────────────────────────────

  const displayFiles = searchResults ?? files;
  const activeUploads = uploads.filter((u) => u.status !== "done");

  return (
    <div className="min-h-screen bg-gray-950 text-gray-100 font-sans">
      {/* Header */}
      <div className="border-b border-gray-800 px-6 py-4 flex items-center gap-4 flex-wrap">
        <span className="text-xl font-semibold tracking-tight">📦 Vault</span>
        <span className="text-xs text-gray-500 font-mono truncate max-w-xs">{did}</span>

        <div className="ml-auto flex items-center gap-4">
          {/* Live sync badge */}
          <SyncBadge status={sysStatus} serverReachable={serverReachable} />
        </div>
      </div>

      <div className="max-w-5xl mx-auto px-6 py-6 space-y-6">
        {/* Folder + search bar */}
        <div className="flex flex-col sm:flex-row gap-3">
          <div className="flex items-center gap-2 flex-1">
            <span className="text-gray-500 text-sm">📁</span>
            <input
              className="bg-gray-900 border border-gray-700 rounded-lg px-3 py-2 text-sm text-gray-100 w-40 focus:outline-none focus:border-indigo-500"
              value={folderInput}
              onChange={(e) => setFolderInput(e.target.value)}
              onBlur={() => setCurrentFolder(folderInput)}
              onKeyDown={(e) => {
                if (e.key === "Enter") setCurrentFolder(folderInput);
              }}
              placeholder="/folder"
            />
          </div>
          <input
            className="bg-gray-900 border border-gray-700 rounded-lg px-3 py-2 text-sm text-gray-100 flex-1 focus:outline-none focus:border-indigo-500"
            placeholder="Search files…"
            value={searchQuery}
            onChange={(e) => setSearchQuery(e.target.value)}
          />
          {searchQuery && (
            <button
              className="text-xs text-gray-500 hover:text-gray-300 px-2"
              onClick={() => setSearchQuery("")}
            >
              Clear
            </button>
          )}
        </div>

        {/* Drop zone */}
        <div
          className={`rounded-xl border-2 border-dashed transition-colors cursor-pointer flex flex-col items-center justify-center gap-2 py-10
            ${isDragging
              ? "border-indigo-500 bg-indigo-950/30"
              : "border-gray-700 hover:border-gray-500 bg-gray-900/40"
            }`}
          onDragOver={(e) => { e.preventDefault(); setIsDragging(true); }}
          onDragLeave={() => setIsDragging(false)}
          onDrop={onDrop}
          onClick={() => fileInputRef.current?.click()}
        >
          <span className="text-3xl">{isDragging ? "📂" : "☁️"}</span>
          <p className="text-sm text-gray-400">
            {isDragging
              ? "Drop to upload"
              : "Drag & drop files here, or click to select"}
          </p>
          <p className="text-xs text-gray-600">
            Stored on your device · backed up to your vault when online
          </p>
          <input
            ref={fileInputRef}
            type="file"
            multiple
            className="hidden"
            onChange={onInputChange}
          />
        </div>

        {/* Active uploads */}
        {activeUploads.length > 0 && (
          <div className="space-y-2">
            {activeUploads.map((u, i) => (
              <div
                key={i}
                className="bg-gray-900 rounded-lg px-4 py-3 flex items-center gap-3"
              >
                <span className="text-lg">{fileIcon(u.file.type)}</span>
                <div className="flex-1 min-w-0">
                  <p className="text-sm text-gray-200 truncate">{u.file.name}</p>
                  {u.status === "uploading" && (
                    <div className="mt-1 h-1 bg-gray-700 rounded-full overflow-hidden">
                      <div
                        className="h-full bg-indigo-500 rounded-full transition-all"
                        style={{ width: `${u.progress}%` }}
                      />
                    </div>
                  )}
                  {u.status === "error" && (
                    <p className="text-xs text-red-400 mt-0.5">{u.error}</p>
                  )}
                </div>
                <span className="text-xs text-gray-500 shrink-0">
                  {u.status === "uploading" && `${u.progress}%`}
                  {u.status === "pending"   && "Pending…"}
                  {u.status === "done"      && "✓ Done"}
                  {u.status === "error"     && "✗ Error"}
                </span>
              </div>
            ))}
          </div>
        )}

        {/* Error banner — persists until dismissed */}
        {error && (
          <div className="bg-red-950 border border-red-800 rounded-lg px-4 py-3 text-sm text-red-300 flex justify-between items-start gap-4">
            <span className="font-mono break-all">{error}</span>
            <button
              className="shrink-0 text-red-500 hover:text-red-300 mt-0.5"
              onClick={() => setError(null)}
            >
              ✕
            </button>
          </div>
        )}


        {/* File list */}
        <div>
          <div className="flex items-center justify-between mb-3">
            <h2 className="text-sm font-medium text-gray-400">
              {searchResults
                ? `${searchResults.length} result${searchResults.length !== 1 ? "s" : ""} for "${searchQuery}"`
                : `${files.length} file${files.length !== 1 ? "s" : ""} in ${currentFolder}`}
            </h2>
            <button
              className="text-xs text-gray-600 hover:text-gray-400"
              onClick={loadFiles}
              disabled={isLoading}
            >
              {isLoading ? "Loading…" : "Refresh"}
            </button>
          </div>

          {displayFiles.length === 0 && !isLoading && (
            <div className="text-center py-12 text-gray-600 text-sm">
              {searchResults
                ? "No files match your search."
                : "No files yet. Upload something!"}
            </div>
          )}

          <div className="space-y-1">
            {displayFiles.map((file) => (
              <FileRow
                key={file.id}
                file={file}
                onDownload={() => downloadFile(file.id, file.name)}
                onDelete={() => setDeleteConfirm(file.id)}
              />
            ))}
          </div>
        </div>
      </div>

      {/* Delete confirmation modal */}
      {deleteConfirm && (
        <div className="fixed inset-0 bg-black/70 flex items-center justify-center z-50">
          <div className="bg-gray-900 border border-gray-700 rounded-xl p-6 w-full max-w-sm mx-4">
            <h3 className="text-base font-semibold text-gray-100 mb-2">
              Delete file?
            </h3>
            <p className="text-sm text-gray-400 mb-5">
              This file will be removed from your vault.
            </p>
            <div className="flex gap-3 justify-end">
              <button
                className="px-4 py-2 text-sm rounded-lg bg-gray-800 hover:bg-gray-700 text-gray-300"
                onClick={() => setDeleteConfirm(null)}
              >
                Cancel
              </button>
              <button
                className="px-4 py-2 text-sm rounded-lg bg-red-700 hover:bg-red-600 text-white"
                onClick={() => confirmDelete(deleteConfirm)}
              >
                Delete
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}

// ─── FileRow ─────────────────────────────────────────────────────────────────

interface FileRowProps {
  file: FileRecord;
  onDownload: () => void;
  onDelete: () => void;
}

function FileRow({ file, onDownload, onDelete }: FileRowProps) {
  const [expanded, setExpanded] = useState(false);

  return (
    <div className="group rounded-lg bg-gray-900 hover:bg-gray-800/80 transition-colors">
      <div
        className="flex items-center gap-3 px-4 py-3 cursor-pointer"
        onClick={() => setExpanded((v) => !v)}
      >
        <span className="text-xl shrink-0">{fileIcon(file.mime_type)}</span>

        <div className="flex-1 min-w-0">
          <p className="text-sm text-gray-100 truncate font-medium">{file.name}</p>
          <p className="text-xs text-gray-500 truncate">
            {formatBytes(file.size_bytes)} · {file.mime_type} · {formatDate(file.created_at)}
            {file.tags && (
              <span className="ml-2 text-indigo-400">
                {file.tags.split(/[\s,]+/).filter(Boolean).map((t) => `#${t}`).join(" ")}
              </span>
            )}
          </p>
        </div>

        {/* Actions */}
        <div className="flex gap-1 opacity-0 group-hover:opacity-100 transition-opacity ml-2">
          <button
            className="p-1.5 rounded hover:bg-gray-700 text-gray-400 hover:text-gray-200"
            title="Download"
            onClick={(e) => { e.stopPropagation(); onDownload(); }}
          >
            ↓
          </button>
          <button
            className="p-1.5 rounded hover:bg-red-900/50 text-gray-400 hover:text-red-400"
            title="Delete"
            onClick={(e) => { e.stopPropagation(); onDelete(); }}
          >
            ✕
          </button>
        </div>
      </div>

      {/* Expanded metadata */}
      {expanded && (
        <div className="px-4 pb-3 pt-0 text-xs text-gray-500 space-y-1 border-t border-gray-800">
          <div><span className="text-gray-600 mr-2">File ID</span><span className="font-mono">{file.id}</span></div>
          <div><span className="text-gray-600 mr-2">CAS URI</span><span className="font-mono break-all">{file.cas_uri}</span></div>
          <div><span className="text-gray-600 mr-2">Folder</span>{file.folder}</div>
          {file.tags && <div><span className="text-gray-600 mr-2">Tags</span>{file.tags}</div>}
        </div>
      )}
    </div>
  );
}
