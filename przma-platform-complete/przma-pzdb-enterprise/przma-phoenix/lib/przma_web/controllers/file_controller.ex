# lib/przma_web/controllers/file_controller.ex
#
# REST API for PRZMA.PzDb.Files.
#
# Routes:
#   POST   /api/files                 — multipart upload
#   GET    /api/files                 — list files (?did, ?folder, ?limit)
#   GET    /api/files/search          — full-text search (?did, ?q, ?file_type)
#   GET    /api/files/:id/download    — download blob (?did)
#   DELETE /api/files/:id             — soft delete (?did)

defmodule PRZMAWeb.FileController do
  use Plug.Router

  alias PRZMA.PzDb.Files
  alias PRZMA.PzDb.SearchIndex

  plug :put_cors_headers
  plug Plug.Parsers,
    parsers: [:multipart, :json],
    pass: ["*/*"],
    json_decoder: Jason,
    length: 100 * 1_024 * 1_024  # 100 MB upload limit

  plug :match
  plug :dispatch

  # Handle preflight CORS requests from the Vite dev server
  options _ do
    conn
    |> put_cors_headers()
    |> Plug.Conn.send_resp(204, "")
  end

  # ── UPLOAD ──────────────────────────────────────────────────────────────────

  post "/api/files" do
    did     = conn.body_params["did"] || ""
    folder  = conn.body_params["folder"] || "/"
    tags    = conn.body_params["tags"] || ""
    preview = conn.body_params["content_preview"] || ""

    with true <- did != "",
         %Plug.Upload{} = upload <- conn.body_params["file"],
         {:ok, data} <- File.read(upload.path) do

      opts = [
        name:            upload.filename,
        mime_type:       upload.content_type || "application/octet-stream",
        folder:          folder,
        tags:            tags,
        content_preview: preview,
      ]

      case Files.upload(did, data, opts) do
        {:ok, result} ->
          json(conn, 201, %{
            ok:         true,
            file_id:    result.file_id,
            cas_hash:   result.cas_hash,
            size_bytes: result.size_bytes,
            name:       upload.filename,
            mime_type:  upload.content_type,
            folder:     folder,
          })

        {:error, reason} ->
          json(conn, 500, %{ok: false, error: inspect(reason)})
      end
    else
      false   -> json(conn, 400, %{ok: false, error: "did is required"})
      nil     -> json(conn, 400, %{ok: false, error: "file is required"})
      {:error, reason} -> json(conn, 500, %{ok: false, error: inspect(reason)})
    end
  end

  # ── LIST ────────────────────────────────────────────────────────────────────

  get "/api/files" do
    did    = conn.query_params["did"] || ""
    folder = conn.query_params["folder"]
    limit  = String.to_integer(conn.query_params["limit"] || "100")

    with true <- did != "" do
      opts = Enum.reject([folder: folder, limit: limit], fn {_, v} -> is_nil(v) end)
      case Files.list(did, opts) do
        {:ok, result}    -> json(conn, 200, %{ok: true, data: result})
        {:error, reason} -> json(conn, 500, %{ok: false, error: inspect(reason)})
      end
    else
      false -> json(conn, 400, %{ok: false, error: "did is required"})
    end
  end

  # ── SEARCH ──────────────────────────────────────────────────────────────────

  get "/api/files/search" do
    did       = conn.query_params["did"] || ""
    query     = conn.query_params["q"]   || ""
    file_type = conn.query_params["file_type"]
    limit     = String.to_integer(conn.query_params["limit"] || "50")

    with true <- did != "" do
      opts = Enum.reject([file_type: file_type, limit: limit], fn {_, v} -> is_nil(v) end)
      case SearchIndex.search(did, query, opts) do
        {:ok, result}    -> json(conn, 200, %{ok: true, data: result})
        {:error, reason} -> json(conn, 500, %{ok: false, error: inspect(reason)})
      end
    else
      false -> json(conn, 400, %{ok: false, error: "did is required"})
    end
  end

  # ── DOWNLOAD ────────────────────────────────────────────────────────────────

  get "/api/files/:id/download" do
    did = conn.query_params["did"] || ""

    with true <- did != "" do
      case Files.download(did, id) do
        {:ok, data} ->
          conn
          |> Plug.Conn.put_resp_header("content-type", "application/octet-stream")
          |> Plug.Conn.put_resp_header("content-disposition", ~s(attachment; filename="#{id}"))
          |> Plug.Conn.send_resp(200, data)

        {:error, :not_found} ->
          json(conn, 404, %{ok: false, error: "not found"})

        {:error, reason} ->
          json(conn, 500, %{ok: false, error: inspect(reason)})
      end
    else
      false -> json(conn, 400, %{ok: false, error: "did is required"})
    end
  end

  # ── DELETE ──────────────────────────────────────────────────────────────────

  delete "/api/files/:id" do
    did = conn.query_params["did"] || ""

    with true <- did != "" do
      case Files.delete(did, id) do
        :ok              -> json(conn, 200, %{ok: true})
        {:error, reason} -> json(conn, 500, %{ok: false, error: inspect(reason)})
      end
    else
      false -> json(conn, 400, %{ok: false, error: "did is required"})
    end
  end

  # ── ADMIN ───────────────────────────────────────────────────────────────────

  # Force-reset the storage circuit breaker — dev/admin only.
  # Use when the circuit is stuck open and you don't want to restart Phoenix.
  post "/api/admin/reset-circuit" do
    PRZMA.PzDb.HealthMonitor.reset()
    json(conn, 200, %{ok: true, message: "circuit reset to closed"})
  end

  # ── STATUS ──────────────────────────────────────────────────────────────────

  get "/api/status" do
    health_status = PRZMA.PzDb.HealthMonitor.status()
    sync_status   = PRZMA.PzDb.SyncEngine.status()
    vault_base    = Application.get_env(:przma, :vault,  []) |> Keyword.get(:base_path)
    remote_base   = Application.get_env(:przma, :sync,   []) |> Keyword.get(:remote_base)

    json(conn, 200, %{
      ok:          true,
      vault_base:  vault_base,
      remote_base: remote_base,
      health:      health_status,
      sync:        sync_status,
    })
  end

  match _ do
    json(conn, 404, %{ok: false, error: "not found"})
  end

  # ── PRIVATE ──────────────────────────────────────────────────────────────────

  defp json(conn, status, body) do
    conn
    |> Plug.Conn.put_resp_content_type("application/json")
    |> Plug.Conn.send_resp(status, Jason.encode!(body))
  end

  defp put_cors_headers(conn, _opts \\ []) do
    conn
    |> Plug.Conn.put_resp_header("access-control-allow-origin",  "*")
    |> Plug.Conn.put_resp_header("access-control-allow-methods", "GET, POST, DELETE, OPTIONS")
    |> Plug.Conn.put_resp_header("access-control-allow-headers", "content-type, accept")
  end
end
