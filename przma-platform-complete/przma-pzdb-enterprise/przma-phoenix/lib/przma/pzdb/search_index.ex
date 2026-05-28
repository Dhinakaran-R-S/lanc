# lib/przma/pzdb/search_index.ex
#
# Full-text search index over a DID's vault.
#
# Each DID has one search_index table:
#   pzdb://local/{did}/metadata/core/search_index
#
# Index entries are created by services (Files, Calendar, etc.) after writing
# their primary records. The index stores a searchable projection:
#   source_id       — ID of the source record
#   source_table    — table path the record came from (e.g. "files/core/files")
#   title           — primary display title
#   keywords        — space/comma-separated tags
#   content_snippet — first ~500 chars of text content
#   file_type       — MIME type (for filtering by type)
#
# Search uses LanceDB SQL filter (LIKE), enabling instant results against the
# local Lance table. Vector similarity search can be added later via the
# `embedding` field already in the schema.

defmodule PRZMA.PzDb.SearchIndex do
  alias PRZMA.PzDb
  require Logger

  defp table_uri(did),      do: "pzdb://local/#{did}/metadata/core/search_index"
  defp record_uri(did, id), do: "#{table_uri(did)}/#{id}"

  # ── PUBLIC API ───────────────────────────────────────────────────────────────

  @doc """
  Add or update an entry in the search index.

  record fields:
    source_id:       ID of the source record (required)
    source_table:    table path, e.g. "files/core/files"
    title:           searchable title
    keywords:        space/comma-separated keywords or tags
    content_snippet: truncated text preview (max 1000 chars)
    file_type:       MIME type string

  Returns {:ok, write_result} | {:error, reason}.
  """
  def index(did, record) when is_binary(did) and is_map(record) do
    source_id = Map.get(record, :source_id) || Map.get(record, "source_id") || ""
    index_id  = index_id_for(did, source_id)
    now       = System.os_time(:millisecond)

    entry = %{
      "id"              => index_id,
      "did"             => did,
      "created_at"      => now,
      "updated_at"      => now,
      "source_id"       => source_id,
      "source_table"    => to_string(Map.get(record, :source_table)    || Map.get(record, "source_table")    || ""),
      "title"           => to_string(Map.get(record, :title)           || Map.get(record, "title")           || ""),
      "keywords"        => to_string(Map.get(record, :keywords)        || Map.get(record, "keywords")        || ""),
      "content_snippet" => truncate(to_string(Map.get(record, :content_snippet) || Map.get(record, "content_snippet") || ""), 1000),
      "file_type"       => to_string(Map.get(record, :file_type)       || Map.get(record, "file_type")       || ""),
    }

    PzDb.ensure_table(table_uri(did), "search_index")
    PzDb.write(record_uri(did, index_id), entry)
  end

  @doc """
  Search for records matching a query string.

  Matches against title, keywords, and content_snippet using SQL LIKE.

  opts:
    limit:       max results (default 50)
    file_type:   filter by MIME type (e.g. "image/jpeg")
    source_table: filter by originating table (e.g. "files/core/files")

  Returns {:ok, %{records: [...], count: n}} | {:error, reason}.
  """
  def search(did, query, opts \\ []) when is_binary(did) and is_binary(query) do
    limit        = Keyword.get(opts, :limit, 50)
    type_filter  = Keyword.get(opts, :file_type)
    table_filter = Keyword.get(opts, :source_table)

    q = escape_string(query)

    text_clause = if q == "" do
      ""
    else
      "(title LIKE '%#{q}%' OR keywords LIKE '%#{q}%' OR content_snippet LIKE '%#{q}%')"
    end

    type_clause = case type_filter do
      nil  -> ""
      mime -> "file_type = '#{escape_string(mime)}'"
    end

    table_clause = case table_filter do
      nil   -> ""
      table -> "source_table = '#{escape_string(table)}'"
    end

    filter = [text_clause, type_clause, table_clause]
    |> Enum.reject(&(&1 == ""))
    |> Enum.join(" AND ")

    PzDb.query(table_uri(did), filter: filter, limit: limit)
  end

  @doc """
  Remove a source record's index entry.
  source_id is the ID of the original record (not the index entry ID).
  Returns :ok (fire-and-forget — non-fatal if entry not found).
  """
  def deindex(did, source_id) when is_binary(did) and is_binary(source_id) do
    index_id = index_id_for(did, source_id)
    case PzDb.delete(record_uri(did, index_id), did) do
      {:ok, _}         -> :ok
      {:error, reason} ->
        Logger.debug("SearchIndex.deindex: #{inspect(reason)}", did: did, source_id: source_id)
        :ok
    end
  end

  # ── PRIVATE ──────────────────────────────────────────────────────────────────

  # Stable deterministic ID for a (did, source_id) pair.
  # Using a simple hash so re-indexing the same source always lands on the same row.
  defp index_id_for(did, source_id) do
    :crypto.hash(:sha256, did <> ":" <> source_id)
    |> Base.encode16(case: :lower)
    |> binary_part(0, 32)
  end

  defp truncate(s, max) when byte_size(s) > max, do: binary_part(s, 0, max)
  defp truncate(s, _max), do: s

  defp escape_string(s), do: String.replace(s, "'", "''")
end
