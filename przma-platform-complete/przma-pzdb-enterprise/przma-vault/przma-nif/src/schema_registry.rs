// przma-nif/src/schema_registry.rs
//
// Inline Arrow schemas for pzdb_provision_table.
// These replace the przma_calendar dependency so the enterprise NIF
// builds independently of the calendar workspace.

use std::sync::Arc;
use arrow_schema::{DataType, Field, Schema};

fn embedding_field() -> Field {
    Field::new(
        "embedding",
        DataType::FixedSizeList(
            Arc::new(Field::new("item", DataType::Float32, true)),
            768,
        ),
        true,
    )
}

fn common_fields() -> Vec<Field> {
    vec![
        Field::new("id",         DataType::Utf8,  false),
        Field::new("did",        DataType::Utf8,  false),
        Field::new("created_at", DataType::Int64, false),
        Field::new("updated_at", DataType::Int64, false),
        Field::new("deleted_at", DataType::Int64, true),
        Field::new("version",    DataType::Int64, false),
        embedding_field(),
    ]
}

pub fn events_schema() -> Arc<Schema> {
    let mut fields = common_fields();
    fields.extend([
        Field::new("title",           DataType::Utf8,  true),
        Field::new("description",     DataType::Utf8,  true),
        Field::new("starts_at",       DataType::Int64, true),
        Field::new("ends_at",         DataType::Int64, true),
        Field::new("location",        DataType::Utf8,  true),
        Field::new("status",          DataType::Utf8,  true),
        Field::new("recurrence_rule", DataType::Utf8,  true),
        Field::new("organizer_did",   DataType::Utf8,  true),
        Field::new("ap_id",           DataType::Utf8,  true),
    ]);
    Arc::new(Schema::new(fields))
}

pub fn tasks_schema() -> Arc<Schema> {
    let mut fields = common_fields();
    fields.extend([
        Field::new("title",       DataType::Utf8,  true),
        Field::new("description", DataType::Utf8,  true),
        Field::new("due_at",      DataType::Int64, true),
        Field::new("priority",    DataType::Utf8,  true),
        Field::new("status",      DataType::Utf8,  true),
    ]);
    Arc::new(Schema::new(fields))
}

pub fn messages_schema() -> Arc<Schema> {
    let mut fields = common_fields();
    fields.extend([
        Field::new("thread_id",   DataType::Utf8,  false),
        Field::new("body",        DataType::Utf8,  true),
        Field::new("sender_did",  DataType::Utf8,  true),
        Field::new("read_at",     DataType::Int64, true),
    ]);
    Arc::new(Schema::new(fields))
}

pub fn entries_schema() -> Arc<Schema> {
    let mut fields = common_fields();
    fields.extend([
        Field::new("title",       DataType::Utf8,  true),
        Field::new("body",        DataType::Utf8,  true),
        Field::new("tags",        DataType::Utf8,  true),
        Field::new("mood",        DataType::Utf8,  true),
    ]);
    Arc::new(Schema::new(fields))
}

pub fn files_schema() -> Arc<Schema> {
    let mut fields = common_fields();
    fields.extend([
        Field::new("name",            DataType::Utf8,  true),
        Field::new("mime_type",       DataType::Utf8,  true),
        Field::new("cas_uri",         DataType::Utf8,  true),
        Field::new("size_bytes",      DataType::Int64, true),
        Field::new("folder",          DataType::Utf8,  true),
        Field::new("tags",            DataType::Utf8,  true),
        Field::new("content_preview", DataType::Utf8,  true),
    ]);
    Arc::new(Schema::new(fields))
}

pub fn search_index_schema() -> Arc<Schema> {
    let mut fields = common_fields();
    fields.extend([
        Field::new("source_id",       DataType::Utf8, true),
        Field::new("source_table",    DataType::Utf8, true),
        Field::new("title",           DataType::Utf8, true),
        Field::new("keywords",        DataType::Utf8, true),
        Field::new("content_snippet", DataType::Utf8, true),
        Field::new("file_type",       DataType::Utf8, true),
    ]);
    Arc::new(Schema::new(fields))
}

pub fn memories_schema() -> Arc<Schema> {
    let mut fields = common_fields();
    fields.extend([
        Field::new("content",            DataType::Utf8,  true),
        Field::new("filter_state_json",  DataType::Utf8,  true),
        Field::new("sapience_index",     DataType::Float32, true),
        Field::new("holnn_matrix_json",  DataType::Utf8,  true),
        Field::new("pb_accumulator",     DataType::Float32, true),
    ]);
    Arc::new(Schema::new(fields))
}

pub fn generic_schema() -> Arc<Schema> {
    Arc::new(Schema::new(common_fields()))
}

pub fn schema_for(name: &str) -> Option<Arc<Schema>> {
    match name {
        "events"             | "calendar_events"   => Some(events_schema()),
        "tasks"              | "calendar_tasks"    => Some(tasks_schema()),
        "messages"                                 => Some(messages_schema()),
        "entries"            | "practice_logs"     => Some(entries_schema()),
        "files"                                    => Some(files_schema()),
        "memories"                                 => Some(memories_schema()),
        "search_index"                             => Some(search_index_schema()),
        "availability"       | "booking_links"
        | "reminders"        | "polls"
        | "transcripts"      | "threads"
        | "references"       | "tags"
        | "model_registry"   | "inference_log"
        | "sessions"         | "projects"
        | "sapience_snapshots"| "arc_timeline"
        | "memberships"      | "followers"       => Some(generic_schema()),
        _                                          => None,
    }
}
