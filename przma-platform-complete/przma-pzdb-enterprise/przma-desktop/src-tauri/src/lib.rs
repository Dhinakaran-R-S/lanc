mod cas;
mod lance;
mod sync;
mod commands;

use commands::{upload_file, list_files, search_files, download_file, delete_file, get_config, init_vault, sync_vault};

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .invoke_handler(tauri::generate_handler![
            upload_file,
            list_files,
            search_files,
            download_file,
            delete_file,
            get_config,
            init_vault,
            sync_vault,
        ])
        .run(tauri::generate_context!())
        .expect("error running przma desktop");
}
