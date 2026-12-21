//! Launch the real Host for Actor API tests. The embedded bundle has its
//! own end-to-end test in frontend_packaging.rs.
use std::{path::Path, process::Command};

pub(crate) fn serve(data: &Path, port: u16) -> Command {
    // Several Hosts can start together or reopen the same data directory.
    // Keep static files separate from session data and avoid unpacking a
    // copy of the desktop UI for each fresh API fixture.
    let public = data.join("fixture-static");
    std::fs::create_dir_all(&public).expect("create fixture static directory");
    let mut command = Command::new(env!("CARGO_BIN_EXE_bamboo"));
    command
        .args(["serve", "--bind", "127.0.0.1", "--port", &port.to_string()])
        .arg("--data-dir")
        .arg(data)
        .arg("--static-dir")
        .arg(public)
        .current_dir(data)
        .env("BAMBOO_JIANDU_DATA_DIR", data.join("jiandu"));
    command
}
