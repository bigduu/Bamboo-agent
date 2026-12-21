//! Launch the real Host for Actor API tests. The embedded bundle has its
//! own end-to-end test in frontend_packaging.rs.
use std::{path::Path, process::Command};

pub(crate) fn serve(data: &Path, port: u16) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_bamboo"));
    command
        .args(["serve", "--bind", "127.0.0.1", "--port", &port.to_string()])
        .arg("--data-dir")
        .arg(data)
        .current_dir(data)
        .env("BAMBOO_JIANDU_DATA_DIR", data.join("jiandu"));

    // Avoid unpacking a desktop UI per concurrent Host. Use a separate
    // public directory so the Host never serves the fixture's data root.
    // An API-only build must keep its original listener configuration.
    if bamboo_server::services::frontend_package::has_embedded_frontend_package() {
        let public = data.join("fixture-static");
        std::fs::create_dir_all(&public).expect("create fixture static directory");
        command.arg("--static-dir").arg(public);
    }
    command
}
