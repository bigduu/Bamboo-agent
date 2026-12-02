use std::fs::{self, File};
use std::io::{self, IsTerminal, Read};
use std::path::Path;

const MAX_PASSWORD_FILE_BYTES: u64 = 4096;

pub(super) fn is_interactive() -> bool {
    io::stdin().is_terminal() && io::stderr().is_terminal()
}

pub(super) fn read_initial_password(path: Option<&Path>) -> Result<String, String> {
    if let Some(path) = path {
        return read_password_file(path);
    }
    if !is_interactive() {
        return Err("A Bamboo access password must be initialized. Run in a terminal or supply --password-file.".into());
    }
    // Disable echo before rpassword writes either prompt, including for
    // terminals which send clipboard input as soon as the prompt appears.
    crossterm::terminal::enable_raw_mode()
        .map_err(|error| format!("Cannot disable terminal input echo: {error}"))?;
    let _terminal = RestoreTerminal;
    let password = rpassword::prompt_password("Set Bamboo access password: ")
        .map_err(|error| format!("Cannot read the access password: {error}"))?;
    let confirmation = rpassword::prompt_password("Confirm Bamboo access password: ")
        .map_err(|error| format!("Cannot read the password confirmation: {error}"))?;
    if password.trim() != confirmation.trim() {
        return Err("Bamboo access passwords do not match.".into());
    }
    Ok(password)
}

struct RestoreTerminal;

impl Drop for RestoreTerminal {
    fn drop(&mut self) {
        let _ = crossterm::terminal::disable_raw_mode();
    }
}

fn read_password_file(path: &Path) -> Result<String, String> {
    let read_error = |error: io::Error| format!("Cannot read access password file: {error}");
    if !fs::metadata(path).map_err(read_error)?.is_file() {
        return Err("The access password path must be a regular file.".into());
    }
    let mut password = String::new();
    File::open(path)
        .map_err(read_error)?
        .take(MAX_PASSWORD_FILE_BYTES + 1)
        .read_to_string(&mut password)
        .map_err(read_error)?;
    if password.len() as u64 > MAX_PASSWORD_FILE_BYTES {
        return Err("The access password file exceeds 4096 bytes.".into());
    }
    // Windows editors may prefix a UTF-8 password file with a BOM.
    if password.starts_with('\u{feff}') {
        password.drain(..'\u{feff}'.len_utf8());
    }
    Ok(password)
}
