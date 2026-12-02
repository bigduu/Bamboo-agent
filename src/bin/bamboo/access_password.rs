use crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
use std::fs::{self, File};
use std::io::{self, IsTerminal, Read, Write};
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
    // Disable echo before either prompt. Read Ctrl+C as a key so cancellation
    // always returns through the guard that owns the original terminal mode.
    crossterm::terminal::enable_raw_mode()
        .map_err(|error| format!("Cannot disable terminal input echo: {error}"))?;
    let _terminal = RestoreTerminal;
    let password = read_hidden_line("Set Bamboo access password: ")
        .map_err(|error| format!("Cannot read the access password: {error}"))?;
    let confirmation = read_hidden_line("Confirm Bamboo access password: ")
        .map_err(|error| format!("Cannot read the password confirmation: {error}"))?;
    if password.trim() != confirmation.trim() {
        return Err("Bamboo access passwords do not match.".into());
    }
    Ok(password)
}

fn read_hidden_line(prompt: &str) -> io::Result<String> {
    let mut stderr = io::stderr().lock();
    write!(stderr, "{prompt}")?;
    stderr.flush()?;

    let mut password = String::new();
    let result = loop {
        let Event::Key(key) = event::read()? else {
            continue;
        };
        if key.kind == KeyEventKind::Release {
            continue;
        }
        let control = key.modifiers.difference(KeyModifiers::SHIFT) == KeyModifiers::CONTROL;
        match key.code {
            KeyCode::Enter => break Ok(password),
            KeyCode::Backspace => {
                password.pop();
            }
            KeyCode::Char('c' | 'C' | 'd' | 'D') if control => {
                break Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "Password entry cancelled",
                ));
            }
            KeyCode::Char('u' | 'U') if control => password.clear(),
            KeyCode::Char(value) if !control => password.push(value),
            _ => {}
        }
    };
    write!(stderr, "\r\n")?;
    result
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
