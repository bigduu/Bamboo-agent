//! Bounded read-only OS observations. Neither the browser transport capability
//! nor user-supplied PATH entries are passed to these system utilities.

use super::{failed, unavailable, BrowserError};
use serde_json::Value;
use std::ffi::OsStr;
use std::io::{self, Read, Write};
use std::os::fd::AsRawFd;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const MAX_BYTES: usize = 4 * 1024 * 1024;
const STEP: Duration = Duration::from_secs(10);
// imageinfo can transiently lock an unmounted image. Match the existing
// backing-inspection budget, never retry or detach on timeout.
const UNMOUNTED_INFO: Duration = Duration::from_secs(50);

pub(super) fn read(program: &str, args: &[&OsStr], backing: bool) -> Result<Value, BrowserError> {
    let limit = if backing && args.first() == Some(&OsStr::new("imageinfo")) {
        UNMOUNTED_INFO
    } else {
        STEP
    };
    let data = run(program, args, None, limit)
        .and_then(|bytes| {
            run(
                "/usr/bin/plutil",
                &[
                    "-convert".as_ref(),
                    "json".as_ref(),
                    "-o".as_ref(),
                    "-".as_ref(),
                    "-".as_ref(),
                ],
                Some(&bytes),
                STEP,
            )
        })
        .map_err(|kind| {
            if backing && kind == io::ErrorKind::TimedOut {
                unavailable("browser_storage_backing_inspection_timeout")
            } else {
                failed()
            }
        })?;
    serde_json::from_slice(&data).map_err(|_| failed())
}

fn run(
    program: &str,
    args: &[&OsStr],
    input: Option<&[u8]>,
    limit: Duration,
) -> Result<Vec<u8>, io::ErrorKind> {
    let mut child = Command::new(program)
        .args(args)
        .env_clear()
        .env("PATH", "/usr/bin:/bin:/usr/sbin:/sbin")
        .env("LC_ALL", "C")
        .stdin(if input.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| e.kind())?;
    let result = exchange(
        &mut child,
        input.unwrap_or_default(),
        Instant::now() + limit,
    );
    if result.is_err() {
        let _ = child.kill();
        let _ = child.wait();
    }
    result.map_err(|e| e.kind())
}

fn nonblocking(pipe: &impl AsRawFd) -> io::Result<()> {
    let fd = pipe.as_raw_fd();
    // SAFETY: the caller keeps the pipe open exclusively through both calls.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

// Read and write concurrently without an unbounded wait or a second worker
// holding descriptors after cancellation. A successful exit AND EOF are needed.
fn exchange(child: &mut Child, mut data: &[u8], deadline: Instant) -> io::Result<Vec<u8>> {
    let mut input = child.stdin.take();
    let mut output = child.stdout.take().ok_or(io::ErrorKind::BrokenPipe)?;
    nonblocking(&output)?;
    if let Some(pipe) = &input {
        nonblocking(pipe)?;
    }
    let mut bytes = Vec::new();
    let mut buffer = [0; 16 * 1024];
    let mut eof = false;
    loop {
        if Instant::now() >= deadline {
            return Err(io::ErrorKind::TimedOut.into());
        }
        let mut progressed = false;
        if let Some(pipe) = &mut input {
            if !data.is_empty() {
                match pipe.write(data) {
                    Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                    Ok(n) => {
                        data = &data[n..];
                        progressed = true;
                    }
                    Err(e)
                        if matches!(
                            e.kind(),
                            io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
                        ) => {}
                    Err(e) => return Err(e),
                }
            }
            if data.is_empty() {
                drop(input.take());
            }
        }
        if !eof {
            match output.read(&mut buffer) {
                Ok(0) => eof = true,
                Ok(n) if n <= MAX_BYTES - bytes.len() => {
                    bytes.extend_from_slice(&buffer[..n]);
                    progressed = true;
                }
                Ok(_) => return Err(io::ErrorKind::InvalidData.into()),
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
                    ) => {}
                Err(e) => return Err(e),
            }
        }
        if let Some(status) = child.try_wait()? {
            if !status.success() || !data.is_empty() {
                return Err(io::ErrorKind::InvalidData.into());
            }
            if eof {
                return Ok(bytes);
            }
        }
        if !progressed {
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

#[test]
fn bounds_bidirectional_pipes_and_reaps_on_timeout() {
    let mut payload = vec![b'a'; MAX_BYTES];
    assert_eq!(run("/bin/cat", &[], Some(&payload), STEP).unwrap(), payload);
    payload.push(b'b');
    assert!(matches!(
        run("/bin/cat", &[], Some(&payload), STEP),
        Err(io::ErrorKind::InvalidData)
    ));
    assert!(matches!(
        run("/bin/sleep", &["10".as_ref()], None, Duration::ZERO),
        Err(io::ErrorKind::TimedOut)
    ));
}
