use super::*;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use std::sync::Mutex;

fn key(code: KeyCode) -> KeyEvent {
    KeyEvent::new(code, KeyModifiers::empty())
}

// ── is_loopback_url ──

#[test]
fn is_loopback_url_table() {
    let cases: &[(&str, bool)] = &[
        ("http://127.0.0.1:9562", true),
        ("http://localhost:9562", true),
        ("http://[::1]:9562", true),
        ("https://127.0.0.1:9562", true),
        ("https://127.0.0.1", true),              // no port
        ("http://127.0.0.1/api/v1/health", true), // path after authority
        ("http://127.5.0.9:9562", true),          // any 127.x.x.x is loopback
        ("http://example.com:9562", false),       // remote host
        ("https://bamboo.example.com", false),    // remote, https, no port
        ("http://192.168.1.20:9562", false),      // LAN host, not loopback
        // Regression: a hostname merely *starting with* "127." is not an
        // IPv4 127.x.x.x literal and must not be treated as loopback.
        ("http://127.0.0.1.evil.example.com:9562", false),
        // Regression: an out-of-range octet is not a valid IPv4 literal
        // at all, even though the string starts with "127.".
        ("http://127.256.0.1:9562", false),
    ];
    for (url, expected) in cases {
        assert_eq!(is_loopback_url(url), *expected, "url={url}");
    }
}

// ── discover_bamboo_bin ──

/// Real files under a fresh, uniquely-named temp dir (no tempfile crate —
/// no new deps). Parallel-safe: each call gets its own subdirectory.
fn unique_temp_dir(label: &str) -> PathBuf {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "bamboo-tui-test-{}-{label}-{n}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn touch_bin(dir: &Path) -> PathBuf {
    let path = dir.join(bamboo_bin_name());
    std::fs::write(&path, b"").expect("write fake binary");
    path
}

#[test]
fn discover_bamboo_bin_env_override_wins_even_if_missing() {
    let sibling_dir = unique_temp_dir("env-override-sibling");
    touch_bin(&sibling_dir); // a real sibling binary exists...
    let path_dir = unique_temp_dir("env-override-path");
    touch_bin(&path_dir); // ...and a real PATH binary exists too...
    let missing = unique_temp_dir("env-override-missing").join("bamboo-does-not-exist");

    // ...but the env override still wins, even though it doesn't exist.
    let result = discover_bamboo_bin(
        Some(missing.clone()),
        Some(&sibling_dir),
        Some(&path_dir.to_string_lossy()),
    );
    assert_eq!(result, Some(missing));
}

#[test]
fn discover_bamboo_bin_sibling_beats_path() {
    let exe_dir = unique_temp_dir("sibling-wins-exe");
    let sibling = touch_bin(&exe_dir);
    let path_dir = unique_temp_dir("sibling-wins-path");
    touch_bin(&path_dir);

    let result = discover_bamboo_bin(None, Some(&exe_dir), Some(&path_dir.to_string_lossy()));
    assert_eq!(result, Some(sibling));
}

#[test]
fn discover_bamboo_bin_falls_back_to_path() {
    let exe_dir = unique_temp_dir("path-fallback-exe"); // no sibling binary
    let path_dir = unique_temp_dir("path-fallback-path");
    let on_path = touch_bin(&path_dir);

    let result = discover_bamboo_bin(None, Some(&exe_dir), Some(&path_dir.to_string_lossy()));
    assert_eq!(result, Some(on_path));
}

#[test]
fn discover_bamboo_bin_none_when_nothing_found() {
    let exe_dir = unique_temp_dir("none-exe"); // empty
    let path_dir = unique_temp_dir("none-path"); // empty

    let result = discover_bamboo_bin(None, Some(&exe_dir), Some(&path_dir.to_string_lossy()));
    assert_eq!(result, None);
    // No exe_dir/PATH at all either.
    assert_eq!(discover_bamboo_bin(None, None, None), None);
}

// ── serve_offer modal key routing ──

fn app_with_offer() -> App {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.serve_offer = Some(ServeOffer {
        url: "http://127.0.0.1:9562".to_string(),
    });
    app
}

#[test]
fn serve_offer_status_uses_resolved_confirm_and_reject_bindings() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.set_keymap(
        Keymap::from_json(
            r#"{"bindings":[
                    {"context":"serve-offer","action":"confirm","keys":["F7"]},
                    {"context":"serve-offer","action":"reject","keys":["F8"]}
                ]}"#,
        )
        .unwrap(),
        None,
    );
    app.open_serve_offer("http://127.0.0.1:9562".to_string());

    assert!(app.status_message.contains("F7 starts"));
    assert!(app.status_message.contains("F8 skips"));
    assert!(!app.status_message.contains("(y/n)"));
    assert!(app.serve_offer.is_some());
}

#[test]
fn serve_offer_n_dismisses_without_spawning() {
    let mut app = app_with_offer();
    app.handle_serve_offer_key(key(KeyCode::Char('n')));
    assert!(app.serve_offer.is_none());
    assert!(app.spawned_server.is_none());
    assert!(app.status_message.contains("--auto-serve"));
}

#[test]
fn serve_offer_long_url_keeps_both_actions_visible_at_minimum_size() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let mut app = app_with_offer();
    app.serve_offer.as_mut().unwrap().url = format!(
        "http://127.0.0.1:9562/{}?token={}",
        "path-segment/".repeat(10),
        "界🧭e\u{301}".repeat(20)
    );
    let mut terminal = Terminal::new(TestBackend::new(60, 20)).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let text: String = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(|cell| cell.symbol())
        .collect();
    for needle in ["Ctrl+L", "y/Enter start", "n/Esc skip"] {
        assert!(text.contains(needle), "missing {needle:?}:\n{text}");
    }
}

#[test]
fn serve_offer_esc_dismisses_without_spawning() {
    let mut app = app_with_offer();
    app.handle_serve_offer_key(key(KeyCode::Esc));
    assert!(app.serve_offer.is_none());
    assert!(app.spawned_server.is_none());
}

/// The offer must swallow every other key too (e.g. digits, which
/// elsewhere switch tabs) — verified through the full `handle_key` path
/// so the modal-precedence routing itself (not just the leaf handler) is
/// exercised.
#[tokio::test]
async fn serve_offer_captures_digits_instead_of_switching_tabs() {
    let mut app = app_with_offer();
    let starting_tab = app.tab;

    app.handle_key(key(KeyCode::Char('3'))).await.unwrap();

    assert_eq!(app.tab, starting_tab);
    assert!(app.serve_offer.is_some());
}

/// Single crate-wide lock serializing tests that mutate the
/// process-global `BAMBOO_BIN` env var (the repo's convention for
/// unavoidable env-manipulating tests — see e.g.
/// `bamboo-config/src/paths.rs`'s `env_cache_lock_acquire`).
static BAMBOO_BIN_ENV_LOCK: Mutex<()> = Mutex::new(());

/// `y` starts the spawn flow; pointing `BAMBOO_BIN` at a path that
/// doesn't exist exercises the resolve-succeeds-but-`Command::spawn`-
/// fails path without touching any real process, and must notify an
/// error and clear the offer rather than leaving it open or panicking.
#[tokio::test]
async fn serve_offer_y_with_broken_bamboo_bin_notifies_error_and_clears_offer() {
    let _guard = BAMBOO_BIN_ENV_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let original = std::env::var_os("BAMBOO_BIN");
    let missing = unique_temp_dir("broken-bin").join("bamboo-does-not-exist");
    std::env::set_var("BAMBOO_BIN", &missing);

    let mut app = app_with_offer();
    app.handle_serve_offer_key(key(KeyCode::Char('y')));

    match original {
        Some(v) => std::env::set_var("BAMBOO_BIN", v),
        None => std::env::remove_var("BAMBOO_BIN"),
    }

    assert!(app.serve_offer.is_none());
    assert!(app.spawned_server.is_none());
    let last = app.notifications.last().expect("notified");
    assert_eq!(last.level, NoticeLevel::Error);
    assert!(last.text.contains("Failed to spawn"));
}

// ── AppEvent::LocalServerReady ──

#[tokio::test]
async fn local_server_ready_ok_connects_and_resumes_pending_session() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    // Simulates the `--session-id`-at-startup-while-disconnected case:
    // `resume_session` already ran once (in `run`) and failed, leaving
    // `session_id` set but `messages` empty.
    app.chat.session_id = Some("sess-1".to_string());
    assert!(app.chat.messages.is_empty());
    let (tx, _rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);

    app.handle_event(AppEvent::LocalServerReady(Ok(4242)))
        .await
        .unwrap();

    assert!(app.connected);
    // `resume_session` sets this status immediately (its fetch itself is
    // off the event loop) — proof a resume was actually initiated.
    assert_eq!(app.status_message, "Resuming session...");
    assert!(app.notifications.iter().any(|n| n.text.contains("4242")));
}

#[tokio::test]
async fn local_server_ready_ok_does_not_resume_when_messages_already_present() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("sess-1".to_string());
    app.chat.messages.push(ChatMessage {
        id: "local-user".to_string(),
        role: MessageRole::User,
        content: "hi".to_string(),
        tool_calls: Vec::new(),
        reasoning: None,
        sub_agents: Vec::new(),
        image_count: 0,
        terminal_status: None,
    });
    let (tx, _rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);

    app.handle_event(AppEvent::LocalServerReady(Ok(1)))
        .await
        .unwrap();

    assert!(app.connected);
    assert_ne!(app.status_message, "Resuming session...");
}

#[tokio::test]
async fn local_server_ready_err_notifies_and_stays_disconnected() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    let (tx, _rx) = mpsc::unbounded_channel();
    app.event_tx = Some(tx);

    app.handle_event(AppEvent::LocalServerReady(Err("boom".to_string())))
        .await
        .unwrap();

    assert!(!app.connected);
    assert!(app.spawned_server.is_none());
    let last = app.notifications.last().expect("notified");
    assert_eq!(last.level, NoticeLevel::Error);
    assert!(last.text.contains("boom"));
}

/// The offer modal renders through the normal `ui::render` overlay chain
/// without panicking, and shows the URL it's offering to serve.
#[test]
fn serve_offer_renders_without_panicking() {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let app = app_with_offer();
    let backend = TestBackend::new(60, 20);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal.draw(|f| crate::ui::render(f, &app)).unwrap();

    let buf = terminal.backend().buffer().clone();
    let text: String = buf.content().iter().map(|c| c.symbol()).collect();
    assert!(text.contains("127.0.0.1:9562"), "offer URL missing");
    assert!(text.contains("Start a local"), "offer prompt missing");
    assert!(text.contains("y/Enter start"), "start action missing");
    assert!(text.contains("n/Esc skip"), "skip action missing");
}
