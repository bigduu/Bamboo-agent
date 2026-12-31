use super::*;
use bamboo_client_core::ToolResult;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::backend::TestBackend;
use ratatui::Terminal;

fn usage() -> TokenUsage {
    TokenUsage {
        prompt_tokens: 10,
        completion_tokens: 5,
        total_tokens: 15,
    }
}

fn running_app(session_id: &str, run_id: &str) -> App {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some(session_id.to_string());
    app.chat.history_loaded = true;
    app.chat.streaming = true;
    app.connected = true;
    app.handle_sse_event(AgentEvent::ExecutionStarted {
        run_id: run_id.to_string(),
        session_id: session_id.to_string(),
        started_at: "2026-08-15T05:00:00Z".to_string(),
    })
    .unwrap();
    app
}

fn terminal_text(terminal: &Terminal<TestBackend>) -> String {
    let buffer = terminal.backend().buffer();
    let area = buffer.area;
    (area.y..area.y.saturating_add(area.height))
        .map(|row| {
            (area.x..area.x.saturating_add(area.width))
                .map(|column| buffer[(column, row)].symbol())
                .collect::<String>()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn atx_closing_markers_follow_stream_boundaries_and_copy_exact_source() {
    use crate::api::types::HistoryMessage;
    use crate::theme::ColorRole;
    use ratatui::style::Modifier;

    let mut app = running_app("session-atx", "run-atx");
    let mut terminal = Terminal::new(TestBackend::new(60, 24)).unwrap();
    let steps: [(&str, &[&str]); 5] = [
        ("# Build *next* ###", &["Build next ###"]),
        (
            "\r\n## Release `trace` ##",
            &["Build next", "Release trace ##"],
        ),
        ("\n### Review ###", &["Release trace", "Review ###"]),
        (" is literal", &["Review ### is literal"]),
        (
            "\n# Final *plan* ##",
            &["Review ### is literal", "Final plan ##"],
        ),
    ];
    let mut source = String::new();
    for (delta, expected) in steps {
        source.push_str(delta);
        app.handle_sse_event(AgentEvent::Token {
            content: delta.to_string(),
        })
        .unwrap();
        terminal.draw(|f| crate::ui::render(f, &app)).unwrap();
        let text = terminal_text(&terminal);
        for expected in expected {
            assert!(
                text.lines().any(|row| row.trim() == *expected),
                "missing {expected:?}\n{text}"
            );
        }
        assert_eq!(
            app.conversation_blocks()[0].copy_text().as_bytes(),
            source.as_bytes()
        );
    }

    app.handle_sse_event(AgentEvent::Complete { usage: usage() })
        .unwrap();
    assert!(!app.chat.streaming);
    assert_eq!(
        app.conversation_blocks()[0].copy_text().as_bytes(),
        source.as_bytes()
    );
    terminal.draw(|f| crate::ui::render(f, &app)).unwrap();
    let completed = terminal_text(&terminal);
    assert!(
        completed.lines().any(|row| row.trim() == "Final plan"),
        "{completed}"
    );

    let mut saved = App::new(BambooClient::new("http://127.0.0.1:0"));
    saved.chat.history_loaded = true;
    saved.connected = true;
    saved.chat.messages = crate::history::map_history(vec![HistoryMessage {
        id: "history-atx".into(),
        role: "assistant".into(),
        content: source.clone(),
        ..Default::default()
    }]);
    terminal.draw(|f| crate::ui::render(f, &saved)).unwrap();
    let restored = terminal_text(&terminal);
    if std::env::var_os("BAMBOO_TUI_CAPTURE_ATX_CLOSE").is_some() {
        eprintln!("ATX CLOSE PREVIEW\n{restored}\nEND ATX CLOSE PREVIEW");
    }
    let title_row = |title: &str| {
        restored
            .lines()
            .position(|row| row.trim() == title)
            .unwrap_or_else(|| panic!("missing {title:?}\n{restored}"))
    };
    let cells = terminal.backend().buffer().content();
    let primary = cells.chunks(60).nth(title_row("Build next")).unwrap();
    let secondary = cells.chunks(60).nth(title_row("Release trace")).unwrap();
    let build = primary.iter().find(|cell| cell.symbol() == "B").unwrap();
    let release = secondary.iter().find(|cell| cell.symbol() == "R").unwrap();
    assert_eq!(build.fg, saved.theme.color(ColorRole::Brand));
    assert!(build.modifier.contains(Modifier::BOLD));
    assert!(release.modifier.contains(Modifier::BOLD));
    assert!(primary
        .iter()
        .any(|cell| cell.symbol() == "x" && cell.modifier.contains(Modifier::ITALIC)));
    assert!(secondary
        .iter()
        .any(|cell| cell.symbol() == "t" && cell.modifier.contains(Modifier::REVERSED)));
    title_row("Review ### is literal");
    title_row("Final plan");
    assert_eq!(
        saved.conversation_blocks()[0].copy_text().as_bytes(),
        source.as_bytes()
    );
}

#[test]
fn atx_openers_follow_stream_boundaries_and_copy_exact_source() {
    use crate::api::types::HistoryMessage;
    use crate::theme::ColorRole;
    use ratatui::style::Modifier;

    let mut app = running_app("session-atx-openers", "run-atx-openers");
    let mut terminal = Terminal::new(TestBackend::new(60, 24)).unwrap();
    let steps: [(&str, &[&str]); 4] = [
        ("#\tBuild *next*", &["Build next"]),
        ("\r\n##", &["Build next", "##"]),
        (
            "\r\nRelease details\n######",
            &["Release details", "######"],
        ),
        (
            "\n#hashtag\n#6 bolt\n####### Too many\n##\tReview `trace`\n###",
            &[
                "#hashtag",
                "#6 bolt",
                "####### Too many",
                "Review trace",
                "###",
            ],
        ),
    ];
    let mut source = String::new();
    for (delta, expected) in steps {
        source.push_str(delta);
        app.handle_sse_event(AgentEvent::Token {
            content: delta.to_string(),
        })
        .unwrap();
        terminal.draw(|f| crate::ui::render(f, &app)).unwrap();
        let text = terminal_text(&terminal);
        for expected in expected {
            assert!(
                text.lines().any(|row| row.trim() == *expected),
                "missing {expected:?}\n{text}"
            );
        }
        assert_eq!(
            app.conversation_blocks()[0].copy_text().as_bytes(),
            source.as_bytes()
        );
    }

    let assert_headings = |terminal: &Terminal<TestBackend>, app: &App| {
        let text = terminal_text(terminal);
        let rows: Vec<_> = text.lines().map(str::trim).collect();
        let title_row = |title: &str| {
            rows.iter()
                .position(|row| *row == title)
                .unwrap_or_else(|| panic!("missing {title:?}\n{text}"))
        };
        let primary = title_row("Build next");
        let secondary = title_row("Review trace");
        assert_eq!(
            &rows[primary..primary + 5],
            &["Build next", "", "Release details", "", "#hashtag"],
            "bare markers become empty rows at CRLF and LF\n{text}"
        );
        let cells = terminal.backend().buffer().content();
        let first = cells.chunks(60).nth(primary).unwrap();
        let second = cells.chunks(60).nth(secondary).unwrap();
        let build = first.iter().find(|cell| cell.symbol() == "B").unwrap();
        assert_eq!(build.fg, app.theme.color(ColorRole::Brand));
        assert!(build.modifier.contains(Modifier::BOLD));
        assert!(first
            .iter()
            .any(|cell| cell.symbol() == "x" && cell.modifier.contains(Modifier::ITALIC)));
        assert!(second
            .iter()
            .any(|cell| cell.symbol() == "R" && cell.modifier.contains(Modifier::BOLD)));
        assert!(second
            .iter()
            .any(|cell| cell.symbol() == "t" && cell.modifier.contains(Modifier::REVERSED)));
    };
    assert_headings(&terminal, &app);

    app.handle_sse_event(AgentEvent::Complete { usage: usage() })
        .unwrap();
    assert!(!app.chat.streaming);
    assert_eq!(
        app.conversation_blocks()[0].copy_text().as_bytes(),
        source.as_bytes()
    );
    terminal.draw(|f| crate::ui::render(f, &app)).unwrap();
    let completed = terminal_text(&terminal);
    assert!(
        completed.lines().any(|row| row.trim() == "Review trace"),
        "{completed}"
    );
    assert!(
        !completed.lines().any(|row| row.trim() == "###"),
        "{completed}"
    );

    let mut saved = App::new(BambooClient::new("http://127.0.0.1:0"));
    saved.chat.history_loaded = true;
    saved.connected = true;
    saved.chat.messages = crate::history::map_history(vec![HistoryMessage {
        id: "history-atx-openers".into(),
        role: "assistant".into(),
        content: source.clone(),
        ..Default::default()
    }]);
    terminal.draw(|f| crate::ui::render(f, &saved)).unwrap();
    assert_headings(&terminal, &saved);
    let restored = terminal_text(&terminal);
    assert!(
        !restored.lines().any(|row| row.trim() == "###"),
        "{restored}"
    );
    assert_eq!(
        saved.conversation_blocks()[0].copy_text().as_bytes(),
        source.as_bytes()
    );
    if std::env::var_os("BAMBOO_TUI_CAPTURE_ATX_OPENER").is_some() {
        eprintln!("ATX OPENER PREVIEW\n{restored}\nEND ATX OPENER PREVIEW");
    }
}

fn assert_focused_assistant_copy_source(app: &mut App, source: &str) {
    // Resolve the focused Copy payload before it reaches the host clipboard.
    app.focus_conversation_block_at(0);
    let focused = app.chat.focused_block.as_deref().unwrap();
    let block = app
        .conversation_blocks()
        .into_iter()
        .find(|block| block.id == focused)
        .unwrap();
    assert!(matches!(
        block.kind,
        ConversationBlockKind::AssistantMarkdown { .. }
    ));
    assert_eq!(block.copy_text().as_bytes(), source.as_bytes());
}

#[test]
fn compact_blockquotes_render_in_live_and_saved_replies_and_copy_exact_source() {
    use crate::api::types::HistoryMessage;
    use ratatui::style::Modifier;

    let deltas = [
        ">",
        "**Reviewed** 界\r\n>",
        "\tNext `plan` 🚀\r\n> Same quote\r\n\r\nOutside the quote.",
    ];
    let assert_quotes =
        |terminal: &Terminal<TestBackend>| {
            let text = terminal_text(terminal);
            let rows: Vec<_> = text.lines().map(str::trim).collect();
            let first = rows
                .iter()
                .position(|row| row.starts_with("│ Reviewed") && row.contains('界'))
                .unwrap_or_else(|| panic!("missing compact quote\n{text}"));
            let second = rows
                .iter()
                .position(|row| row.starts_with("│ Next plan") && row.contains('🚀'))
                .unwrap_or_else(|| panic!("missing tab-separated quote\n{text}"));
            assert_eq!(second, first + 1, "{text}");
            assert_eq!(rows.get(second + 1), Some(&"│ Same quote"), "{text}");
            assert!(rows.contains(&"Outside the quote."), "{text}");
            assert!(!rows.contains(&">"), "{text}");

            let buffer = terminal.backend().buffer();
            let cells = buffer.content();
            let width = usize::from(buffer.area.width);
            assert!(cells
                .chunks(width)
                .nth(first)
                .unwrap()
                .iter()
                .any(|cell| { cell.symbol() == "R" && cell.modifier.contains(Modifier::BOLD) }));
            assert!(cells.chunks(width).nth(second).unwrap().iter().any(|cell| {
                cell.symbol() == "p" && cell.modifier.contains(Modifier::REVERSED)
            }));
        };
    let source = deltas.concat();
    for width in [60, 80, 120] {
        let mut app = running_app("session-compact-quote", "run-compact-quote");
        let mut terminal = Terminal::new(TestBackend::new(width, 24)).unwrap();
        for (index, delta) in deltas.into_iter().enumerate() {
            app.handle_sse_event(AgentEvent::Token {
                content: delta.to_owned(),
            })
            .unwrap();
            terminal
                .draw(|frame| crate::ui::render(frame, &app))
                .unwrap();
            if index < 2 {
                let text = terminal_text(&terminal);
                assert!(text.lines().any(|row| row.trim() == ">"), "{text}");
            }
        }
        assert!(app.chat.streaming);
        assert_quotes(&terminal);
        assert_focused_assistant_copy_source(&mut app, &source);

        app.handle_sse_event(AgentEvent::Complete { usage: usage() })
            .unwrap();
        assert!(!app.chat.streaming);
        terminal
            .draw(|frame| crate::ui::render(frame, &app))
            .unwrap();
        assert_quotes(&terminal);
        assert_focused_assistant_copy_source(&mut app, &source);

        let mut saved = App::new(BambooClient::new("http://127.0.0.1:0"));
        saved.chat.history_loaded = true;
        saved.connected = true;
        saved.chat.messages = crate::history::map_history(vec![HistoryMessage {
            id: "history-compact-quote".into(),
            role: "assistant".into(),
            content: source.clone(),
            ..Default::default()
        }]);
        terminal
            .draw(|frame| crate::ui::render(frame, &saved))
            .unwrap();
        assert_quotes(&terminal);
        if width == 60 && std::env::var_os("BAMBOO_TUI_CAPTURE_COMPACT_BLOCKQUOTE").is_some() {
            let preview = terminal_text(&terminal);
            eprintln!("COMPACT BLOCKQUOTE PREVIEW\n{preview}\nEND COMPACT BLOCKQUOTE PREVIEW");
        }
        assert_focused_assistant_copy_source(&mut saved, &source);
    }
}

#[test]
fn nested_blockquotes_render_in_live_and_saved_replies_and_copy_exact_source() {
    use crate::api::types::HistoryMessage;
    use crate::theme::ColorRole;
    use ratatui::style::Modifier;

    let deltas = [
            ">>",
            "**Reviewed** 界\r\n> > Check `plan` 🚀\r\n>\t>\tNext step\r\n> Same quote\r\n\r\nOutside the quote.",
        ];
    let source = deltas.concat();
    let assert_quotes = |terminal: &Terminal<TestBackend>, app: &App| {
        let text = terminal_text(terminal);
        let rows: Vec<_> = text.lines().map(str::trim).collect();
        let first = rows
            .iter()
            .position(|row| *row == "│ │ Reviewed 界")
            .unwrap_or_else(|| panic!("missing compact nested quote\n{text}"));
        assert_eq!(
            rows.get(first..first + 4),
            Some(
                &[
                    "│ │ Reviewed 界",
                    "│ │ Check plan 🚀",
                    "│ │ Next step",
                    "│ Same quote"
                ][..]
            ),
            "{text}"
        );
        assert!(rows.contains(&"Outside the quote."), "{text}");
        assert!(!rows.contains(&">>"), "{text}");

        let buffer = terminal.backend().buffer();
        let mut quote_rows = buffer
            .content()
            .chunks(usize::from(buffer.area.width))
            .skip(first);
        let compact = quote_rows.next().unwrap();
        let spaced = quote_rows.next().unwrap();
        let tabbed = quote_rows.next().unwrap();
        for row in [compact, spaced, tabbed] {
            let bars: Vec<_> = row.iter().filter(|cell| cell.symbol() == "│").collect();
            assert_eq!(bars.len(), 2, "{text}");
            assert!(bars
                .iter()
                .all(|cell| cell.fg == app.theme.color(ColorRole::Thinking)));
        }
        assert!(compact
            .iter()
            .any(|cell| { cell.symbol() == "R" && cell.modifier.contains(Modifier::BOLD) }));
        assert!(spaced
            .iter()
            .any(|cell| { cell.symbol() == "p" && cell.modifier.contains(Modifier::REVERSED) }));
    };

    for width in [60, 80, 120] {
        let mut app = running_app("session-nested-quote", "run-nested-quote");
        let mut terminal = Terminal::new(TestBackend::new(width, 24)).unwrap();
        for (index, delta) in deltas.into_iter().enumerate() {
            app.handle_sse_event(AgentEvent::Token {
                content: delta.to_owned(),
            })
            .unwrap();
            terminal
                .draw(|frame| crate::ui::render(frame, &app))
                .unwrap();
            if index == 0 {
                let text = terminal_text(&terminal);
                assert!(text.lines().any(|row| row.trim() == ">>"), "{text}");
            }
        }
        assert!(app.chat.streaming);
        assert_quotes(&terminal, &app);
        assert_focused_assistant_copy_source(&mut app, &source);

        app.handle_sse_event(AgentEvent::Complete { usage: usage() })
            .unwrap();
        assert!(!app.chat.streaming);
        terminal
            .draw(|frame| crate::ui::render(frame, &app))
            .unwrap();
        assert_quotes(&terminal, &app);
        assert_focused_assistant_copy_source(&mut app, &source);

        let mut saved = App::new(BambooClient::new("http://127.0.0.1:0"));
        saved.chat.history_loaded = true;
        saved.connected = true;
        saved.chat.messages = crate::history::map_history(vec![HistoryMessage {
            id: "history-nested-quote".into(),
            role: "assistant".into(),
            content: source.clone(),
            ..Default::default()
        }]);
        terminal
            .draw(|frame| crate::ui::render(frame, &saved))
            .unwrap();
        assert_quotes(&terminal, &saved);
        assert_focused_assistant_copy_source(&mut saved, &source);
        if width == 60 && std::env::var_os("BAMBOO_TUI_CAPTURE_NESTED_BLOCKQUOTE").is_some() {
            let preview = terminal_text(&terminal);
            eprintln!("NESTED BLOCKQUOTE PREVIEW\n{preview}\nEND NESTED BLOCKQUOTE PREVIEW");
        }
    }
}

#[tokio::test]
async fn terminal_settings_switch_mermaid_glyphs_in_the_transcript() {
    use crossterm::event::{MouseButton, MouseEvent, MouseEventKind};

    const SOURCE: &str = concat!(
        "**Mermaid preview**\r\n\r\n```mermaid\r\n",
        "flowchart LR\r\nA[界] -->|ready| B(🚀)\r\n```\r\n",
    );
    const SETTING: &str = "Mermaid diagrams";
    for width in [60, 80, 120] {
        let mut app = running_app("session-mermaid-glyphs", "run-mermaid-glyphs");
        let mut terminal = Terminal::new(TestBackend::new(width, 20)).unwrap();
        assert_eq!(app.mermaid_glyphs, MermaidGlyphs::Unicode);
        app.handle_sse_event(AgentEvent::Token {
            content: SOURCE.to_owned(),
        })
        .unwrap();

        app.handle_global_action(ActionId::OpenTerminalSettings);
        for _ in 0..3 {
            app.handle_key(KeyEvent::new(KeyCode::Down, KeyModifiers::empty()));
        }
        app.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::empty()));
        assert_eq!(app.mermaid_glyphs, MermaidGlyphs::Ascii);
        app.handle_key(KeyEvent::new(KeyCode::Esc, KeyModifiers::empty()));
        assert_focused_assistant_copy_source(&mut app, SOURCE);
        terminal
            .draw(|frame| crate::ui::render(frame, &app))
            .unwrap();
        let streaming = terminal_text(&terminal);
        assert!(streaming.contains("flowchart LR"), "{streaming}");
        assert!(streaming.contains("-->|ready|"), "{streaming}");

        app.handle_sse_event(AgentEvent::Complete { usage: usage() })
            .unwrap();
        assert_focused_assistant_copy_source(&mut app, SOURCE);
        terminal
            .draw(|frame| crate::ui::render(frame, &app))
            .unwrap();
        let ascii = terminal_text(&terminal);
        assert!(
            ascii.lines().any(|line| {
                line.contains("| 界") && line.contains("-->") && line.contains('🚀')
            }),
            "{ascii}"
        );
        assert!(ascii.contains("ready"), "{ascii}");
        assert!(!ascii.contains("flowchart LR"), "{ascii}");
        let ascii_scroll = app.chat.max_scroll.get();

        app.handle_global_action(ActionId::OpenTerminalSettings);
        terminal
            .draw(|frame| crate::ui::render(frame, &app))
            .unwrap();
        let menu = terminal_text(&terminal);
        let row = menu
            .lines()
            .position(|line| line.contains(SETTING) && line.contains("ASCII"))
            .unwrap_or_else(|| panic!("Mermaid setting missing\n{menu}"));
        let buffer = terminal.backend().buffer();
        let column = buffer
            .content()
            .chunks(usize::from(width))
            .nth(row)
            .unwrap()
            .windows(SETTING.len())
            .position(|cells| {
                cells
                    .iter()
                    .zip(SETTING.bytes())
                    .all(|(cell, byte)| cell.symbol().as_bytes() == [byte])
            })
            .unwrap();
        for kind in [
            MouseEventKind::Down(MouseButton::Left),
            MouseEventKind::Up(MouseButton::Left),
        ] {
            app.handle_mouse(MouseEvent {
                kind,
                column: column as u16,
                row: row as u16,
                modifiers: KeyModifiers::empty(),
            });
        }
        assert_eq!(app.mermaid_glyphs, MermaidGlyphs::Unicode);
        app.handle_key(KeyEvent::new(KeyCode::Esc, KeyModifiers::empty()));
        terminal
            .draw(|frame| crate::ui::render(frame, &app))
            .unwrap();
        let unicode = terminal_text(&terminal);
        assert!(
            unicode.lines().any(|line| {
                line.contains("│ 界") && line.contains('→') && line.contains('🚀')
            }),
            "{unicode}"
        );
        assert_eq!(app.chat.max_scroll.get(), ascii_scroll);
        assert_focused_assistant_copy_source(&mut app, SOURCE);
        if width == 60 && std::env::var_os("BAMBOO_TUI_CAPTURE_MERMAID_ASCII").is_some() {
            eprintln!("MERMAID ASCII PREVIEW\n{ascii}\nEND MERMAID ASCII PREVIEW");
            eprintln!("MERMAID ASCII SETTINGS\n{menu}\nEND MERMAID ASCII SETTINGS");
        }
    }
}

#[test]
fn table_preview_clips_the_transcript_and_copies_the_complete_report() {
    use crate::api::types::HistoryMessage;

    const MARKER: &str = "… Table preview clipped";
    const OMITTED_CELL: &str = "ZX";
    const OMITTED_ROW: &str = "33";
    const FOLLOWING: &str = "## Next steps\r\nArchive the report.\r\n";
    let mut report = String::from(
            "# Release verification\r\n\r\n| ID\t | OS | CI | UT | IT | QA | PR | Doc | API | Env | DB | UI | Ticket |\r\n",
        );
    report.push('|');
    report.push_str(&" --- |".repeat(13));
    report.push_str("\r\n");
    for number in 1..=33 {
        report.push_str(&format!(
                "| {number:02} | Mac | OK | OK | OK | OK | OK | OK | OK | QA | OK | OK | {OMITTED_CELL} |\r\n"
            ));
    }
    let full_report = format!("{report}{FOLLOWING}");

    let assert_preview = |terminal: &Terminal<TestBackend>, has_following: bool| {
        let text = terminal_text(terminal);
        let row = |value: &str| {
            text.lines()
                .position(|line| line.contains(value))
                .unwrap_or_else(|| panic!("missing {value:?}\n{text}"))
        };
        let first = row("01 ");
        let last = row("32 ");
        let clipped = row(MARKER);
        assert!(last == first + 31 && clipped == last + 1, "{text}");
        assert_eq!(text.matches(MARKER).count(), 1, "{text}");
        assert!(!text.contains(OMITTED_CELL), "{text}");
        assert!(!text.contains(OMITTED_ROW), "{text}");
        if has_following {
            let heading = row("Next steps");
            assert!(
                clipped < heading && row("Archive the report.") == heading + 1,
                "{text}"
            );
        }
    };

    let mut app = running_app("session-table-preview", "run-table-preview");
    let mut terminal = Terminal::new(TestBackend::new(60, 80)).unwrap();
    for (delta, original, has_following) in [
        (report.as_str(), report.as_str(), false),
        (FOLLOWING, full_report.as_str(), true),
    ] {
        app.handle_sse_event(AgentEvent::Token {
            content: delta.to_string(),
        })
        .unwrap();
        terminal.draw(|f| crate::ui::render(f, &app)).unwrap();
        assert!(app.chat.streaming);
        assert_preview(&terminal, has_following);
        assert_eq!(
            app.conversation_blocks()[0].copy_text().as_bytes(),
            original.as_bytes()
        );
    }
    app.handle_sse_event(AgentEvent::Complete { usage: usage() })
        .unwrap();
    assert!(!app.chat.streaming);
    assert_eq!(
        app.conversation_blocks()[0].copy_text().as_bytes(),
        full_report.as_bytes()
    );

    let mut saved = App::new(BambooClient::new("http://127.0.0.1:0"));
    saved.chat.history_loaded = true;
    saved.connected = true;
    saved.chat.messages = crate::history::map_history(vec![HistoryMessage {
        id: "history-table-preview".into(),
        role: "assistant".into(),
        content: full_report.clone(),
        ..Default::default()
    }]);
    terminal.draw(|f| crate::ui::render(f, &saved)).unwrap();
    assert_preview(&terminal, true);
    assert_eq!(
        saved.conversation_blocks()[0].copy_text().as_bytes(),
        full_report.as_bytes()
    );
    if std::env::var_os("BAMBOO_TUI_CAPTURE_TABLE_PREVIEW").is_some() {
        let mut compact = Terminal::new(TestBackend::new(60, 20)).unwrap();
        compact.draw(|f| crate::ui::render(f, &saved)).unwrap();
        let text = terminal_text(&compact);
        assert!(
            text.contains(MARKER) && text.contains("Archive the report."),
            "{text}"
        );
        eprintln!("TABLE PREVIEW CAPTURE\n{text}\nEND TABLE PREVIEW CAPTURE");
    }
}

#[test]
fn reducer_replay_is_idempotent_and_terminal_generations_never_regress() {
    fn reduce(state: &mut RunStatusState, replay: bool) {
        assert!(state.begin_server("run-one".to_string(), "2026-08-15T05:00:00Z".to_string()));
        state.tool_started("tool-one".to_string(), "read_file".to_string());
        state.tool_lifecycle(&RunToolStatus {
            id: "tool-one".to_string(),
            name: "read_file".to_string(),
            phase: ToolRunPhase::from_lifecycle("running", false),
            elapsed_ms: Some(17),
            is_mutating: false,
            auto_approved: true,
            summary: Some("reading".to_string()),
            error: None,
        });
        if replay {
            assert!(!state.begin_server("run-one".to_string(), "2026-08-15T05:00:00Z".to_string()));
            state.tool_started("tool-one".to_string(), "read_file".to_string());
        }
        state.set_compression("compact".to_string(), "running".to_string());
        state.set_compression("compact".to_string(), "completed".to_string());
        state.tool_finished("tool-one".to_string(), true, Some("done".to_string()));
        if replay {
            state.tool_finished("tool-one".to_string(), true, Some("duplicate".to_string()));
        }
        state.finish(RunPhase::Completed, "completed");
    }

    let mut uninterrupted = RunStatusState::default();
    reduce(&mut uninterrupted, false);
    let mut replayed = RunStatusState::default();
    reduce(&mut replayed, true);
    assert_eq!(replayed, uninterrupted);

    let settled = replayed.clone();
    assert!(!replayed.begin_server("run-one".to_string(), "2026-08-15T05:00:00Z".to_string()));
    replayed.mark_running();
    replayed.tool_started("late-tool".to_string(), "write_file".to_string());
    replayed.set_compression("compact".to_string(), "running".to_string());
    assert_eq!(replayed, settled, "late replay reopened a terminal run");

    assert!(replayed.begin_server("run-two".to_string(), "2026-08-15T05:01:00Z".to_string()));
    assert_eq!(replayed.phase, RunPhase::Running);
    assert!(replayed.tools.is_empty());
    let successor = replayed.clone();
    assert!(!replayed.begin_server("run-one".to_string(), "2026-08-15T05:00:00Z".to_string()));
    assert_eq!(
        replayed, successor,
        "an older run id attached state to its successor"
    );
}

#[test]
fn suspended_child_stays_waiting_in_summary_and_tree_until_resumed_and_completed() {
    let mut app = running_app("suspended-parent", "parent-run");
    let mut tree = SubagentTreeState::new(1, "suspended-parent".into());
    tree.install_root(SessionTreeSummary::placeholder("suspended-parent"));
    app.subagent_tree = Some(tree);
    let mut terminal = Terminal::new(TestBackend::new(160, 30)).unwrap();
    let started = || AgentEvent::SubAgentStarted {
        child_session_id: "nested-child".into(),
        title: Some("Nested child".into()),
    };
    let observed = |status: &str| AgentEvent::SubAgentCompleted {
        child_session_id: "nested-child".into(),
        status: status.into(),
        error: None,
    };
    app.handle_sse_event(started()).unwrap();
    app.handle_sse_event(observed("suspended")).unwrap();
    app.handle_sse_event(AgentEvent::SubAgentHeartbeat {
        child_session_id: "nested-child".into(),
    })
    .unwrap();
    assert_eq!(app.chat.sub_agents[0].status, "suspended");
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let tree_display = terminal_text(&terminal);
    assert!(
        tree_display
            .lines()
            .any(|line| { line.contains("‖ suspended") && line.contains("Nested child") }),
        "{tree_display}"
    );
    let tree = app.subagent_tree.take();
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let summary = terminal_text(&terminal);
    assert!(summary.contains("1 suspended"), "{summary}");
    assert!(summary.contains("0 done"), "{summary}");
    app.notifications_visible = true;
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let details = terminal_text(&terminal);
    assert!(
        details.contains("0 running, 1 suspended, 0 completed, 0 failed"),
        "{details}"
    );
    app.notifications_visible = false;

    // A child can resume after the parent turn's replay context is cleared.
    app.subagent_tree = tree;
    app.chat.clear_replay_reconciliation();
    app.handle_sse_event(started()).unwrap();
    let tree = app.subagent_tree.take().unwrap();
    assert_eq!(
        tree.nodes["nested-child"].status(),
        SubagentTreeStatus::Running
    );
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let resumed = terminal_text(&terminal);
    assert!(resumed.contains("agents 1 run/0 done"), "{resumed}");
    assert!(!resumed.contains("1 suspended"), "{resumed}");

    app.subagent_tree = Some(tree);
    app.handle_sse_event(observed("completed")).unwrap();
    let tree = app.subagent_tree.take().unwrap();
    assert_eq!(
        tree.nodes["nested-child"].status(),
        SubagentTreeStatus::Completed
    );
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let finished = terminal_text(&terminal);
    assert!(finished.contains("agents 0 run/1 done"), "{finished}");
    assert!(!finished.contains("1 suspended"), "{finished}");
    assert_eq!(app.chat.sub_agents.len(), 1);
}

#[test]
fn reducer_bounds_parallel_tool_and_subagent_detail() {
    let mut state = RunStatusState::default();
    state.begin_local();
    for index in 0..40 {
        state.tool_started(format!("tool-{index}"), format!("call-{index}"));
    }
    for index in 0..70 {
        state.subagent_started(format!("child-{index}"), false);
    }
    assert_eq!(state.tools.len(), MAX_RUN_TOOLS);
    assert_eq!(state.tools.front().unwrap().id, "tool-8");
    assert_eq!(state.sub_agents.len(), MAX_RUN_SUBAGENTS);
    assert_eq!(state.sub_agents.front().unwrap().id, "child-6");

    state.subagent_finished("child-69".to_string(), "completed");
    state.subagent_heartbeat("child-69".to_string());
    assert_eq!(
        state.subagent_counts(),
        SubAgentCounts {
            running: 63,
            completed: 1,
            ..Default::default()
        }
    );
}

#[test]
fn authoritative_summary_can_advance_terminal_generations_but_keeps_budget_cause() {
    let mut state = RunStatusState::default();
    state.finish(RunPhase::Completed, "completed");
    let completed_generation = state.generation;
    state.restore_summary(false, false, Some("failed"));
    assert_eq!(state.phase, RunPhase::Failed);
    assert!(state.generation > completed_generation);

    let mut budget = RunStatusState::default();
    assert!(budget.exceed_budget("max_total_tokens".to_string(), 100, 101));
    budget.restore_summary(false, false, Some("cancelled"));
    assert_eq!(budget.phase, RunPhase::BudgetExceeded);
    assert_eq!(
        budget.terminal_reason.as_deref(),
        Some("max_total_tokens: 101/100")
    );
}

#[test]
fn complete_lifecycle_reduces_tools_plan_compression_subagents_and_activity() {
    let mut app = running_app("session-life", "run-life");
    app.handle_sse_event(AgentEvent::ToolStart {
        tool_call_id: "read".to_string(),
        tool_name: "read_file".to_string(),
        arguments: serde_json::json!({"path": "README.md"}),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ToolStart {
        tool_call_id: "write".to_string(),
        tool_name: "write_file".to_string(),
        arguments: serde_json::json!({"path": "notes.md"}),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ToolLifecycle {
        tool_call_id: "write".to_string(),
        tool_name: "write_file".to_string(),
        phase: "finished".to_string(),
        elapsed_ms: Some(87),
        is_mutating: true,
        auto_approved: true,
        summary: Some("updating notes".to_string()),
        error: None,
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ContextCompressionStatus {
        phase: "compact".to_string(),
        status: "running".to_string(),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::PlanModeEntered {
        session_id: "session-life".to_string(),
        reason: Some("implementation".to_string()),
        pre_permission_mode: None,
        entered_at: None,
        status: None,
        plan_file_path: Some("plan.md".to_string()),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::SubAgentStarted {
        child_session_id: "child-life".to_string(),
        title: Some("review".to_string()),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ToolComplete {
        tool_call_id: "read".to_string(),
        result: ToolResult {
            success: true,
            result: "contents".to_string(),
        },
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ToolComplete {
        tool_call_id: "write".to_string(),
        result: ToolResult {
            success: true,
            result: "saved".to_string(),
        },
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ContextCompressionStatus {
        phase: "compact".to_string(),
        status: "completed".to_string(),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::PlanFileUpdated {
        session_id: "session-life".to_string(),
        file_path: "plan-v2.md".to_string(),
        content_summary: None,
        status: Some(PlanModeStatus::AwaitingApproval),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::PlanModeExited {
        session_id: "session-life".to_string(),
        approved: true,
        plan: None,
        restored_mode: None,
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::SubAgentCompleted {
        child_session_id: "child-life".to_string(),
        status: "completed".to_string(),
        error: None,
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::Complete { usage: usage() })
        .unwrap();

    assert_eq!(app.chat.run_status.phase, RunPhase::Completed);
    assert_eq!(app.chat.run_status.tools.len(), 2);
    assert!(app
        .chat
        .run_status
        .tools
        .iter()
        .all(|tool| tool.phase == ToolRunPhase::Completed));
    assert_eq!(
        app.chat.run_status.subagent_counts(),
        SubAgentCounts {
            completed: 1,
            ..Default::default()
        }
    );
    assert!(!app.chat.run_status.compression.as_ref().unwrap().active);
    assert!(!app.chat.run_status.plan.active);
    assert_eq!(
        app.chat.run_status.plan.file_path.as_deref(),
        Some("plan-v2.md")
    );
    assert!(!app.chat.streaming);
    let written = app
        .chat
        .messages
        .iter()
        .flat_map(|message| &message.tool_calls)
        .find(|tool| tool.id == "write")
        .expect("definitive ToolComplete remains visible after terminal lifecycle");
    assert_eq!(written.result.as_deref(), Some("saved"));
    for kind in [
        ActivityKind::Run,
        ActivityKind::Tool,
        ActivityKind::Compression,
        ActivityKind::Plan,
        ActivityKind::SubAgent,
    ] {
        assert!(
            app.notifications.iter().any(|entry| entry.kind == kind),
            "missing {kind:?} activity"
        );
    }
    assert!(app
        .notifications
        .iter()
        .filter(|entry| {
            entry.kind != ActivityKind::Notice
                && entry.session_id.as_deref() == Some("session-life")
        })
        .all(|entry| entry.run_id.as_deref() == Some("run-life")));
}

#[tokio::test]
async fn permission_and_input_waits_survive_unrelated_progress_until_resolution() {
    let mut app = running_app("session-wait", "run-wait");
    app.handle_sse_event(AgentEvent::ToolApprovalRequested {
        tool_call_id: "danger".to_string(),
        tool_name: "shell".to_string(),
        parameters: serde_json::json!({"cmd": "deploy"}),
    })
    .unwrap();
    assert_eq!(app.active_run_phase(), RunPhase::WaitingForPermission);

    app.handle_sse_event(AgentEvent::ExecutionStarted {
        run_id: "run-wait".to_string(),
        session_id: "session-wait".to_string(),
        started_at: "2026-08-15T05:00:00Z".to_string(),
    })
    .unwrap();
    assert_eq!(app.active_run_phase(), RunPhase::WaitingForPermission);

    app.handle_sse_event(AgentEvent::Token {
        content: "replayed output".to_string(),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ToolStart {
        tool_call_id: "late".to_string(),
        tool_name: "read_file".to_string(),
        arguments: serde_json::json!({}),
    })
    .unwrap();
    assert_eq!(
        app.active_run_phase(),
        RunPhase::WaitingForPermission,
        "progress hid a critical permission wait"
    );

    app.chat.run_status.resolve_wait();
    app.handle_sse_event(AgentEvent::NeedClarification {
        question: "Which target?".to_string(),
        options: Some(vec!["staging".to_string()]),
        tool_call_id: Some("question".to_string()),
        tool_name: Some("ConclusionWithOptions".to_string()),
        allow_custom: true,
        source: Some("pause_tool".to_string()),
    })
    .unwrap();
    assert_eq!(app.active_run_phase(), RunPhase::WaitingForInput);
    app.handle_sse_event(AgentEvent::Complete { usage: usage() })
        .unwrap();
    assert!(app.chat.streaming);
    assert_eq!(app.active_run_phase(), RunPhase::WaitingForInput);
    assert!(app
        .notifications
        .iter()
        .any(|entry| entry.kind == ActivityKind::Input));
}

#[test]
fn budget_stop_is_sticky_through_trailing_progress_and_complete() {
    let mut app = running_app("session-budget", "run-budget");
    app.handle_sse_event(AgentEvent::BudgetExceeded {
        kind: "max_tool_calls".to_string(),
        limit: 3,
        actual: 4,
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::ToolStart {
        tool_call_id: "late".to_string(),
        tool_name: "ignored".to_string(),
        arguments: serde_json::json!({}),
    })
    .unwrap();
    app.handle_sse_event(AgentEvent::Complete { usage: usage() })
        .unwrap();

    assert_eq!(app.chat.run_status.phase, RunPhase::BudgetExceeded);
    assert_eq!(
        app.chat.run_status.terminal_reason.as_deref(),
        Some("max_tool_calls: 4/3")
    );
    assert!(app.chat.run_status.tools.is_empty());
    assert!(!app.chat.streaming);
    assert!(app.chat.messages.last().is_some_and(|message| message
        .terminal_status
        .as_deref()
        .is_some_and(|status| status.contains("budget exceeded"))));
}

#[tokio::test]
async fn stop_failure_becomes_a_durable_failed_phase() {
    let mut app = running_app("session-stop", "run-stop");
    let turn_id = app.chat.current_turn_id.clone().unwrap();
    app.handle_event(AppEvent::StopFinished {
        session_id: "session-stop".to_string(),
        turn_id,
        stream_epoch: app.sse_epoch,
        result: Err("server unreachable".to_string()),
    });

    assert_eq!(app.chat.run_status.phase, RunPhase::Failed);
    assert_eq!(
        app.chat.run_status.terminal_reason.as_deref(),
        Some("stop failed: server unreachable")
    );
    assert!(!app.chat.streaming);
    assert!(app
        .notifications
        .iter()
        .any(|entry| { entry.kind == ActivityKind::Run && entry.text.contains("stop failed") }));
}

#[tokio::test]
async fn connection_retries_do_not_reset_the_active_run() {
    let mut app = running_app("session-net", "run-net");
    app.chat.run_status.connection = ConnectionStatus::Online;
    let (ready_tx, ready_rx) = watch::channel(false);
    app.sse_ready = Some(ready_rx);
    app.sse_task = Some(tokio::spawn(std::future::pending()));
    assert_eq!(
        app.active_connection_status(),
        ConnectionStatus::Reconnecting
    );

    let now = Instant::now();
    assert!(app.prepare_frame(now, true));
    assert!(!app.prepare_frame(now, false));
    ready_tx.send(true).unwrap();
    assert!(app.prepare_frame(now, false));
    assert!(!app.prepare_frame(now, false));
    assert_eq!(app.active_connection_status(), ConnectionStatus::Online);
    app.handle_session_sse_event(SessionSseEvent::TransportFailed {
        session_id: "session-net".to_string(),
        stream_epoch: app.sse_epoch,
        message: "retry budget exhausted".to_string(),
    })
    .unwrap();
    assert_eq!(app.active_connection_status(), ConnectionStatus::Offline);
    assert_eq!(app.chat.run_status.phase, RunPhase::Running);
    assert_eq!(app.chat.run_status.run_id.as_deref(), Some("run-net"));
}

#[test]
fn background_events_update_only_their_session_and_activity_group() {
    let mut app = running_app("session-background", "run-background");
    app.sse_epoch = 9;
    app.new_session();
    app.chat.session_id = Some("session-foreground".to_string());
    app.chat.history_loaded = true;

    app.handle_session_sse_event(SessionSseEvent::Event {
        session_id: "session-background".to_string(),
        stream_epoch: 9,
        event: Box::new(AgentEvent::Complete { usage: usage() }),
    })
    .unwrap();

    assert_eq!(app.chat.session_id.as_deref(), Some("session-foreground"));
    assert_eq!(app.chat.run_status.phase, RunPhase::Idle);
    let background = app.session_views.get("session-background").unwrap();
    assert_eq!(background.chat.run_status.phase, RunPhase::Completed);
    assert_eq!(
        background.chat.run_status.run_id.as_deref(),
        Some("run-background")
    );
    assert!(app.notifications.iter().any(|entry| {
        entry.kind == ActivityKind::Run
            && entry.session_id.as_deref() == Some("session-background")
            && entry.run_id.as_deref() == Some("run-background")
    }));

    app.notifications_visible = true;
    let mut terminal = Terminal::new(TestBackend::new(100, 30)).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let text = terminal_text(&terminal);
    assert!(text.contains("Activity center"), "{text}");
    assert!(text.contains("session session-back"), "{text}");
    assert!(text.contains("run run-backgrou"), "{text}");
}

#[test]
fn idle_ticks_skip_frames_until_input_or_animation() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    let mut terminal = Terminal::new(TestBackend::new(100, 30)).unwrap();
    let now = Instant::now();
    assert!(app.prepare_frame(now, true));
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let tick = app.spinner_tick;
    for i in 1..=50 {
        assert!(!app.prepare_frame(now + Duration::from_millis(i * 120), false));
    }
    assert_eq!(app.spinner_tick, tick);

    let now = now + Duration::from_secs(7);
    app.chat.sub_agents.push(SubAgentDisplay {
        child_session_id: "child".into(),
        title: Some("Review".into()),
        status: "running".into(),
        error: None,
    });
    assert!(app.prepare_frame(now, true));
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    assert!(app.prepare_frame(now + Duration::from_millis(120), false));
    app.chat.sub_agents[0].status = "completed".into();
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    assert!(!app.prepare_frame(now + Duration::from_millis(240), false));
}

#[test]
fn quiet_running_hud_keeps_animating_between_events() {
    let mut app = running_app("session-quiet", "run-quiet");
    let mut terminal = Terminal::new(TestBackend::new(100, 30)).unwrap();
    let now = Instant::now();
    assert!(app.prepare_frame(now, true));
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let first = terminal_text(&terminal);
    assert!(app.prepare_frame(now + Duration::from_millis(120), false));
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    assert_ne!(first, terminal_text(&terminal));
}

#[test]
fn activity_retention_and_transient_toast_expiry_are_independent() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("session-cap".to_string());
    app.chat.run_status.begin_local();
    for index in 0..220 {
        app.record_activity(
            ActivityKind::Tool,
            NoticeLevel::Info,
            format!("activity-{index}"),
        );
    }
    assert_eq!(app.notifications.len(), 200);
    assert_eq!(app.notifications.first().unwrap().text, "activity-20");

    let now = Instant::now();
    app.status_message = "temporary toast".to_string();
    assert!(app.prepare_frame(now, true));
    assert!(!app.prepare_frame(now + Duration::from_secs(4), false));
    assert!(app.prepare_frame(now + Duration::from_secs(6), false));
    assert!(!app.prepare_frame(now + Duration::from_secs(7), false));
    assert!(app.status_message.is_empty());
    assert_eq!(app.chat.run_status.phase, RunPhase::Starting);
    assert_eq!(app.notifications.len(), 200);
}

#[test]
fn typed_hud_and_activity_details_are_readable_at_60_80_120_columns() {
    let mut app = running_app("sess-ui-long", "run-ui-long");
    app.chat.permission_mode = SessionPermissionMode::Auto;
    app.chat.run_status.enter_plan(
        Some("review the implementation".to_string()),
        Some("plans/644.md".to_string()),
        Some(PlanModeStatus::Reviewing),
        Some("2026-08-16T00:00:00Z".to_string()),
        Some("default".to_string()),
    );
    app.chat
        .run_status
        .tool_started("tool-ui".to_string(), "write_workspace_file".to_string());
    app.chat.run_status.tool_lifecycle(&RunToolStatus {
        id: "tool-ui".to_string(),
        name: "write_workspace_file".to_string(),
        phase: ToolRunPhase::from_lifecycle("running", false),
        elapsed_ms: Some(87),
        is_mutating: true,
        auto_approved: true,
        summary: Some("editing".to_string()),
        error: None,
    });

    for width in [60, 80, 120] {
        let height = if width == 120 { 40 } else { 24 };
        let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
        terminal
            .draw(|frame| crate::ui::render(frame, &app))
            .unwrap();
        let text = terminal_text(&terminal);
        for label in ["PERM AUTO", "RUNNING", "ONLINE", "PLAN", "sess-ui-"] {
            assert!(
                text.contains(label),
                "{width}-column HUD missing {label:?}:\n{text}"
            );
        }
        assert!(text.contains("tool"), "{width}-column HUD lost activity");
    }

    app.chat.run_status.wait_for(RunPhase::WaitingForPermission);
    let mut compact = Terminal::new(TestBackend::new(60, 24)).unwrap();
    compact
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let compact_text = terminal_text(&compact);
    assert!(
        compact_text.contains("PERMISSION REQUIRED"),
        "{compact_text}"
    );
    assert!(compact_text.contains("ONLINE"), "{compact_text}");
    app.chat.run_status.resolve_wait();

    app.notifications_visible = true;
    let mut terminal = Terminal::new(TestBackend::new(80, 24)).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, &app))
        .unwrap();
    let text = terminal_text(&terminal);
    for value in [
        "run-ui-long",
        "write_workspace_file",
        "plans/644.md",
        "review the implementation",
    ] {
        assert!(
            text.contains(value),
            "activity detail missing {value:?}:\n{text}"
        );
    }

    app.handle_notifications_key(KeyEvent::new(KeyCode::Esc, KeyModifiers::empty()));
    assert!(!app.notifications_visible);
}
