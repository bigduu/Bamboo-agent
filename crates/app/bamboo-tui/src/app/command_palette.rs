//! Command discovery and exact insertion into the active composer.
use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommandPaletteTrigger {
    Slash,
    Global,
}

#[derive(Clone, Debug, PartialEq)]
pub enum CommandPaletteEntry {
    Builtin(ActionId),
    Server(Box<CommandItem>),
}

impl CommandPaletteEntry {
    pub(crate) fn key(&self) -> String {
        match self {
            Self::Builtin(action) => format!("builtin:{}", action.key()),
            Self::Server(command) => format!(
                "server:{}:{}",
                command.command_type.to_lowercase(),
                command.name
            ),
        }
    }

    pub(crate) fn display_name(&self) -> &str {
        match self {
            Self::Builtin(action) => action.label(),
            Self::Server(command) if command.display_name.trim().is_empty() => &command.name,
            Self::Server(command) => &command.display_name,
        }
    }

    pub(crate) fn description(&self) -> &str {
        match self {
            Self::Builtin(action) => action.description(),
            Self::Server(command) => &command.description,
        }
    }

    pub(crate) fn type_label(&self) -> &str {
        match self {
            Self::Builtin(_) => "ui",
            Self::Server(command) => &command.command_type,
        }
    }

    pub(crate) fn source_label(&self) -> &str {
        match self {
            Self::Builtin(_) => "builtin",
            Self::Server(command) => command
                .metadata
                .get("source")
                .and_then(serde_json::Value::as_str)
                .or_else(|| {
                    command
                        .metadata
                        .get("serverId")
                        .and_then(serde_json::Value::as_str)
                })
                .filter(|source| !source.trim().is_empty())
                .unwrap_or("server"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ComposerSnapshot {
    pub(super) lines: Vec<String>,
    cursor: (usize, usize),
    pub(super) attachments: Vec<ComposerAttachment>,
}

impl ComposerSnapshot {
    pub(super) fn capture(chat: &ChatState) -> Self {
        Self {
            lines: chat.textarea.lines().to_vec(),
            cursor: chat.textarea.cursor(),
            attachments: chat.composer_attachments.clone(),
        }
    }

    pub(super) fn still_matches(&self, chat: &ChatState) -> bool {
        self.lines == chat.textarea.lines()
            && self.cursor == chat.textarea.cursor()
            && self.attachments == chat.composer_attachments
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommandPaletteHitbox {
    pub index: usize,
    pub x: u16,
    pub y: u16,
    pub width: u16,
    pub height: u16,
}

impl CommandPaletteHitbox {
    pub(super) fn contains(&self, column: u16, row: u16) -> bool {
        column >= self.x
            && column < self.x.saturating_add(self.width)
            && row >= self.y
            && row < self.y.saturating_add(self.height)
    }
}

pub struct CommandPalette {
    pub epoch: u64,
    pub session_id: Option<String>,
    pub trigger: CommandPaletteTrigger,
    /// Search text without the leading slash. For slash invocation, the first
    /// whitespace-delimited token filters commands and the remainder is kept
    /// as command arguments.
    pub input: String,
    pub entries: Vec<CommandPaletteEntry>,
    pub visible: Vec<usize>,
    pub selected: usize,
    pub loading: bool,
    pub resolving_key: Option<String>,
    pub error: Option<String>,
    pub original_composer: ComposerSnapshot,
    pub hitboxes: RefCell<Vec<CommandPaletteHitbox>>,
    pub mouse_pressed_item: Option<usize>,
}

impl CommandPalette {
    pub(super) fn selected_entry(&self) -> Option<&CommandPaletteEntry> {
        self.visible
            .get(self.selected)
            .and_then(|index| self.entries.get(*index))
    }

    pub(super) fn search_query(&self) -> &str {
        match self.trigger {
            CommandPaletteTrigger::Slash => slash_input_parts(&self.input).0,
            CommandPaletteTrigger::Global => self.input.as_str(),
        }
    }

    pub(super) fn arguments(&self) -> &str {
        match self.trigger {
            CommandPaletteTrigger::Slash => slash_input_parts(&self.input).1,
            CommandPaletteTrigger::Global => "",
        }
    }

    pub(super) fn refresh_filter(&mut self, preserve_key: Option<String>) {
        // A pointer press is tied to the exact rendered result set. Any
        // catalog or query change invalidates those visible indices before a
        // later mouse-up can activate a different command in the same row.
        self.mouse_pressed_item = None;
        self.visible = ranked_indices(&self.entries, self.search_query(), command_search_text);
        self.selected = selected_index(&self.entries, &self.visible, preserve_key, |entry, key| {
            entry.key() == *key
        });
    }
}

fn slash_input_parts(input: &str) -> (&str, &str) {
    let query_end = input
        .char_indices()
        .find_map(|(index, character)| character.is_whitespace().then_some(index))
        .unwrap_or(input.len());
    let arguments = input[query_end..].trim_start_matches(char::is_whitespace);
    (&input[..query_end], arguments)
}

pub(super) fn command_search_text(entry: &CommandPaletteEntry) -> String {
    match entry {
        CommandPaletteEntry::Builtin(action) => {
            let alias = if *action == ActionId::OpenModelPicker {
                " effort"
            } else {
                ""
            };
            format!(
                "{} {} ui builtin {}{alias}",
                action.label(),
                action.description(),
                action.key()
            )
        }
        CommandPaletteEntry::Server(command) => format!(
            "{} {} {} {} {} {} {} {} {}",
            command.name,
            command.display_name,
            command.description,
            command.command_type,
            command
                .metadata
                .get("source")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default(),
            command
                .metadata
                .get("serverId")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default(),
            command
                .metadata
                .get("originalName")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default(),
            command.category.as_deref().unwrap_or_default(),
            command.tags.as_deref().unwrap_or_default().join(" ")
        ),
    }
}

pub(super) fn builtin_command_palette_entries() -> Vec<CommandPaletteEntry> {
    ActionId::palette_actions()
        .map(CommandPaletteEntry::Builtin)
        .collect()
}

/// Merge defensively while preserving the server's first-wins order. The
/// server already applies workspace > Project > global > preset > catalog >
/// MCP precedence; keeping the first `(type, name)` prevents a malformed or
/// mixed-version response from undoing that choice in the TUI.
pub(super) fn merged_command_palette_entries(
    commands: Vec<CommandItem>,
) -> Vec<CommandPaletteEntry> {
    let mut entries = builtin_command_palette_entries();
    let mut seen = HashSet::new();
    for command in commands {
        let key = (command.command_type.to_lowercase(), command.name.clone());
        if seen.insert(key) {
            entries.push(CommandPaletteEntry::Server(Box::new(command)));
        }
    }
    entries
}

enum PaletteAction<'a> {
    Builtin(ActionId),
    Resolve(&'a CommandItem),
    Insert(&'a str, &'static str),
}

impl App {
    // ── Discoverable command palette (Ctrl+K or leading slash) ──

    pub(super) fn open_command_palette(&mut self, trigger: CommandPaletteTrigger) {
        self.command_palette = Some(CommandPalette {
            epoch: self.command_palette_epoch,
            session_id: self.chat.session_id.clone(),
            trigger,
            input: String::new(),
            entries: builtin_command_palette_entries(),
            visible: Vec::new(),
            selected: 0,
            loading: true,
            resolving_key: None,
            error: None,
            original_composer: ComposerSnapshot::capture(&self.chat),
            hitboxes: RefCell::new(Vec::new()),
            mouse_pressed_item: None,
        });
        self.help_visible = false;
        self.notifications_visible = false;
        self.load_command_catalog(None);
    }

    fn next_command_epoch(&mut self) -> u64 {
        abort_task(&mut self.command_palette_task);
        self.command_palette_epoch = self.command_palette_epoch.wrapping_add(1);
        self.command_palette_epoch
    }

    fn load_command_catalog(&mut self, preserve_key: Option<String>) {
        let epoch = self.next_command_epoch();
        let Some(palette) = self.command_palette.as_mut() else {
            return;
        };
        palette.epoch = epoch;
        palette.resolving_key = None;
        palette.refresh_filter(preserve_key);
        let Some(tx) = self.event_tx.clone() else {
            palette.loading = false;
            palette.error = Some(
                "Command palette is not attached to an event loop; built-ins remain available"
                    .to_string(),
            );
            return;
        };
        palette.loading = true;
        palette.error = None;
        let session_id = palette.session_id.clone();
        let client = self.client.clone();
        self.command_palette_task = Some(tokio::spawn(async move {
            let result = loaded(client.list_commands(session_id.as_deref()).await);
            let _ = tx.send(AppEvent::CommandCatalogLoaded {
                epoch,
                session_id,
                result,
            });
        }));
    }

    /// A palette opened before a newly-created Session receives its id must
    /// not install the global catalog into that Session context. Keep the
    /// built-ins and query visible while starting a fresh scoped request.
    pub(super) fn rebind_command_palette_to_active_session(&mut self) {
        let Some(palette) = self
            .command_palette
            .as_mut()
            .filter(|p| p.session_id != self.chat.session_id)
        else {
            return;
        };
        let preserve_key = palette
            .selected_entry()
            .filter(|entry| matches!(entry, CommandPaletteEntry::Builtin(_)))
            .map(CommandPaletteEntry::key);
        palette.session_id.clone_from(&self.chat.session_id);
        palette.entries = builtin_command_palette_entries();
        self.load_command_catalog(preserve_key);
    }

    pub(super) fn close_command_palette(&mut self) {
        self.next_command_epoch();
        self.command_palette = None;
    }

    pub(super) fn handle_command_palette_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::CommandPalette, key);
        if action == Some(ActionId::Cancel) {
            self.close_command_palette();
            return;
        }
        let Some(palette) = self
            .command_palette
            .as_mut()
            .filter(|p| p.resolving_key.is_none())
        else {
            return;
        };
        if let Some(edit) = FilterEdit::from_key(action, key) {
            let preserve = palette.selected_entry().map(CommandPaletteEntry::key);
            edit.apply(&mut palette.input);
            palette.error = None;
            palette.refresh_filter(preserve);
        } else if let Some(selected) =
            picker_selection(action, palette.selected, palette.visible.len(), 8)
        {
            palette.selected = selected;
            palette.error = None;
        } else {
            match action {
                Some(ActionId::Refresh) if !palette.loading => {
                    let key = palette.selected_entry().map(CommandPaletteEntry::key);
                    self.load_command_catalog(key);
                }
                Some(ActionId::Activate) => self.activate_command_palette_selection(),
                _ => {}
            }
        }
    }

    pub(crate) fn command_palette_disabled_reason(
        &self,
        entry: &CommandPaletteEntry,
    ) -> Option<&'static str> {
        self.palette_action(entry).err()
    }

    fn palette_action<'a>(
        &self,
        entry: &'a CommandPaletteEntry,
    ) -> Result<PaletteAction<'a>, &'static str> {
        match entry {
            CommandPaletteEntry::Builtin(action) => match self.action_disabled_reason(*action) {
                Some(reason) => Err(reason),
                None => Ok(PaletteAction::Builtin(*action)),
            },
            CommandPaletteEntry::Server(_) if self.chat.streaming => {
                Err("Unavailable while an agent run is active")
            }
            CommandPaletteEntry::Server(_) if self.opening_session_id.is_some() => {
                Err("Composer commands are unavailable while a session is resuming")
            }
            CommandPaletteEntry::Server(_)
                if self.chat.session_id.as_ref().is_some_and(|session_id| {
                    self.deleting_session_id.as_deref() == Some(session_id.as_str())
                }) =>
            {
                Err("Composer commands are unavailable while the session is being deleted")
            }
            CommandPaletteEntry::Server(command) => {
                match command.command_type.to_ascii_lowercase().as_str() {
                    "prompt" | "workflow" => Ok(PaletteAction::Resolve(command)),
                    "skill" => Ok(PaletteAction::Insert(&command.name, "Skill")),
                    "mcp" => Ok(PaletteAction::Insert(&command.name, "MCP")),
                    _ => Err("Unsupported server command type"),
                }
            }
        }
    }

    pub(super) fn activate_command_palette_selection(&mut self) {
        if let Some(palette) = self.command_palette.as_mut().filter(|palette| {
            palette.trigger == CommandPaletteTrigger::Slash
                && palette.search_query().eq_ignore_ascii_case("loop")
        }) {
            if !palette.original_composer.still_matches(&self.chat) {
                palette.error = Some("Composer changed while selecting; draft preserved".into());
                return;
            }
            let draft = format!("/{}", palette.input.trim());
            self.install_command_draft(draft);
            self.close_command_palette();
            let send = self.action_key_phrase(ActionContext::Chat, ActionId::SendMessage, "sends");
            self.status_message = format!("Loop command inserted · {send}");
            return;
        }
        let Some(palette) = self.command_palette.as_ref() else {
            return;
        };
        let Some(entry) = palette.selected_entry() else {
            let reason = if palette.loading {
                "Commands are still loading"
            } else {
                "No command matches the current query"
            };
            if let Some(palette) = self.command_palette.as_mut() {
                palette.error = Some(reason.into());
            }
            return;
        };
        match self.palette_action(entry) {
            Ok(PaletteAction::Builtin(action)) => {
                self.close_command_palette();
                self.handle_global_action(action);
            }
            Ok(PaletteAction::Resolve(command)) => self.resolve_command_into_composer(
                command.command_type.clone(),
                command.name.clone(),
                entry.key(),
            ),
            Ok(PaletteAction::Insert(name, kind)) => {
                self.insert_slash_command(name.to_owned(), kind)
            }
            Err(reason) => {
                if let Some(palette) = self.command_palette.as_mut() {
                    palette.error = Some(reason.into());
                }
            }
        }
    }

    fn resolve_command_into_composer(
        &mut self,
        command_type: String,
        command_name: String,
        command_key: String,
    ) {
        let Some(tx) = self.event_tx.clone() else {
            if let Some(palette) = self.command_palette.as_mut() {
                palette.error = Some(
                    "Command resolution cannot run without the event loop; draft preserved"
                        .to_string(),
                );
            }
            return;
        };
        let epoch = self.next_command_epoch();
        let Some(palette) = self.command_palette.as_mut() else {
            return;
        };
        let session_id = palette.session_id.clone();
        let arguments = palette.arguments().to_string();
        palette.epoch = epoch;
        palette.resolving_key = Some(command_key.clone());
        palette.error = None;
        let client = self.client.clone();
        self.command_palette_task = Some(tokio::spawn(async move {
            let result = loaded(
                client
                    .get_command(
                        &command_type,
                        &command_name,
                        session_id.as_deref(),
                        (!arguments.is_empty()).then_some(arguments.as_str()),
                    )
                    .await,
            );
            let _ = tx.send(AppEvent::CommandResolved {
                epoch,
                session_id,
                command_key,
                result,
            });
        }));
    }

    fn insert_slash_command(&mut self, name: String, kind: &str) {
        let Some(palette) = self.command_palette.as_mut() else {
            return;
        };
        if !palette.original_composer.still_matches(&self.chat) {
            palette.error =
                Some("Composer changed while selecting; draft was not replaced".to_string());
            return;
        }
        let arguments = palette.arguments();
        let mut draft = format!("/{}", name.trim_start_matches('/'));
        if !arguments.is_empty() {
            draft.push(' ');
            draft.push_str(arguments);
        }
        self.install_command_draft(draft);
        self.set_tab(Tab::Chat);
        self.close_command_palette();
        let send = self.action_key_phrase(ActionContext::Chat, ActionId::SendMessage, "sends");
        self.status_message = format!("{kind} command inserted — review; {send}");
    }

    pub(super) fn install_command_draft(&mut self, content: String) {
        let lines = content.split('\n').map(str::to_owned).collect::<Vec<_>>();
        let row = lines.len().saturating_sub(1).min(u16::MAX as usize) as u16;
        let column = lines
            .last()
            .map(|line| line.chars().count())
            .unwrap_or_default()
            .min(u16::MAX as usize) as u16;
        let mut textarea = TextArea::from(lines);
        textarea.set_placeholder_text(self.chat_placeholder());
        apply_textarea_palette(&mut textarea, self.theme);
        textarea.move_cursor(CursorMove::Jump(row, column));
        self.chat.textarea = textarea;
    }
}
