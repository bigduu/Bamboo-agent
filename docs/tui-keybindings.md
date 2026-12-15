# TUI keybindings

The Bamboo TUI resolves every key through one action registry. Press `F1` to
see the bindings that are active after configuration; the same resolved labels
are used in tab headers, dialog footers, and the command palette.

## Chat workspace

With a local Bamboo server, a fresh chat uses the directory where you launched
`bamboo tui`. If the Host requires a Project for that directory, the TUI
displays the conflict and does not resubmit the message. Open a Session in
the intended Project to continue. A new chat created
with an inherited Project uses that Project's default workspace. Existing chats
use their saved workspace. Remote servers resolve new workspaces from their own
configuration.

Press `/` at the start of the draft or `Ctrl+K` to open Functions. The menu
searches built-in actions and commands available to the active Bamboo session.
`Ctrl+O` opens the model and reasoning picker. Use the Left and Right keys to
change the reasoning level for supported models, then press Enter to apply the
execution profile. Use **Switch session** in the header or `Ctrl+P` to search
sessions. Click a row or press Enter to open the selection.

On macOS, press `Ctrl+V` in the composer to paste a screenshot from the
system clipboard. `Cmd+V` also works when your terminal forwards that key
to Bamboo. Click `×` on the screenshot to remove it. Enter sends the draft
with its image attachments, including an image-only draft.

Markdown tables in assistant replies take shape as the header separator arrives.
Column alignment follows the separator, and long cells wrap to fit the terminal.

In chat, click **Open chat** on a sub-agent row to read its conversation. The
**Sub-agents** button opens the session tree, where you can also click a row to
open it. A child session shows **← Parent** in the header. Click it or press
`F4` to return to the immediate parent.

Search for **Terminal settings** in Functions to adjust appearance, expansion of
new tool blocks, and toolbar hints for the current terminal process.
**Mermaid diagrams** switches preview borders and connectors between Unicode and
ASCII. The server configuration and permission policy entries open the
corresponding Bamboo views.

Settled Mermaid flowcharts can preview one connected path in `TD` or `LR`.
For example, `A[Start] -->|ready| B{Check} --> C(Done)` shows a rectangle, a
decision node, and a rounded node. A bare ID uses its label when one was
defined.

Settled Mermaid sequence diagrams show participant lifelines and messages in
source order. Use `participant ID` or `participant ID as Display name`. An
undeclared participant appears at its first message. Use `->>` for a solid
message or `-->>` for a dotted message between distinct participants. The
preview supports up to six participants and twelve messages within 4 KiB.
Labels are single-line plain text. Participant IDs begin with a letter or
underscore and may contain letters, digits, underscores, and single internal
hyphens, as in `edge-api`, `_worker2`, and `缓存`. Use a first segment outside
Mermaid's reserved keywords and keep `x` or `X` away from the position after a
hyphen, where it can denote an arrow. [Mermaid sequence syntax](https://mermaid.js.org/syntax/sequenceDiagram.html)

Settled `stateDiagram-v2` fences can preview one top-down path. Write
`Waiting --> Working` or `Waiting --> Working: Start` for a transition.
`[*]` on the left marks the initial state, and `[*]` on the right marks the
final state. Give each state at most one plain label with `ID: Description`
or `state "Description" as ID`. Ordinary state IDs use letters, digits, and
underscores and begin with a letter or underscore. The initial and final
markers reserve `root_start` and `root_end` respectively. The preview fits
eight path nodes total, including endpoint markers, in 4 KiB. Branches, cycles,
composite or concurrent states, and direction or shape directives use the
source view. [Mermaid state syntax](https://mermaid.js.org/syntax/stateDiagram.html)

The transcript shows the original diagram source while the reply streams, when
the syntax is unsupported, or when the diagram is wider than the terminal.
Select the Mermaid fence to copy its source after the reply settles.

Press `Esc` to park an approval in chat and `Ctrl+Q` to reopen it. The current
draft remains in the composer.

## Load a keymap

Pass a JSON file to either CLI surface:

```console
bamboo tui --keymap ./tui-keymap.json
bamboo-tui --keymap ./tui-keymap.json
```

`BAMBOO_TUI_KEYMAP` supplies the path when `--keymap` is omitted. The flag has
precedence over the environment variable.

```json
{
  "version": 1,
  "leader": "Ctrl+\\",
  "leader_timeout_ms": 750,
  "bindings": [
    {
      "context": "global",
      "action": "show-help",
      "keys": ["F6", "Leader h"]
    },
    {
      "context": "chat",
      "action": "insert-newline",
      "keys": ["Alt+Enter"]
    },
    {
      "context": "navigation",
      "action": "switch-tab-6",
      "unbind": true
    }
  ]
}
```

An override replaces all defaults for that exact context/action pair. Use
`unbind: true` instead of `keys` to remove it. A sequence is written with
space-separated strokes, such as `"Leader h"`; alternatives are separate
items in `keys`. Key names are case-insensitive and support `Ctrl`, `Alt`,
`Shift`, arrows, `Home`, `End`, `PageUp`, `PageDown`, `Tab`, `Backspace`,
`Delete`, `Esc`, `Enter`, and `F1` through `F24`.

The leader timeout must be 200–5000 ms. `Esc` cancels a pending sequence, a
focus change cancels it, and an unmatched continuation reports the exact
sequence instead of falling through to another action. If an input event wins
the timer race after expiry, it is reprocessed as a fresh key instead of being
discarded. A single-stroke global quit binding always preempts a pending
sequence or a focused-context prefix; longer bindings that contain the same
stroke anywhere are rejected as unreachable.
Custom leaders that depend on enhanced terminal key reporting are rejected so
every generated leader fallback remains portable.

## Contexts and action IDs

Action and context IDs are stable kebab-case strings:

- `global`: `quit-or-stop`, `show-help`, `show-notifications`,
  `open-command-palette`, `new-session`, `reopen-pending-question`,
  `open-model-picker`, `open-session-picker`, `open-parent-session`, `stop-run`, `open-config-tab`,
  `open-terminal-settings`, `open-chat-tab`, `open-sessions-tab`, `open-mcp-tab`,
  `open-skills-tab`, `open-schedules-tab`, `next-tab`, `previous-tab`
- `navigation`: `show-help`, `switch-tab-1` through `switch-tab-6`
- `chat`: `stop-run`, `toggle-details`, `open-slash-palette`, `send-message`,
  `insert-newline`, transcript scrolling, and `focus-conversation-blocks`
- `conversation-block`: focus/scroll/copy/activate actions and
  `toggle-details`
- `help`, `notifications`, `question-options`, `question-custom`,
  `question-number`, `question-inspect`: their displayed navigation,
  answer, inspect, copy, and cancel actions; numbered shortcuts use
  `quick-answer-1` through `quick-answer-9`
- `serve-offer`, `session-delete-confirm`, `schedule-delete-confirm`:
  `confirm` and `reject`
- `sessions`, `mcp`, `schedules`, `schedule-form`, `skills`, `config`,
  `config-editor`: the actions shown in the corresponding F1 group
- `schedules`: `edit-schedule-interval` defaults to `i` on a saved Interval
  schedule. In `schedule-interval`, `activate` saves, `backspace` edits the
  period, and `cancel` closes the editor.
- `session-picker-browse`, `session-picker-rename`,
  `session-picker-pinning`, `model-picker`, `command-palette`, `terminal-settings`: the actions
  shown in each picker group

Use the F1 reference to confirm the exact resolved action labels before
distributing a keymap.

## Run-status HUD and activity center

The Chat footer is a typed, per-session HUD. It keeps permission posture,
run phase and id, connection state, plan mode, the current tool, compression,
sub-agent counts, and budget failures separate from the short-lived status
message. The session picker carries session-scoped activity when work continues
outside the foreground. Text labels accompany every
color and symbol. Press `Ctrl+L` to open the Activity center, where durable
entries are grouped by session and run; `Enter` opens the newest linked
session. The center retains at most 200 entries.

Run transitions are reduced as follows:

- local send: `idle|terminal -> starting`; the matching
  `execution_started` supplies the run id and enters `running`;
- tokens, reasoning, tool activity, and a resumed answer keep a non-terminal
  generation `running`;
- clarification and approval events enter `waiting for input` and
  `waiting for permission`; an authoritative resolution returns to `running`;
- a stop request enters `stopping`; its response ends in `cancelled`, or
  `failed` when the request itself fails;
- `complete`, `cancelled`, `error`, and `budget_exceeded` enter sticky terminal
  phases. Later replayed progress for that generation is ignored;
- only a previously unseen `execution_started` run id or an explicit local
  send can create a successor generation. Recently seen ids are retained so a
  delayed start cannot reopen an older run;
- SSE readiness maps to `connecting`, `online`, and `reconnecting`; exhausted
  transport retries map to `offline`. Reconnection does not reset run state.

Tool and sub-agent lifecycles are independently keyed by their protocol ids,
so overlapping work cannot overwrite a sibling. Their terminal states are
also sticky unless the existing child-generation reconciliation proves a
successor. Run detail is bounded to the latest 32 tools and 64 sub-agents.
Transient footer messages expire after five seconds without clearing any of
these durable fields.

## Validation and terminal safety

The complete custom layer is applied atomically. Unknown fields, versions,
contexts, actions, or key names; duplicate overrides; collisions; ambiguous
prefixes; and unreachable required actions reject the file. The TUI reports
the path and reason, then uses all built-in defaults—never a partially applied
map.

Global sequences whose first stroke is printable are rejected so normal Chat
text cannot be captured as the start of an application action. When bindings
from several active contexts share a prefix, the focused/modal context has
priority over a shorter binding from a lower context; compatible longer
continuations remain available across the context stack. Custom `Ctrl+S`,
`Ctrl+Q`, and `Ctrl+Z` bindings are
rejected because terminal flow control, multiplexers, SSH, or signal handling
can consume them. Built-in compatibility aliases for `Ctrl+S`/`Ctrl+Q` always
have leader or function-key alternatives. `Alt+Enter` is the portable newline
default; `Shift+Enter` remains an additional enhanced-keyboard alias. Release
events are ignored, and held-key repeats cannot repeat confirmation,
submission, deletion, or lifecycle actions.
