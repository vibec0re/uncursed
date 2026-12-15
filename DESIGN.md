# uncursed: the design

The concept, its decisions and the experiments behind them are in `/containers/localinfer/cursed/CONCEPT.md`. This
file says what is built. How to build and run it, and what is not built, is in [README.md](README.md).

uncursed is a "meta model": a proxy that looks like a normal Anthropic Messages endpoint to the client (Claude Code,
any harness). Behind it the backend (the Thors, via thor-router) sees a rewritten conversation that stays short. It is
four things: the store of messages, a `log.md` per session, the compacted state, and one tool.

## One file, one tool

```
a session's directory
  log.md            every message, appended as it arrives                    written by code

log_shell(cmd)      the one tool: a shell in that directory, in a sandbox, read-only
                    grep, sed, awk, jq, python3 and the usual small tools
                    a knob swaps it for log_python(code): Python 3, a fresh process for every call

tasks, same model
  conversation      answers the user and may look things up                  in the turn
  compaction        writes the compacted state                               behind the session
```

- **The log is the memory.** `log.md` is the text of every message, tool calls and results included, each under a
  header that code writes: position, role, time. It only grows, and it holds every branch: a grep also returns text
  from rewound branches. Line numbers are its address. The store stays the record, and `log.md` can be rebuilt from
  it. `log.md` is the event log, and the compacted state is its one derived view.
- **Recall is the model at a shell.** It greps, reads around a hit and greps again. The calls never enter the log.
- **Nothing is written.** The directory is read-only for every call. So the model organizes each lookup, and nothing
  it works out lasts to the next turn.
- **The proxy sets little and states facts.** The conversation is told where the log is, what the tool is, and the
  line of the log above which everything is out of its view. It is not told to look.
- **Every call has limits**: 10 s and 6,000 characters a call, 1,000 a line, 8 rounds a turn.
- **Python is behind a knob, and the shell is the default.** The knob swaps the shell for `log_python(code)` in the
  same sandbox with the same limits. With the shell as the tool, `python3` is still on its path.
- **The tool's name says what it is and what it is for**: `log_shell`, `log_python`. That keeps clear of a harness's
  own `shell` or `python`, and of a harness's own memory.

## What it replaces

localmaxxing, which uncursed was forked from, has hand-built views between the model and its history. uncursed has
none of them:

| Hand-built in localmaxxing | In uncursed |
| --- | --- |
| The four verbs of the `memory` tool | The shell |
| The full-text index: trigrams, stemming, hit windows | `grep` |
| Episodes, the memory index, topic merges above 40 entries | Nothing. The log holds it |
| The digest: facts filed by topic in a second pass | Nothing. The log holds it |
| The facts archive: every item an older state held | The log |
| The speculative rollout: a `<speculation>` block after the state | Nothing |

The compacted state stays as it is. The bet is that with a shell over the log the reader does as well as with the
four verbs and the built views. A part is added only when a number asks for it (CONCEPT.md).

## What the backend sees

```
client sends:  [sys+tools][u0 "hi"][a1][u1] … [a_k][u_k] │ [a_k+1][u_k+1] … [a_N]
Thor sees:     [sys+tools+log_shell]                     │
               [u: FIRST BLOCK · REMINDERS · STATE]      │ [a_k+1][u_k+1] … [a_N]
                                                          └ raw tail, verbatim
```

The one user message that stands for messages #0 to #k is the warm block. It has, in this order:

- **`<context-compaction>`**: the first block, one line. It says which messages were moved out, that every message is
  in `log.md`, what the tool is, and the line of `log.md` above which everything is out of view. That is the first
  header after the last message the state covers: where the first message still in view starts, unless a reply was
  made again there.
- **Reminders**: harness `<system-reminder>` blocks of the first user message and inline `system` messages of the
  folded part, lifted out by code, kept verbatim and deduplicated. They are instructions, not something to summarize.
- **`<compacted-state>`**: task, the user's instructions, verified facts, changes made, dead ends, plan, where things
  stood. Nothing follows it.

The user's own words of the first message are not repeated here (localmaxxing kept them when short, as
`<original-request>`; removed on 2026-12-14). Like every message they are in `log.md`, and the compactor reads them
with the rest. Often they are just a greeting.

The raw tail starts at an assistant message, so every `tool_result` keeps its `tool_use` and roles alternate. The
client gets the backend's usage numbers, so it sees a small context and does not compact on its own.

The warm block of a state is rendered at its first use and then frozen, so the backend's prefix stays the same bytes
between swaps. A frozen block that names another tool than the request's (after a change of `tool.kind` or
`tool.name`, or when the client's tools changed what ours is called) is rendered again.

## The store

SQLite (`src/store.rs`), four tables:

- `messages`: every message a client ever sent (and, in cursed mode, the reply of every turn: "Cursed mode"), under
  the hash of the prefix that ends with it. Rewinds and branches simply coexist. `log_line` is the line of the message's header in `log.md`.
- `states`: every compacted state, with the range it covers, the hash of that prefix, and its frozen warm block.
- `expansions`: the hidden rounds of the tool, one record for a turn that had calls. Its key is the turn's place
  (`at`, the hash of the messages before the reply) and the fingerprint of the reply as the client sends it back.
- `convs`: one row per conversation: the state in use, the last backend, counters, and in cursed mode the name of
  its API key (`key`, set once; NULL: a log of its own).

A store file that holds a table of the removed design (`episodes`, `facts`, `digest`, `messages_fts`) was written by
localmaxxing or by a build of uncursed that still had the hand-built views. It is refused, and neither the file nor
its `-wal` file is written.

A store whose `expansions` table has no column `at` was written by the build that kept a turn's record under the
reply's fingerprint alone. Such a record does not say where its turn was, so it cannot be placed. The open drops the
rows and makes the table anew, the journal gets one line (`expansions_dropped`, with the number of rows), and
nothing else of the store changes. The turns of those rows are sent as the client has them. The refusal above is
looked at first: localmaxxing's store has an `expansions` table without `at` too, and it is refused, not changed.

`store.path` is resolved once, to the file itself (not a link to it) and from the root. The look and the open both
take that name, so they go to the same file. A path that starts with `file:` is a file name too, not a URI as SQLite
would read it. A file with a second name (a hard link) is refused, whatever it holds: SQLite keeps the `-wal` file
beside one name only, so by the other name the look would miss the tables of a young store, and the open would start
a second `-wal` for the one file.

The look goes in two steps:

1. The one file is read as SQLite's `immutable`: nothing is locked, written or made. A store that was checkpointed
   once has its tables in that file, so a store that ran for a while is refused here, also while its proxy runs.
2. Only when that shows no such table and a `-wal` file is beside the store: a plain read-only open, which reads the
   `-wal` too (a young store can have its tables there only). For that moment uncursed is a reader of the store:
   SQLite writes the reader's place into the `-shm` file beside it, and makes that file when it is missing.

## The log

`<log.dir>/<conv>/log.md` (`src/logfile.rs`; in cursed mode the log of a key, below): the text of every message the
proxy stores, appended when it is stored (by `/v1/messages`, `count_tokens` or `/meta/ingest`). The model reads it
with its tool, and nothing else does.

```
## #12 assistant 2026-12-12 09:05
Looking.
→ Bash: {"command":"ls"}

## #13 user 2026-12-12 09:05
← result: a.txt
```

- A message is a header line (`## #<position> <role> <time>`, the time the message was stored, UTC), then its text:
  thinking as `[thinking] …`, a tool call as `→ name: {input}`, a result as `← result: …`, an image as `[image]`. One
  empty line stands between two messages.
- After a rewind the positions repeat. Every line break in a message is written as `\n`, and NUL as U+FFFD. A line of
  a message that starts with `## #` gets one space in front, so `grep '^## #'` finds the headers and nothing else.
- A write that fails does not fail the request: the event `log_append_failed` is logged, and the message has no
  `log_line`. `uncursed rebuild-logs` writes every log again from the store. It forgets the frozen warm blocks of
  every session it writes: a block names a line of the log, and the next use renders it again.

## Compaction

Jobs run in the background on the compactor backends (`src/compactor.rs`, planned in `src/plan.rs`): through
thor-router as background jobs, they land on the Thor with room. The conversation never waits for one.

- **Update (P)**: the newest state and the next part of the conversation go in, edits to the state come out.
- **Rebuild (I)**, the first job, every `rebuild_every`-th job, and the job after a state over `state_max`: an
  older rebuild (or nothing) and all raw messages since it go in, a fresh state comes out. Loss compounds only
  between rebuilds.
- **What a state drops stays in the log.** The compactor is told so: every message stays in a log file that the
  agent can search with a tool, so the state must say what exists.
- **State budget**: a state over `state_max` is shrunk right after its job by one or two small compactor calls
  (removals and merged items). One still over 1.5 × `state_max` loses its oldest facts, changes and dead ends, never
  instructions.
- **Swap**: the first state is swapped in when the raw conversation passes `swap_at`. The state in use then stays
  until the live context passes `swap_at` again and a newer one is ready, so the backend's prefix cache keeps
  hitting between swaps.
- **Rewinds**: a state applies to a request only when the request has the state's prefix (by hash). Otherwise the
  newest state that still matches is used, or the raw conversation.
- **Emergency trim**: when compaction failed or is far behind and the view is over `max_live`, the oldest
  uncompacted messages are left out, with a `<compaction-gap>` note that says where they are in `log.md`: the
  lines where the gap starts and where it ends.

## The tool in a turn

`src/proxy.rs` runs the turn, `src/sandbox.rs` the calls.

- **Offered** whenever the body is rewritten: from the first swap on, and after an emergency trim (in cursed mode, for
  a session of a key, from the first request: "Cursed mode"). It is the last
  tool of the request. If the client has a tool of the same name, ours gets `_meta` at its end.
- **A call** is `log_shell(cmd)`, a command line for `sh -c`, or `log_python(code)`. Its result is what the command
  printed, then `[exit code: N]`.
- **Hidden**: the proxy runs the calls itself, sends call and result back to the backend and keeps streaming into the
  one message the client gets. The rounds are kept in the store and sent to the backend again on later turns. A
  turn's record is found again by its place (the messages before the reply, as the later request has them) and by
  what the client saw of the reply: two turns with the same visible answer keep their own rounds, and a client that
  changed an earlier message gets the turn as it has it. A call next to client tool calls gets its result put
  beside the client's results in the next request. Nothing of the calls is written to `log.md`.
- **The limits of a turn**: the calls of one reply run side by side, at most 8 of them. After `tool.max_rounds`
  rounds, or once the hidden rounds and the request together pass `meta.max_live`, the results go back with one
  sentence that says the tool is gone, and the next request goes out without it. A call after that is refused, and
  the turn ends.
- **A turn without an answer**: when a turn would end with no text and no client tool call for the client, the proxy
  writes one line of its own, and the line says what ended the turn: the lookups ran out (with the rounds or the
  token limit), or the model ended its reply without writing an answer. Until 2026-12-14 the first line was shown
  for both. Qwen4 had ended 4 of 1,282 replies of one session with only its thinking, after no lookup.
- **A turn that ends early**: when a streaming client leaves, the running calls are killed and no further request
  goes to the backend. A call in a reply that did not stop for its tool calls is not run and gets a result that says
  so. When a round after the first fails, a client that does not stream gets HTTP 502, and a streaming client an
  `error` event.
- **A call that cannot run** (no sandbox, no `log.md`, the sandbox does not start the command) has the result
  `[the log_shell tool failed]` with `is_error`. The reason is in the journal only.

## The sandbox

Every call runs under bubblewrap, as the tool of the experiments did
(`cursed/evidence/2026-12-11/maxx/sandbox.mjs`).

- Inside there is `/log` with `log.md` (read-only, the working directory), `/bin` with `sh`, coreutils, `grep`,
  `sed`, `awk`, `rg`, `jq` and `python3`, `/dev`, and a `/tmp` of 64 MiB that is empty at every call. There is no
  network and no other file of the host. The environment is `PATH`, `LANG` and `RIPGREP_CONFIG_PATH`, and what the
  shell sets itself. A command can still ask the kernel for the host's name, its release, the number of processors
  and the numbers of the proxy's user and group.
- A call is killed after `tool.seconds`. Its result shows `tool.out_chars` characters of the output and
  `tool.line_chars` of a line, and says where it was cut.
- A call starts with no descriptor beyond stdin, stdout and stderr (this needs Linux 5.11), with a session keyring
  of its own, and under a seccomp filter: `add_key`, `request_key` and `keyctl` fail, and so does every system call
  of the 32-bit or the x32 table.
- A call whose caller went away is killed once its sandbox has started the command.
- Where a systemd user scope can be made, a call runs in one (2 GiB of memory, no swap, 300 tasks). Elsewhere it
  runs under bubblewrap alone, with lower limits per process. The `listening` event says which.
- The programs come from the flake's package `tools`, and the environment variable `UNCURSED_TOOLS` names that
  directory. With `meta.enabled` the proxy does not start without it, and not when a first call in the sandbox
  fails.

## Cursed mode

`uncursed --cursed`: the sessions of one API key share one `log.md`, and it never ends (CONCEPT.md, "Later: cursed").
The mode is the daemon's option (`Config::cursed`, not read from the file): each deployed instance is one model name.
Without it nothing below happens, and the proxy is the one described above.

- **The key** of a request is its `x-api-key`, or else its `authorization` without its leading `Bearer ` (both
  trimmed, the scheme in any case; `Bearer` with no token after it is no key). It goes by its name, `k` and the first
  32 hex digits of its SHA-1 (`canon::key_hash`). The key's text is never stored, written to a file, put in a name or
  journaled. A request without a key is served as without `--cursed`, and the journal says so once per session
  (`cursed_no_key`).
- **The session under its key.** The name of the key is part of the conversation key: `h` + the hash of
  `<key>/<session>/<agent>`, or `c` + the hash of `<key>\n` and what is hashed without a key. The same session
  header with another key is another conversation: states, hidden rounds and logs stay apart. `convs.key` keeps the
  key of a conversation. It is written when the session is first seen, before any of its messages, and never
  changed; the session goes by its row's key from then on. A request whose own key differs from its session's
  (another key, none where the row has one, or the other way round) is refused the meta layer and sent upstream as
  it came, with nothing stored (`key_mismatch`): it came to the session by its name alone (a session header or a
  prompt made to hash like that of another key, or a collision of the 64-bit hash), so isolation does not rest on the
  hash. A store without the column gets it at the open, NULL in every row, and those sessions keep their own logs.
- **One log for the key**: `<log.dir>/<key>/log.md`, the messages of every session of the key in the order they are
  stored. Every header has a fifth part, the conversation: `## #<n> <role> <date> <time> <conv>`. Positions count
  per session. The lock that keeps one append at a time belongs to the file, not to the session: the sessions of a
  key append one after the other, never inside each other's message, so the file has its messages in the order of
  their rows. `rebuild-logs` writes it again from the rows of all the key's sessions in that order (row id), and
  clears the frozen warm blocks of all of them.
- **The tool reads the key's log.** A session of a key runs its calls over the key's `log.md`, and the sandbox mounts
  that one file: a session of one key cannot read the log of another. The tool's description says that the log
  holds the other conversations of the key, under headers with the conversation.
- **The reply of every turn.** With `meta.enabled` (without it no turn runs here), a turn of a session of a key that
  ends with an answer stores the reply as the client got it, as message #n of the conversation (n: the request's messages) under the hash that `canon::chain` gives it, and
  appends it like any stored message, before the client has the end of the message. So the last reply of a session
  is in the log. A request that brings it back finds it by its hash and appends nothing; one that brings it back
  changed brings another message, which is stored and appended too. A turn without an answer stores nothing, and
  neither does one whose round failed.
- **The tool from the first request.** With `meta.enabled` every request of a session of a key offers the tool. Without
  a compacted state nothing is cut: the client's messages, with the hidden rounds of earlier turns put back from #0
  on, our tool after the client's, and the note. With a state the request is the one above, plus the note. Either way
  the turn runs its calls as any turn with the tool does (rounds, limits, records, `tool_turn`), the `turn` event has
  `"cursed": true`, count_tokens counts the same body, and the emergency trim keeps the note.
- **The note**, at the end of the system prompt (after an empty line, as one more text block, or as the system prompt
  of a request without one):

  ```
  <conversation-log>
  Every message of this conversation and of the other conversations made with the same API key is in log.md, and
  the `log_shell` tool gives you a shell in the directory that holds it. A header line there ends with the name of
  its conversation; this one is h0123456789abcdef.
  </conversation-log>
  ```

  (one line between the tags). It states where the log is and what the tool does, and it does not say to look. It is
  the same in every request of a session, so the backend's prefix cache holds, and the size of a request counts it.
- **Not in this mode yet**: a session list, notes, compaction across the sessions of a key (states stay per session),
  subagents (a client sends them to another model name).
