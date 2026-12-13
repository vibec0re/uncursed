# uncursed

uncursed is a proxy in front of thor-router: a meta model that looks like one model with an endless context. It is a
normal Anthropic Messages endpoint for the client. Behind it the Thors see a short, rewritten conversation:

```
client sends:  [sys+tools][u0 "hi"][a1][u1] … [a_k][u_k] │ [a_k+1][u_k+1] … [a_N]
Thor sees:     [sys+tools+log_shell]                     │
               [u: REMINDERS · COMPACTED STATE]          │ [a_k+1][u_k+1] … [a_N]   (raw tail, verbatim)
```

It is four things: the store of messages, a `log.md` per session, the compacted state, and one tool.

- **The log is the memory.** Every message of a session is appended to its `log.md` as it arrives.
- **Recall is the model at a shell.** `log_shell(cmd)` is the one tool: a shell in the directory that holds the log,
  in a sandbox, read-only, with grep, sed, awk, jq, python3 and the usual small tools. The proxy runs its calls
  itself, and the client never sees them. A knob swaps it for `log_python(code)`.
- **Compaction writes the compacted state** behind the session. Nothing else is derived from the log: no index, no
  archive entries, no digest.
- **The proxy sets little and states facts.** The model is told where the log is, what the tool is, and the line of
  the log above which everything is out of its view. It is not told to look.

uncursed was forked from localmaxxing on 2026-12-12 and runs beside it, on port 4300. The design is in
[DESIGN.md](DESIGN.md). The concept and the experiments behind it are in `/containers/localinfer/cursed/CONCEPT.md`.

```
Claude Code ──► uncursed :4300 ──► thor-router :4000 ──► thor01 / thor02 (vLLM)
                     │  └── compaction jobs ──► thor-router (x-router-background: placed by load, no pin)
                     ├── SQLite: every message, every compacted state, the hidden rounds of the tool
                     └── logs/<conv>/log.md: every message as text, read by the model's tool
                         (uncursed --cursed: logs/<key>/log.md, one for all sessions of an API key)
```

## Build and test

```sh
nix develop --no-write-lock-file -c cargo build
nix develop --no-write-lock-file -c cargo test      # unit tests, and end to end with a mock router and compactor
nix build --no-write-lock-file -o result            # the package; runs the tests without a sandbox
```

`nix develop` sets `UNCURSED_TOOLS`, the directory with the tool's programs, so the tests there run the tool's calls
in the real sandbox. Do not write `path:.` in these commands: nix then copies the whole directory into the
world-readable nix store, `config.toml`, the store and the logs included, and not only the files that git tracks.

## Run

Make `config.toml` from `config.example.toml`, never from localmaxxing's config: that one's port and store are
localmaxxing's. A `store.path` that names localmaxxing is refused, and so is a store file that holds a table of the
removed design, written by localmaxxing or by a build of uncursed that still had the hand-built views: it is left
as it is, and nothing converts it.

A store of a build that kept a turn's hidden rounds under the reply's fingerprint alone (its `expansions` table has
no column `at`) is opened with one change: those records cannot be placed, so they are dropped and the table is
made anew. The journal says how many rows went (`expansions_dropped`), and nothing else of the store changes. The
turns they belonged to are sent as the client has them. The refusal comes first: a store that is refused is not
changed by this either.

```sh
./result/bin/uncursed config.toml               # foreground

# as a service: one instance per model name, the template deploy/uncursed@.service with deploy/<instance>.toml
# (flash-uncursed on 4300, q4-uncursed on 4301; the unit file says how to install it)
systemctl --user status uncursed@flash-uncursed
journalctl --user -u uncursed@flash-uncursed -f    # one JSON line per turn / job / call of the model's tool
systemctl --user restart uncursed@flash-uncursed   # SIGTERM drains running turns first
```

thor-router serves each instance by its model name, a meta backend each, as `compactmaxx` serves localmaxxing:
`Qwen3.8-Flash-Next-Uncursed` → 4300, `Qwen4-35B-A3B-Uncursed` → 4301, `Qwen3.8-Flash-Next-Cursed` → 4302,
`Qwen4-35B-A3B-Cursed` → 4303. A client names the model at the router, or points straight at the instance's port:

```sh
ANTHROPIC_BASE_URL=http://127.0.0.1:4000 ANTHROPIC_MODEL=Qwen3.8-Flash-Next-Uncursed claude --effort xhigh
ANTHROPIC_BASE_URL=http://127.0.0.1:4300 claude --effort xhigh
# --cursed: a key of your own names the log (see below)
ANTHROPIC_BASE_URL=http://127.0.0.1:4000 ANTHROPIC_MODEL=Qwen4-35B-A3B-Cursed ANTHROPIC_AUTH_TOKEN=<key> claude
```

Claude Code (2.1.332) with these instances, as tried on 2026-12-13:

- **Effort**: for a model name it does not know, Claude Code sends `output_config.effort: "high"`, and Flash-Next's
  server answers that with 400 ("Unexpected reasoning effort high. Supported types are xhigh (default), medium, and
  low."). With a Flash-Next name, start it with `--effort xhigh` (or medium, low). Qwen4 takes "high". uncursed
  passes the effort on as it came.
- **The key** under `--cursed`: logged in with claude.ai and no key set, Claude Code sends its login token as the
  bearer token, and that token changes whenever it is refreshed. Each refresh would start a new log, and a session
  that runs across one would be sent upstream as it came from then on (`key_mismatch`). Set a key of your own:
  `ANTHROPIC_AUTH_TOKEN=<key>` is sent as the bearer token, `ANTHROPIC_API_KEY=<key>` as `x-api-key`, and the same
  text is the same key either way.
- **Claude Code's own memory** (auto memory) also carries facts from one session to the next: a model may write a
  fact there and find it in the next session's system prompt without the log. `--settings
  '{"autoMemoryEnabled":false}'` leaves it out.

Every request that uncursed sends to the router carries `x-localmaxxing: 1`, the compactor's jobs included, and the
router answers 508 when such a request names the meta model (so set `upstream.model` and the compactor's model to a
model of the Thors). Only `/v1/messages` and
`/v1/messages/count_tokens` are rewritten; every other path is passed through unchanged.

Small conversations pass through raw. Background compaction starts at `start_folding_at` (24k est. tokens); the backend
switches to the compacted view once the conversation passes `swap_at` (48k) and a compacted state is ready. From then
on a request offers the tool (with `--cursed`, a session of an API key has it from its first request).

### One log per API key: `--cursed`

`uncursed --cursed [config.toml]` (the option before or after the config) serves in cursed mode: the sessions of one
API key share one `log.md`, and it never ends. The mode is the daemon's option, not a key of the config: each
deployed instance is one model name. `deploy/cursed@.service` is the template of `uncursed@.service` with `--cursed`
(cursed@flash-cursed on 4302 for `Qwen3.8-Flash-Next-Cursed`, cursed@q4-cursed on 4303 for `Qwen4-35B-A3B-Cursed`,
each with its own directory under `/containers/localinfer/.local/state/uncursed/`). Each instance keeps its own
store and logs, so one key has two logs: what its sessions said to one model name is not in the log of the other.

- **The key** of a request is its `x-api-key`, or else its `authorization` without `Bearer `. It goes by its name: `k`
  and the first 32 hex digits of its SHA-1. The key's text is never stored, written to a file, put in a name or
  journaled. The name is part of the conversation key, so the same session header sent with another key is another
  conversation, and nothing of one key's sessions (states, hidden rounds, log) is reached with another key. The
  store keeps a conversation's key in `convs.key`, set when the conversation is first stored and never changed.
- **The key's log**: a session of a key appends its messages to `<log.dir>/<key>/log.md`, in the order they are
  stored, one append at a time per file. Its calls of the tool run over that file, and the sandbox mounts that file
  alone: a session of one key cannot read the log of another.
- **The header** in the log of a key has a fifth part, the conversation (`## #12 assistant 2026-12-13 09:05
  h0123456789abcdef`). Positions count per session. The tool's description says that the log holds the other
  conversations of the key too.
- **The reply**: with `meta.enabled`, when a turn of a session of a key ends with an answer, the reply as the client
  got it is stored as the session's next message and appended to the log, before the client has the end of it. So
  the last reply of a session is in the log too. A later request that brings it back appends nothing; a client that sends it back
  changed has the changed one appended as well. A turn without an answer, or one whose round failed, stores nothing.
- **The tool from the first request**: with `meta.enabled` every request of a session of a key offers the tool, also
  before any compaction. Such a request is the client's, with the hidden rounds of earlier turns put back, our tool
  after the client's, and the note. With a compacted state it is the usual one, plus the note. `x-meta-mode` is
  `meta` for both, and count_tokens counts what the turn would send.
- **The note**, at the end of the system prompt: `<conversation-log>`, then that every message of this conversation
  and of the other conversations made with the same API key is in `log.md`, what the tool does, and that a header
  line ends with the name of its conversation and which name is this one's. It does not say to look, and it is the
  same in every request of a session (the backend's prefix cache holds).
- **A request without a key** is served as without `--cursed`: a log of its own, no tool before compaction. The
  journal says so once per session and process (`cursed_no_key`). The key is trimmed and the scheme `Bearer` is
  matched in any case; `Bearer` with no token after it is no key.
- **A request whose key is not its session's** (another key, or none where the session has one, or the other way
  round) is sent upstream as it came: no tool, no note, nothing stored (`key_mismatch`). Such a request came to the
  session by its name alone, a session header or a prompt made to hash like another key's session, and isolation
  does not rest on the hash.

A store of a build before this mode (its `convs` table has no column `key`) gets the column at the open, NULL in
every row: those sessions keep their own logs. The refusal of a store of the removed design comes first.
`rebuild-logs` needs no option: it writes a key's log again from the rows of all its sessions, and every other
session's log as before.

## Try a tool call

```sh
# one call of the model's tool over a log, as a turn would make it; prints the result text. Without --config the
# defaults hold. With tool.kind = "python" the text is Python code
./result/bin/uncursed try-tool logs/<conv>/log.md 'grep -n "^## #" log.md | tail -3' [--config config.toml]
nix develop --no-write-lock-file -c cargo run -- try-tool logs/<conv>/log.md 'grep -c "^## #" log.md'
```

The other commands:

```sh
# import a long conversation and compact it right away (as if compaction had happened along the way);
# the next /v1/messages turn with the same session header is served from the result
curl -s 127.0.0.1:4300/meta/ingest -H 'x-session-id: my-import' -H 'content-type: application/json' \
  -d @conversation.json | jq '{jobs: (.jobs | length), cut, ms}'   # body: an Anthropic Messages request

# offline: run thor-router captures through the same decisions (no backend contacted)
./result/bin/uncursed replay ../thormaxxing/captures [--lag 2] [--swap-at 48000] [--json]

# one real rebuild job on a captured request (uses a compactor backend), prints the warm block
./result/bin/uncursed try-compact ../thormaxxing/captures/<file>.request.json --config config.toml

# every log.md again from the store, a session's and (with --cursed) a key's; one line per log file: the conv or the
# key, messages, lines. Stop the proxy first:
# rebuild-logs takes the config's listen address and port for the run, and fails with the store untouched when
# they are taken
./result/bin/uncursed rebuild-logs config.toml
```

## See what it does

```sh
curl -s 127.0.0.1:4300/meta/status | jq                         # stats, prompt tokens saved, conversations, jobs
curl -s 127.0.0.1:4300/meta/conv/<conv> | jq -r .current.warm   # the warm block a conversation's backend sees
```

- `/meta/status`: `stats.tool_calls` counts the calls of the model's tool and `stats.tool_rounds` the requests they
  added to their turns. `store` counts messages, states and expansions (the hidden rounds). A turn's hidden rounds
  are found again by the turn's place (the messages before its reply) and by what the client saw of the reply, so
  two turns with the same visible answer keep their own.
- `/meta/conv/<conv>`: the states of a conversation, and of the one in use its state and its warm block.
- `/meta/ingest` answers with `conv`, `messages`, `raw_est`, `jobs` (of each: `kind`, `cut`, `input_tokens`, `ms`),
  `state`, `cut` and `ms`.
- Response headers on `/v1/messages`: `x-meta-mode` (`raw` | `meta`), `x-meta-conv`, `x-meta-raw-est`,
  `x-meta-live-est`; in meta mode `x-meta-cut`, and with a compacted state `x-meta-state` and `x-meta-swap`;
  `x-meta-job` (`P` | `I`) when the turn started a compaction. The router's `x-router-*` headers come through.
- Log events: `listening`, `turn` (with `"cursed": true` for a session of an API key), `job_start`, `job_done`,
  `job_error`, `ingest_job`, `tool_call` (one per call of the model's tool: its input, `exit`, `out_chars`,
  `shown_chars`, `ms`, and where they apply `timed_out`, `not_run` or `failed` with the reason, `warning`,
  `dropped`), `tool_turn` (one per turn that had calls: `calls`, `rounds`, `ms`, `outcome`, and `forced` when the
  tool was taken away), `state_shrink`, `shrink_error`, `compactor_retry`,
  `compactor_too_long`, `emergency_trim`, `emergency_trim_failed`, `expansion_error`, `prepare_error`,
  `log_append_failed`, `expansions_dropped`, `cursed_no_key` (a session without a key in cursed mode, once),
  `reply_error` (the reply of a turn could not be stored), `key_mismatch` (a request whose key is not its session's,
  sent as it came), `shutdown`, `stopped`.

## Config

`config.example.toml` has the keys with their defaults. Sizes are estimated tokens (characters / `chars_per_token`).

| key | default | |
| --- | --- | --- |
| `listen.host` / `port` | 127.0.0.1 / 4300 | the host is an IP address, not a name: a name can stand for several addresses, and the bind that keeps a second process off a running proxy's store would see only one |
| `upstream.url` | http://127.0.0.1:4000 | thor-router |
| `upstream.model` | – | replaces the `model` of everything sent upstream; set it to a model of the Thors if a client may name the router's meta model |
| `upstream.session_headers` / `agent_headers` | Claude Code's | conversation identity; without them: hash of system prompt + first message, and the proxy adds `x-session-id` so the router keeps the conversation on its box |
| `upstream.max_body_mb` | 256 | request body limit: the client sends the whole history |
| `store.path` | uncursed.db | SQLite, mode 0600 (holds prompts). A file name, also when it starts with `file:`. A file with a second name (a hard link) is refused |
| `log.dir` | logs | one sub-directory per session with its `log.md` (with `--cursed`, one per API key for the sessions of a key); directories 0700, files 0600 (they hold prompts). A relative path is taken from the working directory of the process (as `store.path` is). Must not be empty |
| `meta.enabled` | true | false: pass everything through, still record |
| `meta.start_folding_at` | 24000 | background compaction starts |
| `meta.swap_at` | 48000 | live context above this: swap in the newest compacted state (4 × 48k fit a Thor's KV pool) |
| `meta.fold_at` | 12000 | uncompacted part above this: next job |
| `meta.keep_tail` | 4000 | a job leaves at least this much verbatim |
| `meta.rebuild_every` | 4 | every n-th job rebuilds from raw history (loss compounds only between rebuilds) |
| `meta.state_max` | 3500 | a bigger state is shrunk by the compactor right after its job (what it drops stays in the log); still over 1.5×: oldest items go |
| `meta.max_live` | 150000 | emergency: a view still bigger (compaction failed or far behind) leaves the oldest uncompacted messages out, with a `<compaction-gap>` note that says where they are in `log.md`. Also the budget of a turn's tool rounds |
| `meta.max_job_input` | 64000 | raw input cap per job |
| `meta.first_message_verbatim_max` | 1500 | a small first message is kept verbatim |
| `meta.reminders_max` | 8000 | verbatim `<system-reminder>`s from the folded part |
| `meta.compactor_result_chars` | 6000 | tool results are cut to this many characters in compactor input |
| `meta.chars_per_token` / `retry_after_s` | 3.1 / 60 | the token estimate; the wait after a failed job |
| `tool.kind` | shell | the model's one tool over `log.md`: `shell` is `log_shell(cmd)`, `python` is `log_python(code)`, in the same sandbox with the same limits. Where its programs are is not a key: the environment variable `UNCURSED_TOOLS` |
| `tool.name` | by kind | the tool's name: `log_shell` or `log_python` when not set; must not be empty. `_meta` is appended if the client has a tool of that name |
| `tool.max_rounds` | 8 | rounds of tool calls per client turn; then one last round without the tool, so the model must answer; at least 1 |
| `tool.seconds` | 10 | a call is killed after this; at least 1 |
| `tool.out_chars` / `line_chars` | 6000 / 1000 | what a call shows of its output and of one line, in characters; the rest is counted and dropped; at least 1 |
| `compactor.backends` | — | `{name, url, model, headers}`; here one: thor-router with `x-router-background = "1"` (direct vLLM backends also work: a job then prefers one whose name differs from `x-router-backend`) |
| `compactor.concurrency` | 1 | jobs at a time per backend; 2 for the router (one per Thor) |
| `compactor.timeout_s` / `temperature` / `top_p` / `max_tokens` | 900 / 0.6 / 0.95 / 12000 | of one compactor call |
| `compactor.thinking` / `structured_output` | false / true | |

A config with a key of a removed part (`[memory]`, `[digest]`, `[rollout]`, `meta.max_index_entries`,
`meta.merge_batch`) is refused, as every unknown key is.

## Not built

- **The token count.** Decided: the client is shown the size of what it sent. Built: the client gets the backend's
  usage numbers, so it sees the short context and does not compact on its own.
- **Fast forward** for a long context the proxy has never seen: append, jump the cut, one state job. Built: such a
  conversation catches up in chunks (`max_job_input` per job, one job per request), with the emergency trim until
  then.

Since 2026-12-13 uncursed runs as user services, one per model name (deploy/). This repository holds no measurement
of it: the experiments behind the design and the benches of the two proxies are in /containers/localinfer/cursed. `bench/` holds the scripts of localmaxxing's benchmarks.

## Limits

- Only the Anthropic Messages API gets the meta layer; OpenAI chat completions pass through.
- Compaction quality is the compactor model's (prompts in `src/compactor.rs`).
- The model finds old detail by the words in `log.md` (grep and the like), not by meaning. The tool is offered only
  once the body is rewritten: before that everything is in view. While a call runs, the client gets no event.
- The tool is one of the client's tools as far as the model can tell. A model may look for `log.md` with the
  client's own tools (Claude Code's Bash or Read), find nothing in the client's working directory and answer that
  there is no log, without calling the tool.
- A turn's hidden rounds count towards `max_live` when later turns send them again, but the planner does not see
  them: a session of many lookups and short answers starts no compaction for them.
- With `--cursed` the reply that a turn stores is found again by its hash: a client that sends it back with other
  bytes (another order of keys, a block it drops) has it in the log twice. States stay per session: no compaction
  spans the sessions of a key.
- With `--cursed` the key is the only thing that keeps memories apart, and nothing checks keys: thor-router passes on
  what the client sends. Clients with the same placeholder key ("dummy", "EMPTY") share one log. A key's name is
  its unsalted SHA-1, so a short or common key can be found from its directory name. `/meta/status` and
  `/meta/conv/<conv>` show every session of every key, to whatever can reach the port (127.0.0.1 by default).
- Compaction jobs use thor-router's `x-router-background`. An older router would pin every job as a conversation.
- If compaction stalls, the live context grows up to `max_live`; past that the oldest uncompacted messages are left
  out of view (they are in `log.md`, but not summarised) until compaction catches up.
- The store and the logs are never pruned.
