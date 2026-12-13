//! Shared state and the per-request preparation: record, select, rewrite, schedule.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use hyper::HeaderMap;
use serde::Serialize;
use serde_json::{Value, json};

use crate::canon;
use crate::compactor::{self, Compactor, Job, State};
use crate::config::Config;
use crate::logfile;
use crate::plan::{self, Conversation};
use crate::sandbox::{self, Sandbox};
use crate::store::{ConvRow, MsgRow, StateRow, Store};
use crate::view;
use crate::{log, now_ms};

#[derive(Debug, Default, Clone, Serialize)]
pub struct Stats {
    pub requests: u64,
    pub meta_turns: u64,
    pub raw_turns: u64,
    pub passthrough: u64,
    pub swaps: u64,
    /// Calls of the model's tool, and the rounds they made: the requests a turn sent after its first.
    pub tool_calls: u64,
    pub tool_rounds: u64,
    pub expansions: u64,
    pub jobs_started: u64,
    pub jobs_done: u64,
    pub jobs_failed: u64,
    pub upstream_errors: u64,
    pub internal_errors: u64,
    /// Turns whose view was still over `max_live` and had uncompacted messages left out.
    pub emergency_trims: u64,
    pub raw_tokens_total: u64,
    pub live_tokens_total: u64,
}

#[derive(Default)]
pub struct ConvRt {
    pub row: ConvRow,
    known: Option<HashSet<String>>,
    pub job_running: bool,
    pub next_job_ms: u64,
    pub last_error: Option<String>,
    pub last_raw: usize,
    pub last_live: usize,
    pub last_cut: usize,
    pub last_messages: usize,
    pub jobs_done: u64,
}

pub struct App {
    pub cfg: Config,
    pub store: Store,
    pub client: reqwest::Client,
    pub compactor: Compactor,
    /// The sandbox of the model's tool. None: the environment does not name the tool's programs (UNCURSED_TOOLS).
    pub sandbox: Option<Sandbox>,
    pub convs: Mutex<HashMap<String, ConvRt>>,
    /// The end of every log.md this process appends to, by the name of its directory: the conv of a session with a
    /// log of its own, or the name of a key (cursed mode), whose sessions share one file. Held from the insert of new
    /// messages to the end of their append: one append at a time per file.
    logs: Mutex<HashMap<String, Arc<Mutex<logfile::Tail>>>>,
    pub stats: Mutex<Stats>,
    pub start: Instant,
}

/// What the proxy sends upstream for one request.
pub struct Prepared {
    pub conv: String,
    /// Rewritten body; None = forward the client's bytes unchanged.
    pub body: Option<Value>,
    pub state_id: Option<i64>,
    pub cut: usize,
    pub swapped: bool,
    pub raw_est: usize,
    pub live_est: usize,
    /// The name of our tool in this request: the configured one, or a variant that the client's tools leave free.
    pub tool: String,
    /// The place of the reply to this request in the conversation: the hash of the request's messages (the last
    /// entry of their chain). A turn's hidden rounds are kept under it, and a later request that has the same
    /// messages before the reply finds them there.
    pub at: String,
    /// Added as `x-session-id` when the client sent no session header, so the router keeps the conversation on its box.
    pub session_header: Option<String>,
    pub job: Option<&'static str>,
    /// Cursed mode: the name of the session's API key. The session's messages, and the reply to this request, go to
    /// that key's log.md, which the sessions of the key share and the model's tool reads. None: the session has a log
    /// of its own.
    pub key: Option<String>,
    /// The number of the request's messages: the reply to it is message #n of the conversation.
    pub n: usize,
}

impl App {
    pub fn new(cfg: Config, store: Store) -> Result<App, String> {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .pool_idle_timeout(Duration::from_secs(3))
            .tcp_nodelay(true)
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .build()
            .map_err(|e| format!("http client: {e}"))?;
        let compactor = Compactor::new(cfg.compactor.clone(), cfg.meta.clone())?;
        // a directory that is named and cannot be opened is an error: without the variable there is no tool
        let sandbox = match std::env::var_os(crate::sandbox::TOOLS_ENV) {
            Some(dir) => Some(Sandbox::open(std::path::Path::new(&dir), &cfg.tool).map_err(|e| format!("{}: {e}", crate::sandbox::TOOLS_ENV))?),
            None => None,
        };
        Ok(App {
            cfg,
            store,
            client,
            compactor,
            sandbox,
            convs: Mutex::new(HashMap::new()),
            logs: Mutex::new(HashMap::new()),
            stats: Mutex::new(Stats::default()),
            start: Instant::now(),
        })
    }

    pub fn stat(&self, f: impl FnOnce(&mut Stats)) {
        f(&mut self.stats.lock().unwrap_or_else(|p| p.into_inner()));
    }

    fn rt<T>(&self, conv: &str, f: impl FnOnce(&mut ConvRt) -> T) -> T {
        let mut convs = self.convs.lock().unwrap_or_else(|p| p.into_inner());
        let rt = convs.entry(conv.to_string()).or_insert_with(|| {
            let row = self.store.conv(conv).ok().flatten().unwrap_or(ConvRow { conv: conv.to_string(), first_seen_ms: now_ms(), ..ConvRow::default() });
            ConvRt { row, ..ConvRt::default() }
        });
        f(rt)
    }

    /// The end of a log.md, by the name of its directory (`logs`).
    fn tail(&self, name: &str) -> Arc<Mutex<logfile::Tail>> {
        self.logs.lock().unwrap_or_else(|p| p.into_inner()).entry(name.to_string()).or_default().clone()
    }

    /// Cursed mode: the name of the client's API key, "k" and the first 32 hex digits of the SHA-1 of the key. The key
    /// is the header x-api-key, or else authorization without its leading "Bearer ". None without --cursed, and for a
    /// request without a key. The key itself is never stored, written to a file, put in a name or journaled: its name
    /// is.
    fn key_name(&self, headers: &HeaderMap) -> Option<String> {
        if !self.cfg.cursed {
            return None;
        }
        // trimmed: the server takes the spaces off the ends of a header's value, so "Bearer " arrives as "Bearer", and
        // a key with a space more or less is the same key
        let value = |name: &str| headers.get(name).map(|v| v.as_bytes().trim_ascii()).filter(|v| !v.is_empty());
        // the scheme is matched without regard to case (RFC 7235), so "bearer sk-1", "Bearer  sk-1" and an x-api-key
        // "sk-1" are one key. A scheme with no token after it is no key: never the shared key "Bearer" of every
        // client that sent an empty token. Any other value is the key as it stands
        let token = |v: &'_ [u8]| -> Option<Vec<u8>> {
            let bearer = v.len() >= 6 && v[..6].eq_ignore_ascii_case(b"bearer") && v.get(6).is_none_or(|c| c.is_ascii_whitespace());
            let token = if bearer { v[6..].trim_ascii() } else { v };
            (!token.is_empty()).then(|| token.to_vec())
        };
        let key = value("x-api-key").map(<[u8]>::to_vec).or_else(|| value("authorization").and_then(token))?;
        Some(format!("k{}", canon::key_hash(&key)))
    }

    /// Session (+ agent) header if present, else a hash of the system prompt start and the first message. In cursed
    /// mode the name of the client's key (`key`) goes into the hash, first: the same session header sent with another
    /// key is another conversation, and nothing of one key's sessions (states, hidden rounds, log) is reached with
    /// another key.
    pub fn conv_key(&self, headers: &HeaderMap, body: &Value, key: Option<&str>) -> (String, bool) {
        let first = |names: &[String]| names.iter().find_map(|n| headers.get(n.as_str()).and_then(|v| v.to_str().ok()).filter(|s| !s.is_empty()).map(String::from));
        if let Some(s) = first(&self.cfg.upstream.session_headers) {
            let a = first(&self.cfg.upstream.agent_headers).unwrap_or_default();
            let named = match key {
                Some(k) => format!("{k}/{s}/{a}"),
                None => format!("{s}/{a}"),
            };
            return (format!("h{}", canon::short_hash(&named)), true);
        }
        let sys = match body.get("system") {
            Some(Value::String(s)) => s.clone(),
            Some(v) => v.to_string(),
            None => String::new(),
        };
        let sys: String = sys.chars().take(4000).collect();
        let first_msg = body.pointer("/messages/0").map(|m| canon::canonical(m).to_string()).unwrap_or_default();
        let hashed = match key {
            Some(k) => format!("{k}\n{sys}\n{first_msg}"),
            None => format!("{sys}\n{first_msg}"),
        };
        (format!("c{}", canon::short_hash(&hashed)), false)
    }

    /// The session of a request: its conversation, whether a session header named it, and its key (cursed mode: the
    /// name of the API key whose log.md it shares; None: a log of its own). The key is the one of the session's row,
    /// set by the first request of the session. A request without a key is served as without --cursed, and in cursed
    /// mode the journal says so once, the first time this process sees the session.
    fn session(&self, headers: &HeaderMap, body: &Value) -> Result<(String, bool, Option<String>), String> {
        let key = self.key_name(headers);
        let (conv, from_header) = self.conv_key(headers, body, key.as_deref());
        let no_key = self.cfg.cursed && key.is_none();
        let new = self.open(&conv, key.clone())?;
        // The session's key is the one of its row. A request with another key, or with none where the row has one (or
        // the other way round), came to the session by its name alone: a session header or a prompt made to hash like
        // the session of another key, or a 64-bit collision of the hash. It gets nothing of that session (no tool
        // over its log, no state, no hidden rounds) and nothing of it is stored: the error sends it upstream as it
        // came (`messages`, fail open). Isolation does not rest on the hash
        let row_key = self.rt(&conv, |rt| rt.row.key.clone());
        if row_key != key {
            log(json!({"event": "key_mismatch", "conv": conv}));
            return Err(format!("the session {conv} belongs to another API key: sent as it came"));
        }
        if new && no_key {
            log(json!({"event": "cursed_no_key", "conv": conv}));
        }
        Ok((conv, from_header, row_key))
    }

    /// The runtime state of a session, made at the first request of it that this process sees: from the session's
    /// row in the store, or a new row with `key` for a session that the store does not know. A row that the store
    /// has keeps its key. The new row of a session of a key is stored at once, before any of its messages: it names
    /// the log they go to, also for a session that sends only count_tokens or /meta/ingest, and rebuild-logs goes by
    /// it. Returns whether the session was new to this process.
    fn open(&self, conv: &str, key: Option<String>) -> Result<bool, String> {
        let mut convs = self.convs.lock().unwrap_or_else(|p| p.into_inner());
        if convs.contains_key(conv) {
            return Ok(false);
        }
        let stored = match self.store.conv(conv) {
            Ok(row) => row,
            // a session of a key does not go on without knowing which log is its own; one without a key goes on as
            // before (`rt`)
            Err(e) if key.is_some() => return Err(e),
            Err(_) => None,
        };
        let row = match stored {
            Some(row) => row,
            None => {
                let row = ConvRow { conv: conv.to_string(), first_seen_ms: now_ms(), key, ..ConvRow::default() };
                if row.key.is_some() {
                    self.store.put_conv(&row)?;
                }
                row
            }
        };
        convs.insert(conv.to_string(), ConvRt { row, ..ConvRt::default() });
        Ok(true)
    }

    /// Store messages not seen before (content-addressed by prefix hash), and append the ones this call stored to
    /// the session's log.md: its own, or its key's.
    fn record(&self, conv: &str, msgs: &[Value], c: &Conversation) -> Result<usize, String> {
        let missing: Vec<usize> = self.rt(conv, |rt| {
            if rt.known.is_none() {
                rt.known = Some(self.store.known_hashes(conv).unwrap_or_default());
            }
            rt.known.as_ref().map_or_else(Vec::new, |k| (0..msgs.len()).filter(|i| !k.contains(&c.chain[i + 1])).collect())
        });
        if missing.is_empty() {
            return Ok(0);
        }
        let rows: Vec<MsgRow> = missing
            .iter()
            .map(|&i| MsgRow {
                hash: c.chain[i + 1].clone(),
                idx: i,
                role: c.roles[i].clone(),
                tokens: c.tok[i],
                body: canon::canonical(&msgs[i]).to_string(),
            })
            .collect();
        self.store_rows(conv, rows)
    }

    /// The reply of a turn of a session of a key (cursed mode), as the client got it, when the turn ends: stored as
    /// message #n of the conversation under the hash that canon::chain gives it (`at` is the hash of the request's
    /// messages), and appended to the key's log like any stored message. So the last reply of a session is in the log
    /// too, and not only the replies that a client sends back. A later request that brings the reply back finds it
    /// stored by that hash and appends nothing. A client that sends it back changed (another canonical form: other
    /// blocks, another order of keys) brings another message, and the changed one is stored and appended as well.
    /// Returns how many rows were stored: 0 when the reply was there already.
    pub fn record_reply(&self, conv: &str, at: &str, n: usize, reply: &Value) -> Result<usize, String> {
        let row = MsgRow {
            hash: canon::chain_next(at, reply),
            idx: n,
            role: canon::role(reply).to_string(),
            tokens: canon::tokens(canon::msg_chars(reply), self.cfg.meta.chars_per_token),
            body: canon::canonical(reply).to_string(),
        };
        self.store_rows(conv, vec![row])
    }

    /// Stores rows of a session that may be stored already, and appends the ones this call stored to the session's
    /// log: its own, or in cursed mode its key's. Returns how many were stored.
    fn store_rows(&self, conv: &str, rows: Vec<MsgRow>) -> Result<usize, String> {
        let key = self.rt(conv, |rt| rt.row.key.clone());
        // one request at a time per log file, from the insert to the end of the append: log.md then holds the
        // messages in the order of their rows, also when the sessions of a key store at the same time. A message
        // that two overlapping requests bring is written by the one whose insert made the row.
        let tail = self.tail(key.as_deref().unwrap_or(conv));
        let mut tail = tail.lock().unwrap_or_else(|p| p.into_inner());
        let now = now_ms();
        let inserted = self.store.insert_messages(conv, &rows, now)?;
        let new: Vec<&MsgRow> = inserted.iter().map(|&k| &rows[k]).collect();
        self.append_log(conv, key.as_deref(), &mut tail, &new, now);
        drop(tail);
        self.rt(conv, |rt| {
            if let Some(k) = rt.known.as_mut() {
                k.extend(rows.into_iter().map(|r| r.hash));
            }
        });
        Ok(inserted.len())
    }

    /// log.md mirrors the store: the rows just stored, in their order, each with the time of its row. In the log of a
    /// key (`key`) each header names the session as well. A write that fails is logged and the request goes on. Such
    /// a message has no log_line; `uncursed rebuild-logs` writes the file again from the store.
    fn append_log(&self, conv: &str, key: Option<&str>, tail: &mut logfile::Tail, rows: &[&MsgRow], now: u64) {
        // nothing new (another request stored the messages): no file is made for it
        if rows.is_empty() {
            return;
        }
        let mut lines = Vec::new();
        let entries = rows.iter().map(|r| logfile::stored_entry(&r.body, r.idx, &r.role, now, key.map(|_| conv)));
        let appended = tail.append(&self.cfg.log.dir, key.unwrap_or(conv), entries, &mut lines);
        // the messages written before an error keep their lines
        let lines: Vec<(String, u64)> = rows.iter().zip(lines).map(|(r, line)| (r.hash.clone(), line)).collect();
        let set = self.store.set_log_lines(conv, &lines).map_err(|e| format!("log_line: {e}"));
        if let Err(e) = appended.and(set) {
            log(json!({"event": "log_append_failed", "conv": conv, "error": e}));
        }
    }

    /// The line of log.md where message #k of this request starts. None: it was not appended, or the store could
    /// not say (the model is then told no line).
    fn log_line(&self, conv: &str, c: &Conversation, k: usize) -> Option<u64> {
        // chain[k + 1] is the hash of the prefix that ends with message #k: the hash its row was stored under
        c.chain.get(k + 1).and_then(|hash| self.store.log_line(conv, hash).ok().flatten())
    }

    /// The warm block of a state, rendered at its first use and then frozen. It names one line of log.md: the first
    /// header after the entry of message #cut-1, the last message the state covers (the state's cut_hash is the
    /// prefix before #cut, so it names that message's row).
    ///
    /// What stands above that line was stored before any message from #cut on, so it is out of view for every
    /// request that gets the frozen block: such a request has the state's messages before #cut
    /// (`Conversation::matches`), and its own from #cut on were stored after them. The line of the request's own
    /// message #cut would not hold for every request: a reply at #cut can be made again, and a client can go back
    /// to the older one, whose messages then stand above the newer reply's line. Where a session has one branch
    /// only, the line named is where message #cut starts.
    ///
    /// A frozen block is used only while it names the tool of this request. It is rendered again when it does not:
    /// after a change of tool.kind or tool.name, when the client's tools have changed what ours is called, and for
    /// a block that an earlier build froze.
    fn ensure_warm(&self, row: &StateRow, msgs: &[Value], tool: &str) -> Result<(String, usize), String> {
        if let (Some(w), Some(t)) = (&row.warm, row.warm_tokens)
            && view::warm_names_tool(w, tool, self.cfg.tool.kind)
        {
            return Ok((w.clone(), t));
        }
        let state: State = serde_json::from_str(&row.state).unwrap_or_default();
        let v = view::extract_verbatim(msgs, row.cut, &self.cfg.meta);
        // no line when nothing was appended after that message, or when the store cannot say
        let line = self.store.log_line_after(&row.conv, &row.cut_hash).ok().flatten();
        let warm = view::render_warm(row.cut, tool, self.cfg.tool.kind, line, &v, &state.render_md());
        let t = canon::tokens(warm.len(), self.cfg.meta.chars_per_token);
        self.store.set_warm(row.id, &warm, t)?;
        Ok((warm, t))
    }

    /// Our tool as a request offers it, and the note of a session of a key: both say what the log the session reads
    /// holds.
    fn tool_and_note(&self, out: &Prepared) -> (Value, Option<String>) {
        let keyed = out.key.is_some();
        (sandbox::tool_definition(&out.tool, &self.cfg.tool, keyed), keyed.then(|| view::log_note(&out.tool, self.cfg.tool.kind, &out.conv)))
    }

    pub fn prepare(self: &Arc<Self>, headers: &HeaderMap, body: &Value, count_only: bool) -> Result<Prepared, String> {
        let meta = &self.cfg.meta;
        let (conv, from_header, key) = self.session(headers, body)?;
        let msgs: &[Value] = body.get("messages").and_then(Value::as_array).map_or(&[], |v| v.as_slice());
        let c = Conversation::from_body(body, meta.chars_per_token);
        self.record(&conv, msgs, &c)?;
        let infos = self.store.state_infos(&conv)?;
        let in_use_id = self.rt(&conv, |rt| rt.row.in_use);
        let in_use = in_use_id.and_then(|id| infos.iter().find(|s| s.id == id));
        let sel = if meta.enabled { plan::select(meta, &c, in_use, &infos) } else { plan::Selection { state: None, swapped: false } };
        let tool = view::tool_name_for(body, self.cfg.tool.tool_name());
        let mut out = Prepared {
            // "uc-" is this proxy's own prefix: the router pins by this id, and another proxy that hashes the same
            // conversation must not land on the same pin
            session_header: (!from_header).then(|| format!("uc-{}", &conv[1..])),
            conv: conv.clone(),
            body: None,
            state_id: None,
            cut: 0,
            swapped: false,
            raw_est: c.raw_live(),
            live_est: c.raw_live(),
            tool,
            at: c.chain[c.n()].clone(),
            job: None,
            key,
            n: c.n(),
        };
        let has_x = self.store.has_expansions(&conv)?;
        let store = &self.store;
        // The record of the reply at position i: under the hash of the messages before it, as this request has
        // them, and under what the client saw of the reply. A client that changed an earlier message does not find
        // the record, and the turn is sent as the client has it
        let expand = |i: usize, m: &Value| if has_x { store.get_expansion(&conv, &c.chain[i], &canon::fingerprint(m)).ok().flatten() } else { None };
        let (tool_def, note) = self.tool_and_note(&out);
        if let Some(row) = sel.state.map(|id| self.store.state(id)).transpose()?.flatten() {
            let (warm, warm_tokens) = self.ensure_warm(&row, msgs, &out.tool)?;
            let mut rewritten = view::build_body(body, row.cut, &warm, &tool_def, &expand);
            if let Some(note) = &note {
                view::add_system_note(&mut rewritten, note);
            }
            // the tail as it is sent: the hidden rounds of earlier turns are in it, and they count towards max_live
            out.live_est = canon::tokens(canon::system_tools_chars(&rewritten), meta.chars_per_token) + warm_tokens + view::tail_tokens(&rewritten, meta.chars_per_token);
            out.body = Some(rewritten);
            out.state_id = Some(row.id);
            out.cut = row.cut;
            out.swapped = sel.swapped && in_use_id != Some(row.id);
            if out.live_est > meta.max_live {
                self.emergency_trim(&mut out, body, msgs, &c, Some((&warm, warm_tokens)), &expand);
            }
        } else if meta.enabled
            && let Some(note) = &note
        {
            // cursed mode: a session of a key has the tool from its first request. Without a compacted state nothing
            // is cut: every message, with the hidden rounds of earlier turns, and the note. The size is that of what
            // is sent, the note and our tool included
            let mut rewritten = view::build_whole_body(body, &tool_def, &expand);
            view::add_system_note(&mut rewritten, note);
            out.live_est = view::body_tokens(&rewritten, meta.chars_per_token);
            out.body = Some(rewritten);
            if out.live_est > meta.max_live {
                self.emergency_trim(&mut out, body, msgs, &c, None, &expand);
            }
        } else if meta.enabled && out.live_est > meta.max_live {
            self.emergency_trim(&mut out, body, msgs, &c, None, &expand);
        }
        if !count_only {
            let now = now_ms();
            let row = self.rt(&conv, |rt| {
                rt.row.requests += 1;
                rt.row.last_seen_ms = now;
                if let Some(id) = out.state_id {
                    rt.row.in_use = Some(id);
                }
                if out.swapped {
                    rt.row.swaps += 1;
                }
                rt.last_raw = out.raw_est;
                rt.last_live = out.live_est;
                rt.last_cut = out.cut;
                rt.last_messages = msgs.len();
                rt.row.clone()
            });
            self.store.put_conv(&row)?;
            self.stat(|s| {
                s.requests += 1;
                if out.body.is_some() { s.meta_turns += 1 } else { s.raw_turns += 1 }
                if out.swapped {
                    s.swaps += 1;
                }
                s.raw_tokens_total += out.raw_est as u64;
                s.live_tokens_total += out.live_est as u64;
            });
            out.job = self.maybe_schedule(&conv, msgs, &c, &infos);
        }
        Ok(out)
    }

    /// Compaction failed or is far behind and the view is over `max_live`: leave the oldest uncompacted messages out
    /// (from the state's cut, or from #0 without a state) so that the backend still gets a request it can take. The
    /// left-out messages are in log.md, as every message is, and the note says where. The hidden rounds of a
    /// left-out reply go with it. Those of the newest reply cannot be left out: a view that is over `max_live` with
    /// them alone is sent as it is. A session of a key (cursed mode) keeps its note in the system prompt.
    fn emergency_trim(&self, out: &mut Prepared, body: &Value, msgs: &[Value], c: &Conversation, warm: Option<(&str, usize)>, expand: &dyn Fn(usize, &Value) -> Option<view::Expansion>) {
        let meta = &self.cfg.meta;
        let (from, before, tool, conv) = (out.cut, out.live_est, out.tool.clone(), out.conv.clone());
        let (tool_def, key_note) = self.tool_and_note(out);
        // everything but the tail: system + tools + our tool + the note of a key + warm block (or reminders) + the gap
        // note; measured after each try, so that the result really is under max_live
        let mut fixed = c.sys_tools + canon::tokens(tool_def.to_string().len() + 600 + key_note.as_ref().map_or(0, String::len), meta.chars_per_token) + warm.map_or(1_000, |(_, t)| t);
        // the tail of every cut as it is sent: the hidden rounds of earlier turns are in it. By the client's messages
        // alone, a view that such rounds have filled would get the same cut at every try, and none that helps
        let sent = view::tail_sizes(msgs, from, expand, meta.chars_per_token);
        for _ in 0..4 {
            let Some(g) = ((from + 1)..c.n().saturating_sub(1)).find(|&k| c.roles[k] == "assistant" && fixed + sent[k - from] <= meta.max_live) else {
                break;
            };
            // the two ends of the gap in the log: the first message left out, and the first one in view
            let (first_out, first_in) = (self.log_line(&conv, c, from), self.log_line(&conv, c, g));
            let note = view::gap_note(from, g, c.span(from, g), warm.is_some(), first_out.zip(first_in));
            let text = match warm {
                Some((w, _)) => format!("{w}\n\n{note}"),
                None => view::render_warm(g, &tool, self.cfg.tool.kind, first_in, &view::extract_verbatim(msgs, g, meta), "(no compacted state yet)") + "\n\n" + &note,
            };
            let mut rewritten = view::build_body(body, g, &text, &tool_def, expand);
            if let Some(key_note) = &key_note {
                view::add_system_note(&mut rewritten, key_note);
            }
            let live = canon::tokens(canon::system_tools_chars(&rewritten), meta.chars_per_token) + canon::tokens(text.len(), meta.chars_per_token) + view::tail_tokens(&rewritten, meta.chars_per_token);
            if live > meta.max_live {
                fixed += live - meta.max_live;
                continue;
            }
            out.body = Some(rewritten);
            out.cut = g;
            out.live_est = live;
            self.stat(|s| s.emergency_trims += 1);
            log(json!({"event": "emergency_trim", "conv": out.conv, "from": from, "to": g, "live_before": before, "live_after": live}));
            return;
        }
        log(json!({"event": "emergency_trim_failed", "conv": out.conv, "live_est": before}));
    }

    /// Everything a planned job needs, captured from the request (the request is gone when the job runs).
    fn build_job(&self, conv: &str, msgs: &[Value], c: &Conversation, p: plan::JobPlan, avoid: Option<String>) -> Job {
        let meta = &self.cfg.meta;
        let base_state: State = p.base.and_then(|id| self.store.state(id).ok().flatten()).and_then(|r| serde_json::from_str(&r.state).ok()).unwrap_or_default();
        let verbatim: HashSet<String> = view::extract_verbatim(msgs, p.cut, meta).reminders.into_iter().collect();
        let input = compactor::render_slice(msgs, p.input_from, p.cut, &verbatim, meta.compactor_result_chars);
        Job { conv: conv.to_string(), cut_hash: c.chain[p.cut].clone(), plan: p, base_state, input, avoid }
    }

    /// `POST /meta/ingest`: record a whole conversation and compact it right away, job after job, as if the
    /// compactions had happened along the way (imports, benchmarks). The next `/v1/messages` turn of the same
    /// conversation (same session headers or same system prompt + first message) is served from the result.
    pub async fn ingest(self: &Arc<Self>, headers: &HeaderMap, body: &Value) -> Result<Value, String> {
        let t0 = Instant::now();
        let meta = &self.cfg.meta;
        if !self.compactor.enabled() {
            return Err("no compactor backends configured".into());
        }
        let (conv, _, _) = self.session(headers, body)?;
        let msgs: &[Value] = body.get("messages").and_then(Value::as_array).map_or(&[], |v| v.as_slice());
        let c = Conversation::from_body(body, meta.chars_per_token);
        self.record(&conv, msgs, &c)?;
        if self.rt(&conv, |rt| std::mem::replace(&mut rt.job_running, true)) {
            return Err("a compaction job is already running for this conversation".into());
        }
        // fold everything but the last keep_tail (a live conversation would also have up to fold_at uncompacted)
        let mut icfg = meta.clone();
        icfg.fold_at = icfg.fold_at.min(icfg.keep_tail + 1);
        let mut jobs = Vec::new();
        let result = loop {
            let infos = match self.store.state_infos(&conv) {
                Ok(i) => i,
                Err(e) => break Err(e),
            };
            let Some(p) = plan::plan_job(&icfg, &c, &infos) else { break Ok(()) };
            if jobs.len() >= 1000 {
                break Err("more than 1000 jobs: giving up".into());
            }
            let job = self.build_job(&conv, msgs, &c, p, None);
            let (kind, cut, tokens) = (job.plan.kind.as_str(), job.plan.cut, c.span(job.plan.input_from, job.plan.cut));
            self.stat(|s| s.jobs_started += 1);
            match self.compactor.run(&self.store, job).await {
                Ok(done) => {
                    self.stat(|s| s.jobs_done += 1);
                    log(json!({"event": "ingest_job", "conv": conv, "kind": kind, "cut": cut, "input_tokens": tokens, "state": done.state_id, "ms": done.ms}));
                    jobs.push(json!({"kind": kind, "cut": cut, "input_tokens": tokens, "ms": done.ms}));
                }
                Err(e) => {
                    self.stat(|s| s.jobs_failed += 1);
                    break Err(format!("job {} (cut {cut}): {e}", jobs.len() + 1));
                }
            }
        };
        let infos = self.store.state_infos(&conv);
        let newest = infos.as_ref().ok().and_then(|i| i.iter().filter(|s| c.matches(s.cut, &s.cut_hash)).max_by_key(|s| (s.cut, s.id)).cloned());
        self.rt(&conv, |rt| rt.job_running = false);
        result?;
        infos?;
        Ok(json!({"conv": conv, "messages": c.n(), "raw_est": c.raw_live(), "jobs": jobs, "state": newest.as_ref().map(|s| s.id),
            "cut": newest.as_ref().map(|s| s.cut), "ms": t0.elapsed().as_millis() as u64}))
    }

    /// Start the next background job for this conversation if one is due (one at a time per conversation).
    fn maybe_schedule(self: &Arc<Self>, conv: &str, msgs: &[Value], c: &Conversation, infos: &[plan::StateInfo]) -> Option<&'static str> {
        let meta = &self.cfg.meta;
        if !meta.enabled || !self.compactor.enabled() {
            return None;
        }
        let now = now_ms();
        let (busy, avoid) = self.rt(conv, |rt| (rt.job_running || now < rt.next_job_ms, rt.row.last_backend.clone()));
        if busy {
            return None;
        }
        let p = plan::plan_job(meta, c, infos)?;
        let job = self.build_job(conv, msgs, c, p, avoid);
        let kind = job.plan.kind.as_str();
        self.rt(conv, |rt| rt.job_running = true);
        self.stat(|s| s.jobs_started += 1);
        log(json!({"event": "job_start", "conv": conv, "kind": kind, "base": job.plan.base, "input_from": job.plan.input_from,
            "cut": job.plan.cut, "input_tokens": c.span(job.plan.input_from, job.plan.cut), "avoid": job.avoid}));
        let app = self.clone();
        tokio::spawn(async move {
            let conv = job.conv.clone();
            let (cut, kind) = (job.plan.cut, job.plan.kind.as_str());
            let r = app.compactor.run(&app.store, job).await;
            let retry = app.cfg.meta.retry_after_s * 1000;
            match r {
                Ok(done) => {
                    app.stat(|s| s.jobs_done += 1);
                    app.rt(&conv, |rt| {
                        rt.job_running = false;
                        rt.jobs_done += 1;
                        rt.last_error = None;
                    });
                    log(json!({"event": "job_done", "conv": conv, "kind": kind, "cut": cut, "state": done.state_id, "backend": done.backend, "ms": done.ms}));
                }
                Err(e) => {
                    app.stat(|s| s.jobs_failed += 1);
                    app.rt(&conv, |rt| {
                        rt.job_running = false;
                        rt.next_job_ms = now_ms() + retry;
                        rt.last_error = Some(e.clone());
                    });
                    log(json!({"event": "job_error", "conv": conv, "kind": kind, "cut": cut, "error": e}));
                }
            }
        });
        Some(kind)
    }

    pub fn note_backend(&self, conv: &str, backend: Option<&str>) {
        let Some(b) = backend else { return };
        let row = self.rt(conv, |rt| {
            if rt.row.last_backend.as_deref() == Some(b) {
                return None;
            }
            rt.row.last_backend = Some(b.to_string());
            Some(rt.row.clone())
        });
        if let Some(r) = row {
            let _ = self.store.put_conv(&r);
        }
    }

    /// The calls of the model's tool in one turn, and the rounds they made.
    pub fn note_tool(&self, conv: &str, calls: u64, rounds: u64) {
        if calls == 0 {
            return;
        }
        let row = self.rt(conv, |rt| {
            rt.row.tool_calls += calls;
            rt.row.clone()
        });
        let _ = self.store.put_conv(&row);
        self.stat(|s| {
            s.tool_calls += calls;
            s.tool_rounds += rounds;
        });
    }

    pub fn status_json(&self) -> Value {
        let stats = self.stats.lock().map(|s| s.clone()).unwrap_or_default();
        let (m, s, x) = self.store.counts().unwrap_or_default();
        let mut convs: Vec<Value> = {
            let convs = self.convs.lock().unwrap_or_else(|p| p.into_inner());
            convs
                .iter()
                .map(|(k, rt)| {
                    json!({"conv": k, "requests": rt.row.requests, "messages": rt.last_messages, "in_use": rt.row.in_use, "cut": rt.last_cut,
                        "raw_est": rt.last_raw, "live_est": rt.last_live, "swaps": rt.row.swaps, "tool_calls": rt.row.tool_calls,
                        "last_backend": rt.row.last_backend, "job_running": rt.job_running, "jobs_done": rt.jobs_done,
                        "last_error": rt.last_error, "last_seen_ms": rt.row.last_seen_ms})
                })
                .collect()
        };
        convs.sort_by_key(|c| std::cmp::Reverse(c["last_seen_ms"].as_u64().unwrap_or(0)));
        convs.truncate(30);
        let saved = 1.0 - stats.live_tokens_total as f64 / (stats.raw_tokens_total.max(1)) as f64;
        json!({
            "impl": "uncursed",
            "version": env!("CARGO_PKG_VERSION"),
            "uptime_s": self.start.elapsed().as_secs(),
            "upstream": self.cfg.upstream.url,
            "meta": {"enabled": self.cfg.meta.enabled, "start_folding_at": self.cfg.meta.start_folding_at, "swap_at": self.cfg.meta.swap_at,
                "fold_at": self.cfg.meta.fold_at, "keep_tail": self.cfg.meta.keep_tail, "rebuild_every": self.cfg.meta.rebuild_every},
            "compactor": {"backends": self.cfg.compactor.backends.iter().map(|b| b.name.clone()).collect::<Vec<_>>()},
            "stats": stats,
            "prompt_tokens_saved": (saved * 1000.0).round() / 1000.0,
            "store": {"messages": m, "states": s, "expansions": x},
            "conversations": convs,
        })
    }

    pub fn conv_json(&self, conv: &str) -> Value {
        let rows = self.store.states(conv).unwrap_or_default();
        let in_use = self.convs.lock().ok().and_then(|c| c.get(conv).and_then(|rt| rt.row.in_use)).or_else(|| self.store.conv(conv).ok().flatten().and_then(|r| r.in_use));
        let states: Vec<Value> = rows
            .iter()
            .map(|r| json!({"id": r.id, "kind": r.kind.as_str(), "base": r.base, "cut": r.cut, "p_since_rebuild": r.p_since_rebuild,
                "tokens": r.tokens, "warm_tokens": r.warm_tokens, "backend": r.backend, "job_ms": r.job_ms, "created_ms": r.created_ms}))
            .collect();
        let cur = in_use.and_then(|id| rows.iter().find(|r| r.id == id)).or(rows.last());
        json!({
            "conv": conv,
            "in_use": in_use,
            "states": states,
            "current": cur.map(|r| json!({"id": r.id, "cut": r.cut, "state": serde_json::from_str::<State>(&r.state).map(|s| s.render_md()).unwrap_or_default(), "warm": r.warm})),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logfile::TestDir;

    fn app(tmp: &TestDir) -> App {
        let cfg = Config::parse(&format!("[log]\ndir = {:?}\n", tmp.logs())).unwrap();
        App::new(cfg, Store::memory().unwrap()).unwrap()
    }

    fn record(app: &App, conv: &str, msgs: &[Value]) -> usize {
        let c = Conversation::from_body(&json!({"messages": msgs}), app.cfg.meta.chars_per_token);
        app.record(conv, msgs, &c).unwrap()
    }

    fn log_md(app: &App, conv: &str) -> String {
        std::fs::read_to_string(logfile::log_path(&app.cfg.log.dir, conv).unwrap()).unwrap()
    }

    /// (position, role, log_line) of every stored message of a session, in the order they were stored.
    fn stored(app: &App, conv: &str) -> Vec<(usize, String, Option<u64>)> {
        let mut rows = Vec::new();
        app.store
            .each_message(conv, |m| {
                rows.push((m.idx, m.role, m.hash));
                Ok(())
            })
            .unwrap();
        rows.into_iter().map(|(idx, role, hash)| (idx, role, app.store.log_line(conv, &hash).unwrap())).collect()
    }

    /// What holds for a session's log.md whenever no write failed: line log_line of the file is the header of each
    /// stored message, in the order of the rows; the file has no other header and no empty last line; and
    /// rebuild-logs gives the same bytes and the same lines. Returns the file and the positions in it.
    fn check(app: &App, conv: &str) -> (String, Vec<usize>) {
        let log = log_md(app, conv);
        let lines: Vec<&str> = log.lines().collect();
        let rows = stored(app, conv);
        let mut last = 0;
        for (idx, role, line) in &rows {
            let line = line.unwrap_or_else(|| panic!("#{idx} has no log_line"));
            assert!(lines[line as usize - 1].starts_with(&format!("## #{idx} {role} 20")), "line {line} for #{idx}: {}", lines[line as usize - 1]);
            assert!(line > last, "the file has the messages in the order of their rows");
            last = line;
        }
        assert_eq!(lines.iter().filter(|l| l.starts_with("## #")).count(), rows.len(), "one header per stored message");
        assert!(log.ends_with('\n') && !log.ends_with("\n\n") && !log.starts_with('\n'), "no empty first or last line");
        assert!(!log.contains("\n\n\n## #"), "one empty line before a header");

        let mut report = Vec::new();
        logfile::rebuild_all(&app.store, &app.cfg.log.dir, |c, messages, lines| report.push((c.to_string(), messages, lines))).unwrap();
        assert!(log_md(app, conv) == log, "rebuild-logs gives the file that was written message by message");
        assert_eq!(stored(app, conv), rows, "and the same lines");
        assert!(report.contains(&(conv.to_string(), rows.len(), lines.len() as u64)), "{report:?}");
        (log, rows.into_iter().map(|r| r.0).collect())
    }

    fn turn(i: usize, text: &str) -> Value {
        json!({"role": if i.is_multiple_of(2) { "user" } else { "assistant" }, "content": text})
    }

    /// Messages of every kind the log renders, with what could make a rebuild differ from the first writing.
    fn mixed() -> Vec<Value> {
        vec![
            json!({"role": "user", "content": [
                {"type": "text", "text": "<system-reminder>\nbe brief\n</system-reminder>", "cache_control": {"type": "ephemeral"}},
                {"type": "text", "text": "  "},
                {"type": "text", "text": "first line\r\nsecond\u{2028}third\0\n\n"}]}),
            json!({"role": "assistant", "content": [
                {"type": "thinking", "thinking": "a look at the file", "signature": "sig"},
                {"type": "text", "text": "Looking."},
                {"type": "tool_use", "id": "t1", "name": "Bash", "input": {"command": "cat log.md", "timeout": 0.30000000000000004, "big": 1e21, "cache_control": {"x": 1}, "z": {"b": 1, "a": [1.5, -0.0, 123456789012345680000.0]}}}]}),
            json!({"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "t1", "content": "## #0 user 2026-12-12 09:05\nnot a header\n"},
                {"type": "tool_result", "tool_use_id": "t2", "is_error": true, "content": [{"type": "text", "text": "no such file"}, {"type": "image", "source": {}}]},
                {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "AAAA"}}]}),
            json!({"role": "assistant", "content": []}),
            json!({"role": "system", "content": [{"type": "text", "text": " "}, {"type": "text", "text": "an inline system message"}]}),
            // a line that starts like a header and is none
            json!({"role": "assistant", "content": "done\n## #12 notes"}),
        ]
    }

    #[test]
    fn overlapping_requests_log_each_message_once() {
        let tmp = TestDir::new("app-log-once");
        let app = app(&tmp);
        let msgs = mixed();
        assert_eq!(record(&app, "c", &msgs[..3]), 3);
        assert_eq!(check(&app, "c").1, vec![0, 1, 2]);
        // the next request brings the same three again, and three new ones
        assert_eq!(record(&app, "c", &msgs), 3);
        assert_eq!(record(&app, "c", &msgs), 0);
        assert_eq!(record(&app, "c", &msgs[..2]), 0);
        // a request that looked before the other one had stored them (here: it knows of no message): the rows are
        // there already, and nothing is written again
        app.rt("c", |rt| rt.known = Some(HashSet::new()));
        assert_eq!(record(&app, "c", &msgs), 0);
        let (log, positions) = check(&app, "c");
        assert_eq!(positions, vec![0, 1, 2, 3, 4, 5]);
        let headers: Vec<String> = log.lines().filter(|l| l.starts_with("## #")).map(|l| l.split(' ').take(3).collect::<Vec<_>>().join(" ")).collect();
        assert_eq!(headers, ["## #0 user", "## #1 assistant", "## #2 user", "## #3 assistant", "## #4 system", "## #5 assistant"]);
        assert!(log.contains("\nfirst line\nsecond\nthird\u{fffd}\n\n## #1 assistant "), "{log}");
        assert!(log.contains("\n← result: ## #0 user 2026-12-12 09:05\nnot a header\n\n← result (error): no such file\n[image]\n[image]\n\n## #3 assistant "), "{log}");
        assert!(log.ends_with("\ndone\n ## #12 notes\n"), "{log}");
        // another session has its own file
        assert_eq!(record(&app, "d", &msgs[..1]), 1);
        assert_eq!(check(&app, "d").1, vec![0]);
        assert_eq!(check(&app, "c").0, log);
    }

    #[test]
    fn requests_at_once_log_each_message_once() {
        let tmp = TestDir::new("app-log-threads");
        let app = app(&tmp);
        let mut msgs = Vec::new();
        for round in 0..40 {
            for _ in 0..8 {
                msgs.push(turn(msgs.len(), &format!("message {}\nof round {round}", msgs.len())));
            }
            // nine requests at once bring the same eight new messages: two bring all of them, each of the others
            // one less than the one before
            let start = std::sync::Barrier::new(9);
            std::thread::scope(|s| {
                for behind in [0, 0, 1, 2, 3, 4, 5, 6, 7] {
                    let (app, start, m) = (&app, &start, &msgs[..msgs.len() - behind]);
                    s.spawn(move || {
                        start.wait();
                        record(app, "c", m);
                    });
                }
            });
        }
        assert_eq!(check(&app, "c").1, (0..320).collect::<Vec<_>>(), "every message once, in order");
    }

    /// The insert and the append are one step per session. A request that has to wait for that step has not stored
    /// its messages either: otherwise the file could get them in another order than the rows have.
    #[test]
    fn a_request_stores_and_logs_in_one_step() {
        let tmp = TestDir::new("app-log-step");
        let app = app(&tmp);
        let msgs = [turn(0, "hi"), turn(1, "hello")];
        let tail = app.tail("c");
        let held = tail.lock().unwrap();
        std::thread::scope(|s| {
            let request = s.spawn(|| record(&app, "c", &msgs));
            std::thread::sleep(Duration::from_millis(100));
            assert!(app.store.known_hashes("c").unwrap().is_empty(), "stored while another request held the session's log");
            drop(held);
            assert_eq!(request.join().unwrap(), 2);
        });
        assert_eq!(check(&app, "c").1, vec![0, 1]);
    }

    #[test]
    fn a_rewound_branch_is_appended_with_its_positions() {
        let tmp = TestDir::new("app-log-rewind");
        let app = app(&tmp);
        let msgs: Vec<Value> = (0..6).map(|i| turn(i, &format!("message {i}"))).collect();
        record(&app, "c", &msgs);
        let before = check(&app, "c").0;
        // the client went back to #2 and said something else: #2 and all after it are new messages
        let mut branch = msgs.clone();
        branch[2] = turn(2, "message 2, said another way");
        assert_eq!(record(&app, "c", &branch), 4);
        let (log, positions) = check(&app, "c");
        assert_eq!(positions, vec![0, 1, 2, 3, 4, 5, 2, 3, 4, 5], "the positions repeat");
        assert!(log.starts_with(&before), "the old lines stay");
        let new = &log[before.len()..];
        assert!(new.starts_with("\n## #2 user ") && new.contains("\nmessage 2, said another way\n\n## #3 assistant ") && new.ends_with("\nmessage 5\n"), "{new}");
        assert_eq!(log.matches("\nmessage 2\n").count(), 1);
        assert_eq!(log.matches("\nmessage 5\n").count(), 2);
    }

    #[test]
    fn a_log_that_cannot_be_written_does_not_fail_the_request() {
        let tmp = TestDir::new("app-log-fail");
        let app = app(&tmp);
        let logs = std::path::PathBuf::from(&app.cfg.log.dir);
        // the log directory is a file
        std::fs::write(&logs, "in the way").unwrap();
        let msgs: Vec<Value> = (0..4).map(|i| turn(i, &format!("message {i}"))).collect();
        assert_eq!(record(&app, "c", &msgs[..2]), 2, "stored all the same");
        assert_eq!(stored(&app, "c").iter().map(|r| r.2).collect::<Vec<_>>(), vec![None, None], "no line for a message that is not in the file");
        assert_eq!(std::fs::read_to_string(&logs).unwrap(), "in the way");
        // once the directory can be made, new messages are appended; the ones missed come with a rebuild
        std::fs::remove_file(&logs).unwrap();
        assert_eq!(record(&app, "c", &msgs), 2);
        assert_eq!(stored(&app, "c").iter().map(|r| r.2).collect::<Vec<_>>(), vec![None, None, Some(1), Some(4)]);
        assert!(log_md(&app, "c").starts_with("## #2 user "));
        logfile::rebuild_all(&app.store, &app.cfg.log.dir, |_, _, _| {}).unwrap();
        assert_eq!(check(&app, "c").1, vec![0, 1, 2, 3]);
        assert_eq!(stored(&app, "c").iter().map(|r| r.2).collect::<Vec<_>>(), vec![Some(1), Some(4), Some(7), Some(10)]);
        // after the rebuild the writer goes on at the end of the new file
        assert_eq!(record(&app, "c", &[msgs.clone(), vec![turn(4, "message 4")]].concat()), 1);
        assert_eq!(check(&app, "c").1, vec![0, 1, 2, 3, 4]);
    }

    /// A state of session "c" that covers messages[0..cut] of `msgs`, as a compaction job stores it.
    fn state(app: &App, msgs: &[Value], cut: usize) -> StateRow {
        let c = Conversation::from_body(&json!({"messages": msgs}), app.cfg.meta.chars_per_token);
        let row = StateRow {
            id: 0,
            conv: "c".into(),
            kind: plan::Kind::I,
            base: None,
            cut,
            cut_hash: c.chain[cut].clone(),
            p_since_rebuild: 0,
            state: json!({"task": "TASK-X"}).to_string(),
            tokens: 3,
            backend: None,
            job_ms: 1,
            created_ms: 1,
            warm: None,
            warm_tokens: None,
        };
        let id = app.store.insert_state(&row).unwrap();
        app.store.state(id).unwrap().unwrap()
    }

    /// The line that a warm block names: what stands above it is out of view.
    fn named_line(warm: &str) -> Option<usize> {
        let rest = warm.split_once(" What stands above line ")?.1;
        let (line, rest) = rest.split_once(" of log.md is out of your view. ")?;
        assert!(rest.starts_with("The compacted state is a summary"), "{rest}");
        Some(line.parse().unwrap())
    }

    #[test]
    fn the_warm_block_names_the_line_above_which_all_is_out_of_view() {
        let tmp = TestDir::new("app-warm-line");
        let app = app(&tmp);
        let msgs: Vec<Value> = (0..8).map(|i| turn(i, &format!("message {i}\nits second line"))).collect();
        record(&app, "c", &msgs);
        let row = state(&app, &msgs, 3);
        let (warm, tokens) = app.ensure_warm(&row, &msgs, "log_shell").unwrap();
        // every message here is its header, two lines and an empty line: #2, the last one the state covers, starts
        // at line 9, and the first header after it is the one of #3, at line 13
        assert_eq!(named_line(&warm), Some(13), "{warm}");
        assert_eq!(log_md(&app, "c").lines().nth(12).map(|l| l.starts_with("## #3 assistant ")), Some(true));
        assert_eq!((app.store.log_line("c", &row.cut_hash).unwrap(), app.store.log_line_after("c", &row.cut_hash).unwrap()), (Some(9), Some(13)));
        assert!(warm.contains("the `log_shell` tool gives you a shell in the directory that holds it.") && warm.contains("TASK-X"), "{warm}");
        assert!(warm.ends_with("</compacted-state>"), "the state is the last block: {warm}");
        assert_eq!(tokens, canon::tokens(warm.len(), app.cfg.meta.chars_per_token));
        // frozen: the next request gets the same block
        let frozen = app.store.state(row.id).unwrap().unwrap();
        assert_eq!(frozen.warm.as_deref(), Some(warm.as_str()));
        assert_eq!(app.ensure_warm(&frozen, &msgs, "log_shell").unwrap(), (warm.clone(), tokens));

        // The line does not depend on the request that renders the block. The reply at #3 is made again: the new
        // one and what follows it are stored below everything else. A block rendered for that request names the
        // same line 13, and not the line of its own #3: the first request's messages #3 to #7 stand above that one,
        // and they are in the first request's view
        let mut again = msgs.clone();
        again[3] = turn(3, "message 3, made again\nits second line");
        let c_again = Conversation::from_body(&json!({"messages": again}), app.cfg.meta.chars_per_token);
        record(&app, "c", &again);
        assert_eq!(app.log_line("c", &c_again, 3), Some(33), "the reply that was made again, below the first request's eight messages");
        app.store.clear_warm("c").unwrap();
        let cleared = app.store.state(row.id).unwrap().unwrap();
        assert_eq!(cleared.warm, None);
        assert_eq!(app.ensure_warm(&cleared, &again, "log_shell").unwrap().0, warm);
    }

    /// A frozen block names the tool. A request whose tool has another name or another kind does not get it: the
    /// block is rendered again for that request, and frozen as it is then.
    #[test]
    fn a_frozen_warm_block_does_not_outlive_its_tool() {
        let tmp = TestDir::new("app-warm-tool");
        let mut app = app(&tmp);
        let msgs: Vec<Value> = (0..8).map(|i| turn(i, &format!("message {i}"))).collect();
        record(&app, "c", &msgs);
        let row = state(&app, &msgs, 3);
        let frozen = |app: &App| app.store.state(row.id).unwrap().unwrap();
        let (shell, _) = app.ensure_warm(&row, &msgs, "log_shell").unwrap();
        // the client now has a tool called log_shell, so ours goes by another name
        let (renamed, tokens) = app.ensure_warm(&frozen(&app), &msgs, "log_shell_meta").unwrap();
        assert_eq!(renamed, shell.replace("the `log_shell` tool", "the `log_shell_meta` tool"));
        assert_ne!(renamed, shell);
        assert_eq!((frozen(&app).warm, frozen(&app).warm_tokens), (Some(renamed.clone()), Some(tokens)), "frozen again, under the new name");
        assert_eq!(app.ensure_warm(&frozen(&app), &msgs, "log_shell_meta").unwrap().0, renamed);
        // the knob is turned on a store that has frozen blocks
        app.cfg.tool.kind = crate::config::ToolKind::Python;
        let (python, _) = app.ensure_warm(&frozen(&app), &msgs, "log_python").unwrap();
        assert_eq!(python, shell.replace("the `log_shell` tool gives you a shell", "the `log_python` tool runs Python code"));
        assert_eq!(frozen(&app).warm, Some(python.clone()));
        // a block that an earlier build froze: it names no tool of ours
        app.store.set_warm(row.id, "<context-compaction>\nlook it up with `memory`\n</context-compaction>\n\n<memory-index>\n</memory-index>", 9).unwrap();
        assert_eq!(app.ensure_warm(&frozen(&app), &msgs, "log_python").unwrap().0, python);
    }

    #[test]
    fn a_message_that_is_not_in_the_log_gets_no_line() {
        let tmp = TestDir::new("app-warm-no-line");
        let app = app(&tmp);
        let logs = std::path::PathBuf::from(&app.cfg.log.dir);
        // the log directory is a file: nothing is appended, and no message has a line
        std::fs::write(&logs, "in the way").unwrap();
        let msgs: Vec<Value> = (0..8).map(|i| turn(i, &format!("message {i}"))).collect();
        record(&app, "c", &msgs);
        let row = state(&app, &msgs, 3);
        let (warm, _) = app.ensure_warm(&row, &msgs, "log_shell").unwrap();
        assert_eq!(named_line(&warm), None, "{warm}");
        assert!(warm.contains("in the directory that holds it. The compacted state is a summary"), "{warm}");
    }

    /// A frozen warm block names a line of log.md. A rebuild of the logs can move the lines, so it forgets the
    /// frozen blocks, and the next use renders them with the lines of the new file.
    #[test]
    fn rebuild_logs_clears_the_frozen_warm_blocks() {
        let tmp = TestDir::new("app-warm-rebuild");
        let app = app(&tmp);
        let logs = std::path::PathBuf::from(&app.cfg.log.dir);
        let msgs: Vec<Value> = (0..8).map(|i| turn(i, &format!("message {i}"))).collect();
        // the first two messages miss the log (its directory is a file); the others are appended from line 1
        std::fs::write(&logs, "in the way").unwrap();
        record(&app, "c", &msgs[..2]);
        std::fs::remove_file(&logs).unwrap();
        record(&app, "c", &msgs);
        record(&app, "d", &msgs);
        let row = state(&app, &msgs, 3);
        let other = app.store.insert_state(&StateRow { conv: "d".into(), ..row.clone() }).unwrap();
        let (before, _) = app.ensure_warm(&row, &msgs, "log_shell").unwrap();
        assert_eq!(named_line(&before), Some(4), "#2 is at line 1 of this log, and #3 follows it: {before}");
        app.ensure_warm(&app.store.state(other).unwrap().unwrap(), &msgs, "log_shell").unwrap();

        logfile::rebuild_all(&app.store, &app.cfg.log.dir, |_, _, _| {}).unwrap();
        // every session that was written lost its frozen blocks, the states themselves stay
        for id in [row.id, other] {
            let cleared = app.store.state(id).unwrap().unwrap();
            assert_eq!((cleared.warm, cleared.warm_tokens, cleared.cut), (None, None, 3), "state {id}");
        }
        // the next use renders the block again: #0 and #1 are in the file now, and #3 starts six lines further down
        let cleared = app.store.state(row.id).unwrap().unwrap();
        let (after, _) = app.ensure_warm(&cleared, &msgs, "log_shell").unwrap();
        assert_eq!(named_line(&after), Some(10), "{after}");
        assert_eq!(log_md(&app, "c").lines().nth(9).map(|l| l.starts_with("## #3 assistant ")), Some(true));
        assert_eq!(after.replace("line 10 of", "line 4 of"), before, "nothing but the line differs");
        assert_eq!(app.store.state(row.id).unwrap().unwrap().warm.as_deref(), Some(after.as_str()), "and it is frozen again");
    }

    fn headers(list: &[(&str, &str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (name, value) in list {
            h.insert(hyper::header::HeaderName::from_bytes(name.as_bytes()).unwrap(), hyper::header::HeaderValue::from_str(value).unwrap());
        }
        h
    }

    /// Cursed mode: the key of a request is its x-api-key, or else its authorization without "Bearer ", and goes by
    /// its name. The name is in the conversation key: the same session header with another key is another
    /// conversation.
    #[test]
    fn the_key_of_a_request() {
        let tmp = TestDir::new("app-key");
        let mut app = app(&tmp);
        let named = format!("k{}", canon::key_hash(b"sk-1"));
        assert!(named.len() == 33 && named.starts_with('k'), "{named}");
        // without --cursed there is no key
        assert_eq!(app.key_name(&headers(&[("x-api-key", "sk-1")])), None);
        app.cfg.cursed = true;
        for one in [
            &[("x-api-key", "sk-1")][..],
            &[("x-api-key", " sk-1 ")],
            &[("authorization", "Bearer sk-1")],
            &[("authorization", "bearer sk-1")],
            &[("authorization", "BEARER  sk-1 ")],
            &[("authorization", "Bearer\tsk-1")],
            &[("x-api-key", "sk-1"), ("authorization", "Bearer sk-2")],
            &[("authorization", "sk-1")],
        ] {
            assert_eq!(app.key_name(&headers(one)), Some(named.clone()), "{one:?}");
        }
        assert_eq!(app.key_name(&headers(&[("authorization", "Basic sk-1")])), Some(format!("k{}", canon::key_hash(b"Basic sk-1"))));
        assert_eq!(app.key_name(&headers(&[("authorization", "Bearersk-1")])), Some(format!("k{}", canon::key_hash(b"Bearersk-1"))), "no scheme: the value as it stands");
        assert_eq!(app.key_name(&headers(&[("x-api-key", ""), ("authorization", "Bearer sk-1")])), Some(named.clone()), "an empty x-api-key is no key");
        // "Bearer " is what a client with an empty token sends, and the server hands it on trimmed, as "Bearer": no key,
        // and not a key "Bearer" that every such client would share
        for none in [&[][..], &[("x-api-key", "")], &[("x-api-key", "  ")], &[("authorization", "Bearer ")], &[("authorization", "Bearer")], &[("authorization", "bearer  ")], &[("x-claude-code-session-id", "s")]] {
            assert_eq!(app.key_name(&headers(none)), None, "{none:?}");
        }

        // the conversation: the key's name goes into the hash, first
        let body = json!({"system": "s", "messages": [{"role": "user", "content": "hi"}]});
        let session = headers(&[("x-claude-code-session-id", "sess")]);
        assert_eq!(app.conv_key(&session, &body, None), (format!("h{}", canon::short_hash("sess/")), true), "as without --cursed");
        assert_eq!(app.conv_key(&session, &body, Some(&named)), (format!("h{}", canon::short_hash(&format!("{named}/sess/"))), true));
        assert_ne!(app.conv_key(&session, &body, Some(&named)).0, app.conv_key(&session, &body, Some("kother")).0);
        let first = canon::canonical(&body["messages"][0]).to_string();
        assert_eq!(app.conv_key(&HeaderMap::new(), &body, None), (format!("c{}", canon::short_hash(&format!("s\n{first}"))), false));
        assert_eq!(app.conv_key(&HeaderMap::new(), &body, Some(&named)), (format!("c{}", canon::short_hash(&format!("{named}\ns\n{first}"))), false));

        // the session's key is its row's: set when the store first gets the row, and kept
        let (conv, _, key) = app.session(&session, &body).unwrap();
        assert_eq!(key, None, "a request without a key");
        assert!(app.store.conv(&conv).unwrap().is_none(), "a session without a key gets its row as before, with its first request");
        let keyed = headers(&[("x-claude-code-session-id", "sess"), ("x-api-key", "sk-1")]);
        let (conv, from_header, key) = app.session(&keyed, &body).unwrap();
        assert_eq!((from_header, key.as_deref()), (true, Some(named.as_str())));
        assert_eq!(app.store.conv(&conv).unwrap().and_then(|r| r.key), Some(named.clone()), "stored at once, before any message");
        app.convs.lock().unwrap().clear();
        assert_eq!(app.session(&keyed, &body).unwrap().2, Some(named.clone()), "and found again by a process that did not see the session");

        // A request that comes to a session of a key by its name alone gets an error (it is then sent upstream as it
        // came): without a key, with a session header made so that it hashes like that session ("<key>/sess" + "/")
        let (forged_id, squat_id) = (format!("{named}/sess"), format!("{named}/later"));
        let forged = headers(&[("x-claude-code-session-id", forged_id.as_str())]);
        assert_eq!(app.conv_key(&forged, &body, None).0, conv, "the forged header names the session of the key");
        assert!(app.session(&forged, &body).is_err(), "and gets nothing of it");
        // with another key: its own session (another name), so no error and nothing of the first key's
        let other = headers(&[("x-claude-code-session-id", "sess"), ("x-api-key", "sk-2")]);
        let (other_conv, _, other_key) = app.session(&other, &body).unwrap();
        assert!(other_conv != conv && other_key != Some(named.clone()));
        // the other way round: a session that a request without a key made first is not taken over by a key
        let squat = headers(&[("x-claude-code-session-id", squat_id.as_str())]);
        let (squatted, _, none) = app.session(&squat, &body).unwrap();
        assert_eq!(none, None);
        let later = headers(&[("x-claude-code-session-id", "later"), ("x-api-key", "sk-1")]);
        assert_eq!(app.conv_key(&later, &body, Some(&named)).0, squatted);
        assert!(app.session(&later, &body).is_err(), "the key's request is sent as it came, and reads no log");
        // and without --cursed a session of a key is not reached either
        app.cfg.cursed = false;
        assert!(app.session(&forged, &body).is_err());
    }

    /// (position, role, conversation) of every header of a log of a key.
    fn key_headers(log: &str) -> Vec<(String, String, String)> {
        log.lines()
            .filter(|l| l.starts_with("## #"))
            .map(|l| {
                let p: Vec<&str> = l.split(' ').collect();
                assert_eq!(p.len(), 6, "a header of five parts: {l}");
                (p[1].to_string(), p[2].to_string(), p[5].to_string())
            })
            .collect()
    }

    /// What holds for the log of a key whenever no write failed: its headers are the rows of the key's sessions in
    /// the order they were stored, each at its log_line, and rebuild-logs gives the same bytes and the same lines.
    fn check_key(app: &App, key: &str) -> String {
        let log = log_md(app, key);
        let lines: Vec<&str> = log.lines().collect();
        let mut rows = Vec::new();
        app.store
            .each_message_of_key(key, |m| {
                rows.push((m.conv, m.idx, m.role, m.hash));
                Ok(())
            })
            .unwrap();
        let headers = key_headers(&log);
        assert_eq!(headers, rows.iter().map(|(conv, idx, role, _)| (format!("#{idx}"), role.clone(), conv.clone())).collect::<Vec<_>>(), "the rows in the order they were stored");
        let at: Vec<Option<u64>> = rows.iter().map(|(conv, _, _, hash)| app.store.log_line(conv, hash).unwrap()).collect();
        for ((conv, idx, _, _), line) in rows.iter().zip(&at) {
            let line = line.unwrap_or_else(|| panic!("{conv} #{idx} has no log_line"));
            assert!(lines[line as usize - 1].starts_with(&format!("## #{idx} ")) && lines[line as usize - 1].ends_with(&format!(" {conv}")), "line {line}");
        }
        assert!(log.ends_with('\n') && !log.ends_with("\n\n") && !log.contains("\n\n\n## #"));
        let mut report = Vec::new();
        logfile::rebuild_all(&app.store, &app.cfg.log.dir, |name, messages, lines| report.push((name.to_string(), messages, lines))).unwrap();
        assert!(log_md(app, key) == log, "rebuild-logs gives the file that was written message by message");
        assert_eq!(rows.iter().map(|(conv, _, _, hash)| app.store.log_line(conv, hash).unwrap()).collect::<Vec<_>>(), at, "and the same lines");
        assert!(report.contains(&(key.to_string(), rows.len(), lines.len() as u64)), "{report:?}");
        log
    }

    /// The sessions of a key append to the key's one log.md, each header naming its session, positions counted per
    /// session. A session without a key keeps a log of its own, and nothing of it is in the key's.
    #[test]
    fn the_sessions_of_a_key_share_one_log() {
        let tmp = TestDir::new("app-key-log");
        let mut app = app(&tmp);
        app.cfg.cursed = true;
        assert!(app.open("ha", Some("k1".into())).unwrap() && app.open("hb", Some("k1".into())).unwrap() && app.open("hn", None).unwrap());
        assert!(!app.open("ha", Some("k1".into())).unwrap(), "seen before");
        let a: Vec<Value> = (0..4).map(|i| turn(i, &format!("a {i}"))).collect();
        let b: Vec<Value> = (0..4).map(|i| turn(i, &format!("b {i}"))).collect();
        assert_eq!(record(&app, "ha", &a[..2]), 2);
        assert_eq!(record(&app, "hb", &b[..3]), 3);
        assert_eq!(record(&app, "hn", &a[..1]), 1);
        assert_eq!(record(&app, "ha", &a), 2);
        assert_eq!(record(&app, "hb", &b), 1);
        let log = check_key(&app, "k1");
        let want = [("#0", "user", "ha"), ("#1", "assistant", "ha"), ("#0", "user", "hb"), ("#1", "assistant", "hb"), ("#2", "user", "hb"), ("#2", "user", "ha"), ("#3", "assistant", "ha"), ("#3", "assistant", "hb")];
        assert_eq!(key_headers(&log), want.map(|(i, r, c)| (i.to_string(), r.to_string(), c.to_string())));
        assert!(log.contains(" ha\na 0\n\n## #1 assistant ") && !log.contains("\nb 4"), "{log}");
        // the session without a key: its own file, four parts a header, and the same message as a 0 of ha
        assert_eq!(check(&app, "hn").1, vec![0]);
        assert!(log_md(&app, "hn").starts_with("## #0 user ") && log_md(&app, "hn").lines().next().unwrap().split(' ').count() == 5);
        let mut dirs: Vec<String> = std::fs::read_dir(tmp.logs()).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
        dirs.sort();
        assert_eq!(dirs, ["hn", "k1"], "no directory of a session of the key");
    }

    /// Requests of the sessions of a key at the same time: the lock is the file's, so the file has their messages in
    /// the order of their rows, and none inside another.
    #[test]
    fn the_sessions_of_a_key_at_once() {
        let tmp = TestDir::new("app-key-threads");
        let app = app(&tmp);
        let convs = ["ha", "hb", "hc"];
        for conv in convs {
            app.open(conv, Some("k1".into())).unwrap();
        }
        let mut msgs: Vec<Vec<Value>> = vec![Vec::new(); convs.len()];
        for round in 0..20 {
            for (s, m) in msgs.iter_mut().enumerate() {
                for _ in 0..4 {
                    m.push(turn(m.len(), &format!("{} message {}\nof round {round}", convs[s], m.len())));
                }
            }
            // two requests a session at once: one with all four new messages, one with three of them
            let start = std::sync::Barrier::new(2 * convs.len());
            std::thread::scope(|scope| {
                for (s, m) in msgs.iter().enumerate() {
                    for behind in [0, 1] {
                        let (app, start, conv, m) = (&app, &start, convs[s], &m[..m.len() - behind]);
                        scope.spawn(move || {
                            start.wait();
                            record(app, conv, m);
                        });
                    }
                }
            });
        }
        let log = check_key(&app, "k1");
        assert_eq!(key_headers(&log).len(), 3 * 80, "every message once");
        for conv in convs {
            let positions: Vec<String> = key_headers(&log).into_iter().filter(|h| h.2 == conv).map(|h| h.0).collect();
            assert_eq!(positions, (0..80).map(|i| format!("#{i}")).collect::<Vec<_>>(), "{conv}: in order");
        }
    }

    /// The reply of a turn of a session of a key, stored when the turn ends: message #n under the hash that the
    /// chain gives it, in the key's log. The request that brings it back appends nothing of it; one that brings it
    /// changed has the changed one appended as well.
    #[test]
    fn the_reply_of_a_turn() {
        let tmp = TestDir::new("app-reply");
        let app = app(&tmp);
        app.open("ha", Some("k1".into())).unwrap();
        let msgs = vec![turn(0, "hi")];
        record(&app, "ha", &msgs);
        let at = canon::chain(&msgs)[1].clone();
        let reply = json!({"role": "assistant", "content": [{"type": "thinking", "thinking": "hm", "signature": "s"}, {"type": "text", "text": "hello"}]});
        assert_eq!(app.record_reply("ha", &at, 1, &reply).unwrap(), 1);
        assert_eq!(app.record_reply("ha", &at, 1, &reply).unwrap(), 0, "the same reply once more: stored already");
        let log = check_key(&app, "k1");
        assert!(log.ends_with(" ha\n[thinking] hm\nhello\n"), "{log}");
        // the client sends it back as it got it: the hash is the one the chain gives the request's message #1
        let back = [msgs.clone(), vec![reply.clone(), turn(2, "and?")]].concat();
        let c = Conversation::from_body(&json!({"messages": back}), app.cfg.meta.chars_per_token);
        assert_eq!(app.store.log_line("ha", &c.chain[2]).unwrap(), Some(4));
        assert_eq!(record(&app, "ha", &back), 1, "the new message alone");
        // even from a process that did not know the hash yet
        app.rt("ha", |rt| rt.known = None);
        assert_eq!(record(&app, "ha", &back), 0);
        // changed: another message, stored and appended as well
        let mut changed = back.clone();
        changed[1] = json!({"role": "assistant", "content": "hello"});
        assert_eq!(record(&app, "ha", &changed), 2);
        let log = check_key(&app, "k1");
        let want = [("#0", "user"), ("#1", "assistant"), ("#2", "user"), ("#1", "assistant"), ("#2", "user")];
        assert_eq!(key_headers(&log), want.map(|(i, r)| (i.to_string(), r.to_string(), "ha".to_string())));
        assert_eq!(log.matches("\nhello\n").count(), 2, "{log}");
    }
}
