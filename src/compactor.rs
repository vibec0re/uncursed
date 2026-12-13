//! Background compaction jobs on a second box (OpenAI-compatible chat completions, e.g. vLLM).
//!
//! P (update): current state + the next slice of messages → edits to the state.
//! I (rebuild): an older rebuild (or nothing) + all raw messages since → a fresh state.
//! Loss compounds only between rebuilds. What a state leaves out is in the session's log.md, as every message is.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Semaphore;

use crate::canon::{self, Render};
use crate::config::{Compactor as CompactorCfg, CompactorBackend, Meta};
use crate::plan::{JobPlan, Kind};
use crate::store::{StateRow, Store};
use crate::{log, now_ms};

/// The working state the backend sees in the warm block.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct State {
    pub task: String,
    pub instructions: Vec<String>,
    pub facts: Vec<String>,
    pub changes: Vec<String>,
    pub dead_ends: Vec<String>,
    pub plan: Vec<String>,
    pub now: String,
}

/// "3. foo", "3) foo", "- foo", "* foo" → "foo" (models number their own list items).
fn strip_enum(s: &str) -> &str {
    let t = s.trim();
    let digits = t.chars().take_while(char::is_ascii_digit).count();
    let rest = if digits > 0 && t[digits..].starts_with(['.', ')']) { &t[digits + 1..] } else { t };
    rest.trim_start_matches(['-', '*', '•']).trim()
}

const SECTIONS: [(&str, &str); 4] = [
    ("instructions", "User instructions and preferences"),
    ("facts", "Verified facts"),
    ("changes", "Changes made"),
    ("dead_ends", "Dead ends (do not retry)"),
];

impl State {
    fn list(&self, key: &str) -> &Vec<String> {
        match key {
            "instructions" => &self.instructions,
            "facts" => &self.facts,
            "changes" => &self.changes,
            _ => &self.dead_ends,
        }
    }

    fn list_mut(&mut self, key: &str) -> &mut Vec<String> {
        match key {
            "instructions" => &mut self.instructions,
            "facts" => &mut self.facts,
            "changes" => &mut self.changes,
            _ => &mut self.dead_ends,
        }
    }

    /// Markdown for the warm block.
    pub fn render_md(&self) -> String {
        let mut s = format!("## Task\n{}\n", if self.task.trim().is_empty() { "(not stated yet)" } else { self.task.trim() });
        for (key, title) in SECTIONS {
            let l = self.list(key);
            if !l.is_empty() {
                s.push_str(&format!("\n## {title}\n"));
                for x in l {
                    s.push_str(&format!("- {}\n", strip_enum(x)));
                }
            }
        }
        if !self.plan.is_empty() {
            s.push_str("\n## Plan / next steps\n");
            for (i, x) in self.plan.iter().enumerate() {
                s.push_str(&format!("{}. {}\n", i + 1, strip_enum(x)));
            }
        }
        if !self.now.trim().is_empty() {
            s.push_str(&format!("\n## Where things stood\n{}\n", self.now.trim()));
        }
        s
    }

    /// Numbered form for an update job, so removals can name items.
    pub fn render_numbered(&self) -> String {
        let mut s = format!("task: {}\n", self.task.trim());
        for (key, _) in SECTIONS {
            s.push_str(&format!("{key}:\n"));
            for (i, x) in self.list(key).iter().enumerate() {
                s.push_str(&format!("  [{i}] {}\n", x.trim()));
            }
        }
        s.push_str("plan:\n");
        for x in &self.plan {
            s.push_str(&format!("  - {}\n", strip_enum(x)));
        }
        s.push_str(&format!("now: {}\n", self.now.trim()));
        s
    }

    /// Last resort for a state over `max_tokens`: drop the oldest item of the longest of facts / changes / dead ends
    /// until it fits (instructions, task, plan and now stay). Returns how many items were dropped.
    pub fn trim_oldest(&mut self, max_tokens: usize, chars_per_token: f64) -> usize {
        let mut dropped = 0;
        while canon::tokens(self.render_md().len(), chars_per_token) > max_tokens {
            let longest = ["facts", "changes", "dead_ends"].into_iter().max_by_key(|k| self.list(k).len()).unwrap_or("facts");
            let l = self.list_mut(longest);
            if l.is_empty() {
                break;
            }
            l.remove(0);
            dropped += 1;
        }
        dropped
    }

    pub fn apply(&mut self, ed: &Edits) {
        if !ed.task.trim().is_empty() {
            self.task = ed.task.trim().to_string();
        }
        for (key, _) in SECTIONS {
            let rm: HashSet<i64> = ed.remove.get(key).iter().copied().collect();
            let l = self.list_mut(key);
            let kept: Vec<String> = l.iter().enumerate().filter(|(i, _)| !rm.contains(&(*i as i64))).map(|(_, x)| x.clone()).collect();
            *l = kept;
            for x in ed.add.get(key) {
                if !x.trim().is_empty() && !l.iter().any(|y| y.trim() == x.trim()) {
                    l.push(x.trim().to_string());
                }
            }
        }
        if !ed.plan.is_empty() {
            self.plan = ed.plan.iter().map(|x| x.trim().to_string()).filter(|x| !x.is_empty()).collect();
        }
        if !ed.now.trim().is_empty() {
            self.now = ed.now.trim().to_string();
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct Lists<T> {
    pub instructions: Vec<T>,
    pub facts: Vec<T>,
    pub changes: Vec<T>,
    pub dead_ends: Vec<T>,
}

impl<T> Lists<T> {
    fn get(&self, key: &str) -> &Vec<T> {
        match key {
            "instructions" => &self.instructions,
            "facts" => &self.facts,
            "changes" => &self.changes,
            _ => &self.dead_ends,
        }
    }
}

/// Output of an update job.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct Edits {
    pub task: String,
    pub add: Lists<String>,
    pub remove: Lists<i64>,
    pub plan: Vec<String>,
    pub now: String,
}

/// Output of a rebuild job.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct Rebuild {
    pub state: State,
}

fn str_list() -> Value {
    json!({"type": "array", "items": {"type": "string"}})
}

fn int_list() -> Value {
    json!({"type": "array", "items": {"type": "integer"}})
}

fn obj(props: Value) -> Value {
    let required: Vec<String> = props.as_object().map(|o| o.keys().cloned().collect()).unwrap_or_default();
    json!({"type": "object", "properties": props, "required": required, "additionalProperties": false})
}

fn state_schema() -> Value {
    obj(json!({
        "task": {"type": "string"}, "instructions": str_list(), "facts": str_list(), "changes": str_list(),
        "dead_ends": str_list(), "plan": str_list(), "now": {"type": "string"}
    }))
}

pub fn edits_schema() -> Value {
    let lists = |item: Value| obj(json!({"instructions": item, "facts": item, "changes": item, "dead_ends": item}));
    obj(json!({
        "task": {"type": "string"}, "add": lists(str_list()), "remove": lists(int_list()), "plan": str_list(),
        "now": {"type": "string"}
    }))
}

pub fn rebuild_schema() -> Value {
    obj(json!({"state": state_schema()}))
}

/// Output of a shrink call: only removals and merged replacements.
pub fn shrink_schema() -> Value {
    let lists = |item: Value| obj(json!({"instructions": item, "facts": item, "changes": item, "dead_ends": item}));
    obj(json!({"remove": lists(int_list()), "add": lists(str_list())}))
}

const CONTEXT: &str = "You maintain the working memory of an AI assistant or agent (software work, or any long conversation with a user) \
whose conversation has grown too long to keep in its context window. From now on the agent sees only (1) this memory and (2) the most \
recent messages verbatim. Every message stays in a log file that the agent can search with a tool. Anything left out of the memory is \
still retrievable, but only if the agent knows to look for it — so the memory must say what exists.";

const ITEM_RULES: &str = "- instructions: the user's explicit requests, constraints and preferences, near-verbatim, as long as they apply.\n\
- facts: verified facts that matter going forward: exact paths, names, commands, versions, numbers, URLs, error messages, decisions and their reasons, \
and what the user told about themselves (habits, plans, possessions, numbers, dates). When a fact changes, keep only the newest value and \
say so, e.g. \"attended 5 support-group sessions (earlier: 3)\" — never keep an outdated value unmarked.\n\
- changes: changes actually applied (which file or system, what changed, verified or not).\n\
- dead_ends: approaches that failed and why, so they are not retried.\n\
- plan: the complete list of remaining steps, in order.\n\
- now: where the work stands at the end of the conversation part — what the agent was doing, what it was waiting for, what it was about to do next.";

const STYLE: &str = "Be specific and terse; exact identifiers beat prose. Never invent anything; mark unverified claims as unverified. \
Messages are numbered #N; system reminders shown as markers are kept verbatim elsewhere and need no summary. Reply with the JSON object only.";

pub fn update_system() -> String {
    format!(
        "{CONTEXT}\n\nYou get the current memory (numbered items) and the next part of the conversation. Return edits:\n\
- add: new items per list (do not repeat items already present).\n\
- remove: numbers of items that are no longer true or no longer needed going forward (details of finished work stay in the log).\n\
- task: the overall goal if it is new, changed or became clearer, else an empty string.\n\
{ITEM_RULES}\n\n{STYLE}"
    )
}

pub fn rebuild_system(target_words: usize) -> String {
    format!(
        "{CONTEXT}\n\nYou get an older memory (possibly empty) and the raw conversation since that memory. Write the \
memory from scratch (state), so that the agent can continue with only the memory and the most recent messages.\n\
- task: the overall goal.\n{ITEM_RULES}\nKeep the state tight: at most about {target_words} words in total. Drop what no longer matters \
going forward; it stays retrievable in the log.\n\n{STYLE}"
    )
}

pub fn shrink_system(target_words: usize) -> String {
    format!(
        "{CONTEXT}\n\nThe memory has grown too big and must shrink to at most about {target_words} words. Everything you drop stays \
retrievable: the original messages are in the log, and the agent can search it. Return edits:\n\
- remove: numbers of items to drop, or to replace by a shorter or merged item.\n\
- add: the merged or shortened replacements (only for removed items; nothing new).\n\
Keep the user's instructions that still apply, and what is likely needed going forward: the current task, open threads, the newest \
value of things that changed (with the earlier value in a few words). Drop or merge: details of finished work, superseded values, \
near-duplicates, one-off details. Prefer merging related items into one line over dropping them. {STYLE}"
    )
}

/// The user message of an update job: the state to edit, and messages #from to #to as `render_slice` gives them.
fn update_user(base: &State, from: usize, to: usize, input: &str) -> String {
    format!(
        "<memory>\n{}</memory>\n\n<conversation from=\"#{from}\" to=\"#{to}\">\n{input}</conversation>\n\nUpdate the memory with this part of the conversation.",
        if *base == State::default() { "(empty)\n".to_string() } else { base.render_numbered() }
    )
}

/// The user message of a rebuild job: the older state, and messages #from to #to. `words`: what the new state
/// may have at most.
fn rebuild_user(base: &State, from: usize, to: usize, input: &str, words: usize) -> String {
    let older = if *base == State::default() { "(empty)".to_string() } else { base.render_md() };
    let older_words = older.split_whitespace().count();
    let size_note = if older_words > words {
        format!(" The older memory is about {older_words} words, over the budget of {words}: the new state must be shorter — merge related items, drop details of finished topics (they stay in the log).")
    } else {
        String::new()
    };
    format!(
        "<older-memory>\n{older}\n</older-memory>\n\n<conversation from=\"#{from}\" to=\"#{to}\">\n{input}</conversation>\n\n\
Write the memory as of the end of this conversation part (at most about {words} words).{size_note}"
    )
}

/// A user message once more, after a reply to it hit max_tokens and its JSON was cut off.
fn shorter_user(user: &str) -> String {
    format!("{user}\n\nIMPORTANT: a previous reply to this was too long and got cut off. Keep it much shorter: memory items one line each.")
}

/// Messages for compactor input: verbatim-kept reminders become markers, tool results are cut, no thinking.
pub fn render_slice(msgs: &[Value], from: usize, to: usize, verbatim: &HashSet<String>, max_result_chars: usize) -> String {
    let opt = Render { max_result_chars, thinking: false, hide_reminders: false };
    let mut out = String::new();
    for (i, m) in msgs.iter().enumerate().take(to).skip(from) {
        let r = canon::role(m);
        if r == "system" {
            let t = canon::system_message_text(m);
            let t = t.trim();
            let wrapped = if canon::is_reminder(t) { t.to_string() } else { format!("<system-reminder>\n{t}\n</system-reminder>") };
            if verbatim.contains(&wrapped) {
                out.push_str(&format!("#{i} system\n[system reminder, kept verbatim]\n\n"));
                continue;
            }
        }
        let mut m2 = m.clone();
        if r == "user" {
            let b: Vec<Value> = canon::blocks(m)
                .into_iter()
                .map(|b| {
                    let t = b.get("text").and_then(Value::as_str).unwrap_or("").trim().to_string();
                    if b.get("type").and_then(Value::as_str) == Some("text") && verbatim.contains(&t) {
                        json!({"type": "text", "text": "[system reminder, kept verbatim]"})
                    } else {
                        b
                    }
                })
                .collect();
            m2["content"] = Value::Array(b);
        }
        out.push_str(&canon::render(&m2, i, opt));
        out.push('\n');
    }
    out
}

/// Pull the JSON object out of a model reply (tolerates code fences and stray text).
pub fn extract_json(text: &str) -> Option<Value> {
    if let Ok(v) = serde_json::from_str::<Value>(text.trim()) {
        return Some(v);
    }
    let start = text.find('{')?;
    let end = text.rfind('}')?;
    serde_json::from_str(&text[start..=end]).ok()
}

/// Everything a job needs, captured at scheduling time (the request is gone when the job runs).
#[derive(Debug, Clone)]
pub struct Job {
    pub conv: String,
    pub plan: JobPlan,
    pub cut_hash: String,
    /// State to start from: the newest (P) or an older rebuild (I); empty when none.
    pub base_state: State,
    pub input: String,
    pub avoid: Option<String>,
}

pub struct Compactor {
    pub cfg: CompactorCfg,
    pub meta: Meta,
    client: reqwest::Client,
    sems: HashMap<String, Arc<Semaphore>>,
}

pub struct JobResult {
    pub state_id: i64,
    pub backend: String,
    pub ms: u64,
}

impl Compactor {
    pub fn new(cfg: CompactorCfg, meta: Meta) -> Result<Compactor, String> {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(cfg.timeout_s))
            // drop idle connections before the server's keep-alive (uvicorn: 5 s) closes them under us
            .pool_idle_timeout(Duration::from_secs(3))
            .no_proxy()
            .build()
            .map_err(|e| format!("compactor http client: {e}"))?;
        let sems = cfg.backends.iter().map(|b| (b.name.clone(), Arc::new(Semaphore::new(cfg.concurrency)))).collect();
        Ok(Compactor { cfg, meta, client, sems })
    }

    pub fn enabled(&self) -> bool {
        !self.cfg.backends.is_empty()
    }

    /// Backends to try, the preferred one (not the box serving the conversation) first.
    fn order(&self, avoid: Option<&str>) -> Vec<&CompactorBackend> {
        let mut v: Vec<&CompactorBackend> = self.cfg.backends.iter().collect();
        v.sort_by_key(|b| Some(b.name.as_str()) == avoid);
        v
    }

    async fn call(&self, b: &CompactorBackend, system: &str, user: &str, name: &str, schema: &Value) -> Result<Value, String> {
        let mut body = json!({
            "model": b.model,
            "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}],
            "max_tokens": self.cfg.max_tokens,
            "temperature": self.cfg.temperature,
            "top_p": self.cfg.top_p,
            "chat_template_kwargs": {"enable_thinking": self.cfg.thinking},
        });
        if self.cfg.structured_output {
            body["response_format"] = json!({"type": "json_schema", "json_schema": {"name": name, "schema": schema, "strict": true}});
        }
        let url = format!("{}/v1/chat/completions", b.url.trim_end_matches('/'));
        let post = |body: &Value| {
            // The same mark as on the client's requests (src/proxy.rs, upstream_headers): thor-router refuses to send
            // a request with it to its meta model, which is another proxy. Without it a backend entry that names
            // that model would put this proxy's compaction prompts into the other proxy's store
            let mut rb = self.client.post(&url).json(body).header("x-localmaxxing", "1");
            for (k, v) in &b.headers {
                rb = rb.header(k.as_str(), v.as_str());
            }
            rb.send()
        };
        // one retry when the request never got through (a connection closed by the server between requests)
        let mut resp = match post(&body).await {
            Ok(r) => r,
            Err(e) if e.is_request() || e.is_connect() => {
                log(json!({"event": "compactor_retry", "backend": b.name, "error": e.to_string()}));
                post(&body).await.map_err(|e| format!("{}: {e}", b.name))?
            }
            Err(e) => return Err(format!("{}: {e}", b.name)),
        };
        if resp.status().as_u16() == 400 && self.cfg.structured_output {
            // the server does not take the schema: plain JSON instead
            body.as_object_mut().map(|o| o.remove("response_format"));
            resp = post(&body).await.map_err(|e| format!("{}: {e}", b.name))?;
        }
        let status = resp.status();
        let text = resp.text().await.map_err(|e| format!("{}: {e}", b.name))?;
        if !status.is_success() {
            return Err(format!("{}: HTTP {status}: {}", b.name, text.chars().take(300).collect::<String>()));
        }
        let v: Value = serde_json::from_str(&text).map_err(|e| format!("{}: bad response: {e}", b.name))?;
        let content = v.pointer("/choices/0/message/content").and_then(Value::as_str).unwrap_or("");
        let finish = v.pointer("/choices/0/finish_reason").and_then(Value::as_str).unwrap_or("");
        extract_json(content).ok_or_else(|| format!("{}: no JSON in reply (finish_reason {finish}, {} chars)", b.name, content.len()))
    }

    /// One LLM call on the best available backend; on a failure the next backend is tried.
    async fn ask(&self, avoid: Option<&str>, system: &str, user: &str, name: &str, schema: &Value) -> Result<(Value, String), String> {
        let mut errors = Vec::new();
        for b in self.order(avoid) {
            let _permit = match self.sems.get(&b.name) {
                Some(s) => Some(s.clone().acquire_owned().await.map_err(|e| e.to_string())?),
                None => None,
            };
            match self.call(b, system, user, name, schema).await {
                Ok(v) => return Ok((v, b.name.clone())),
                // the reply hit max_tokens and the JSON is cut off: once more, asking for a much shorter one
                Err(e) if e.contains("finish_reason length") => {
                    log(json!({"event": "compactor_too_long", "backend": b.name, "error": e}));
                    match self.call(b, system, &shorter_user(user), name, schema).await {
                        Ok(v) => return Ok((v, b.name.clone())),
                        Err(e2) => errors.push(format!("{e}; shorter retry: {e2}")),
                    }
                }
                Err(e) => errors.push(e),
            }
        }
        Err(if errors.is_empty() { "no compactor backends configured".into() } else { errors.join("; ") })
    }

    pub async fn run(&self, store: &Store, job: Job) -> Result<JobResult, String> {
        let t0 = Instant::now();
        let p = &job.plan;
        let to = p.cut - 1;
        let (state, backend) = match p.kind {
            Kind::P => {
                let user = update_user(&job.base_state, p.input_from, to, &job.input);
                let (v, backend) = self.ask(job.avoid.as_deref(), &update_system(), &user, "memory_edits", &edits_schema()).await?;
                let edits: Edits = serde_json::from_value(v).map_err(|e| format!("edits: {e}"))?;
                let mut st = job.base_state.clone();
                st.apply(&edits);
                (st, backend)
            }
            Kind::I => {
                let words = self.target_words();
                let user = rebuild_user(&job.base_state, p.input_from, to, &job.input, words);
                let (v, backend) = self.ask(job.avoid.as_deref(), &rebuild_system(words), &user, "memory_rebuild", &rebuild_schema()).await?;
                let rb: Rebuild = serde_json::from_value(v).map_err(|e| format!("rebuild: {e}"))?;
                (rb.state, backend)
            }
        };
        let state = self.enforce_budget(&job, state).await;
        let state_json = serde_json::to_string(&state).map_err(|e| e.to_string())?;
        let ms = t0.elapsed().as_millis() as u64;
        let row = StateRow {
            id: 0,
            conv: job.conv.clone(),
            kind: p.kind,
            base: p.base,
            cut: p.cut,
            cut_hash: job.cut_hash.clone(),
            p_since_rebuild: p.p_since_rebuild,
            tokens: canon::tokens(state.render_md().len(), self.meta.chars_per_token),
            state: state_json,
            backend: Some(backend.clone()),
            job_ms: ms,
            created_ms: now_ms(),
            warm: None,
            warm_tokens: None,
        };
        let state_id = store.insert_state(&row)?;
        Ok(JobResult { state_id, backend, ms })
    }

    /// Words a state should have at most (about 60% of `state_max`, so it can grow before the next shrink).
    fn target_words(&self) -> usize {
        ((self.meta.state_max as f64 * self.meta.chars_per_token / 6.0 * 0.6) as usize).max(300)
    }

    fn state_tokens(&self, s: &State) -> usize {
        canon::tokens(s.render_md().len(), self.meta.chars_per_token)
    }

    /// A state over `state_max` is shrunk by the compactor (removals + merged items, up to two calls); one that is still far
    /// over loses its oldest items (never instructions). Without this a long conversation's state only grows: every job
    /// becomes a rebuild, and a rebuild's reply eventually no longer fits `max_tokens`.
    async fn enforce_budget(&self, job: &Job, mut state: State) -> State {
        let before = self.state_tokens(&state);
        if before <= self.meta.state_max {
            return state;
        }
        let words = self.target_words();
        let mut calls = 0;
        while calls < 2 && self.state_tokens(&state) > self.meta.state_max {
            calls += 1;
            let cur = state.render_md().split_whitespace().count();
            let user = format!(
                "<memory>\n{}</memory>\n\nThis memory is about {cur} words; it must be at most about {words} words. Return the edits.",
                state.render_numbered()
            );
            match self.ask(job.avoid.as_deref(), &shrink_system(words), &user, "memory_shrink", &shrink_schema()).await {
                Ok((v, _)) => match serde_json::from_value::<Edits>(v) {
                    Ok(ed) => state.apply(&ed),
                    Err(e) => log(json!({"event": "shrink_error", "conv": job.conv, "error": format!("edits: {e}")})),
                },
                Err(e) => {
                    log(json!({"event": "shrink_error", "conv": job.conv, "error": e}));
                    break;
                }
            }
        }
        let shrunk = self.state_tokens(&state);
        let dropped = state.trim_oldest(self.meta.state_max * 3 / 2, self.meta.chars_per_token);
        log(json!({"event": "state_shrink", "conv": job.conv, "before": before, "after_shrink": shrunk,
            "after": self.state_tokens(&state), "calls": calls, "dropped": dropped}));
        state
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn apply_edits() {
        let mut s = State { task: "t".into(), facts: vec!["a".into(), "b".into(), "c".into()], ..State::default() };
        let ed: Edits = serde_json::from_value(json!({
            "task": "", "add": {"facts": ["d", "a"], "dead_ends": ["x failed"]}, "remove": {"facts": [1, 9]},
            "plan": ["p1"], "now": "doing d"
        }))
        .unwrap();
        s.apply(&ed);
        assert_eq!(s.task, "t");
        assert_eq!(s.facts, vec!["a", "c", "d"]);
        assert_eq!(s.dead_ends, vec!["x failed"]);
        assert_eq!(s.plan, vec!["p1"]);
        assert_eq!(s.now, "doing d");
        assert!(s.render_md().contains("## Dead ends (do not retry)\n- x failed"));
        assert!(s.render_numbered().contains("  [2] d"));
    }

    #[test]
    fn trim_oldest_keeps_instructions() {
        let mut s = State {
            task: "t".into(),
            instructions: vec!["never push".into()],
            facts: (0..50).map(|i| format!("fact {i} {}", "x".repeat(60))).collect(),
            changes: (0..10).map(|i| format!("change {i}")).collect(),
            ..State::default()
        };
        let n = s.trim_oldest(400, 3.1);
        assert!(n > 0);
        assert_eq!(s.instructions, vec!["never push"]);
        assert!(canon::tokens(s.render_md().len(), 3.1) <= 400);
        assert_eq!(s.facts.last().map(|f| f.starts_with("fact 49")), Some(true), "the newest facts stay");
        assert!(!s.facts.iter().any(|f| f.starts_with("fact 0 ")), "the oldest go first");
    }

    #[test]
    fn enumerations_stripped() {
        assert_eq!(strip_enum("1. 1. Create shaders/"), "1. Create shaders/");
        assert_eq!(strip_enum("12) x"), "x");
        assert_eq!(strip_enum("- y"), "y");
        assert_eq!(strip_enum("2026 was fine"), "2026 was fine");
        let s = State { plan: vec!["1. a".into(), "2) b".into()], ..State::default() };
        assert!(s.render_md().contains("1. a\n2. b\n"));
    }

    #[test]
    fn json_extraction() {
        assert_eq!(extract_json("```json\n{\"a\": 1}\n```"), Some(json!({"a": 1})));
        assert_eq!(extract_json("nope"), None);
    }

    #[test]
    fn schemas_are_strict() {
        let s = edits_schema();
        assert_eq!(s["additionalProperties"], false);
        assert_eq!(s["required"], json!(["task", "add", "remove", "plan", "now"]));
        // a rebuild is the state and nothing else
        let r = rebuild_schema();
        assert_eq!((&r["additionalProperties"], &r["required"]), (&json!(false), &json!(["state"])));
        assert_eq!(r["properties"]["state"]["required"].as_array().unwrap().len(), 7);
        assert_eq!(shrink_schema()["required"], json!(["remove", "add"]));
    }

    // The three parts that the system texts share, written out here a second time: a test of a whole text then
    // fails on any change of a word.
    const CONTEXT_TEXT: &str = "You maintain the working memory of an AI assistant or agent (software work, or any long conversation with a user) whose conversation has grown too long to keep in its context window. From now on the agent sees only (1) this memory and (2) the most recent messages verbatim. Every message stays in a log file that the agent can search with a tool. Anything left out of the memory is still retrievable, but only if the agent knows to look for it — so the memory must say what exists.";
    const ITEM_RULES_TEXT: &str = "- instructions: the user's explicit requests, constraints and preferences, near-verbatim, as long as they apply.\n- facts: verified facts that matter going forward: exact paths, names, commands, versions, numbers, URLs, error messages, decisions and their reasons, and what the user told about themselves (habits, plans, possessions, numbers, dates). When a fact changes, keep only the newest value and say so, e.g. \"attended 5 support-group sessions (earlier: 3)\" — never keep an outdated value unmarked.\n- changes: changes actually applied (which file or system, what changed, verified or not).\n- dead_ends: approaches that failed and why, so they are not retried.\n- plan: the complete list of remaining steps, in order.\n- now: where the work stands at the end of the conversation part — what the agent was doing, what it was waiting for, what it was about to do next.";
    const STYLE_TEXT: &str = "Be specific and terse; exact identifiers beat prose. Never invent anything; mark unverified claims as unverified. Messages are numbered #N; system reminders shown as markers are kept verbatim elsewhere and need no summary. Reply with the JSON object only.";

    #[test]
    fn the_system_texts() {
        assert_eq!(
            update_system(),
            format!(
                "{CONTEXT_TEXT}\n\nYou get the current memory (numbered items) and the next part of the conversation. Return edits:\n- add: new items per list (do not repeat items already present).\n- remove: numbers of items that are no longer true or no longer needed going forward (details of finished work stay in the log).\n- task: the overall goal if it is new, changed or became clearer, else an empty string.\n{ITEM_RULES_TEXT}\n\n{STYLE_TEXT}"
            )
        );
        assert_eq!(
            rebuild_system(650),
            format!(
                "{CONTEXT_TEXT}\n\nYou get an older memory (possibly empty) and the raw conversation since that memory. Write the memory from scratch (state), so that the agent can continue with only the memory and the most recent messages.\n- task: the overall goal.\n{ITEM_RULES_TEXT}\nKeep the state tight: at most about 650 words in total. Drop what no longer matters going forward; it stays retrievable in the log.\n\n{STYLE_TEXT}"
            )
        );
        assert_eq!(
            shrink_system(650),
            format!(
                "{CONTEXT_TEXT}\n\nThe memory has grown too big and must shrink to at most about 650 words. Everything you drop stays retrievable: the original messages are in the log, and the agent can search it. Return edits:\n- remove: numbers of items to drop, or to replace by a shorter or merged item.\n- add: the merged or shortened replacements (only for removed items; nothing new).\nKeep the user's instructions that still apply, and what is likely needed going forward: the current task, open threads, the newest value of things that changed (with the earlier value in a few words). Drop or merge: details of finished work, superseded values, near-duplicates, one-off details. Prefer merging related items into one line over dropping them. {STYLE_TEXT}"
            )
        );
        // no text speaks of what the agent no longer has
        for text in [update_system(), rebuild_system(650), shrink_system(650)] {
            for gone in ["archive", "index", "episode", "keys", "notes"] {
                assert!(!text.contains(gone), "{gone}: {text}");
            }
        }
    }

    #[test]
    fn the_user_messages() {
        let input = "#3 assistant\nok\n\n#4 user\ngo on\n\n";
        let conversation = |from: usize| format!("<conversation from=\"#{from}\" to=\"#4\">\n#3 assistant\nok\n\n#4 user\ngo on\n\n</conversation>");
        let base = State { task: "t".into(), facts: vec!["a".into()], plan: vec!["p".into()], now: "n".into(), ..State::default() };

        // an update: the state with its items numbered, then the messages
        assert_eq!(
            update_user(&base, 3, 4, input),
            format!("<memory>\ntask: t\ninstructions:\nfacts:\n  [0] a\nchanges:\ndead_ends:\nplan:\n  - p\nnow: n\n</memory>\n\n{}\n\nUpdate the memory with this part of the conversation.", conversation(3))
        );
        assert_eq!(update_user(&State::default(), 0, 4, input), format!("<memory>\n(empty)\n</memory>\n\n{}\n\nUpdate the memory with this part of the conversation.", conversation(0)));

        // a rebuild: the older state as the model sees a state, then the messages
        assert_eq!(
            rebuild_user(&State::default(), 0, 4, input, 650),
            format!("<older-memory>\n(empty)\n</older-memory>\n\n{}\n\nWrite the memory as of the end of this conversation part (at most about 650 words).", conversation(0))
        );
        let older = "<older-memory>\n## Task\nt\n\n## Verified facts\n- a\n\n## Plan / next steps\n1. p\n\n## Where things stood\nn\n\n</older-memory>";
        assert_eq!(
            rebuild_user(&base, 3, 4, input, 650),
            format!("{older}\n\n{}\n\nWrite the memory as of the end of this conversation part (at most about 650 words).", conversation(3))
        );
        // an older state over the budget (it has 20 words): the note says where its details stay
        assert_eq!(
            rebuild_user(&base, 3, 4, input, 19),
            format!(
                "{older}\n\n{}\n\nWrite the memory as of the end of this conversation part (at most about 19 words). The older memory is about 20 words, over the budget of 19: the new state must be shorter — merge related items, drop details of finished topics (they stay in the log).",
                conversation(3)
            )
        );
        assert!(!rebuild_user(&base, 3, 4, input, 20).contains("over the budget"), "at the budget is not over it");

        // the one retry after a reply that was cut off
        assert_eq!(shorter_user("the message"), "the message\n\nIMPORTANT: a previous reply to this was too long and got cut off. Keep it much shorter: memory items one line each.");
    }

    #[test]
    fn slice_hides_verbatim_reminders() {
        let r = "<system-reminder>\nCLAUDE.md\n</system-reminder>".to_string();
        let msgs = vec![
            json!({"role": "user", "content": [{"type": "text", "text": r}, {"type": "text", "text": "fix the bug"}]}),
            json!({"role": "system", "content": "CLAUDE.md"}),
        ];
        let verbatim: HashSet<String> = [r.clone()].into_iter().collect();
        let out = render_slice(&msgs, 0, 2, &verbatim, 1000);
        assert!(out.contains("fix the bug"));
        assert!(!out.contains("\nCLAUDE.md\n"));
        assert!(out.contains("#1 system\n[system reminder, kept verbatim]"));
    }
}
