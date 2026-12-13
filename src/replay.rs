//! `uncursed replay <captures-dir>`: run thor-router captures through the same decisions offline.
//!
//! No backend is contacted. Compaction jobs are simulated: a job scheduled at request r is ready at request
//! r + lag, and its state has a fixed size. Reports, per conversation, what the backend would have seen
//! (live context vs raw), how many jobs and swaps there would have been, whether the rewritten message lists are
//! well-formed, and how stable the client's message prefix is between turns.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use serde_json::{Value, json};

use crate::config::{Config, Meta};
use crate::plan::{self, Conversation, Kind, StateInfo};
use crate::sandbox;
use crate::view;

struct Req {
    ts: String,
    body: Value,
}

#[derive(Default, Debug)]
struct ConvReport {
    requests: usize,
    messages: usize,
    raw_max: usize,
    live_max: usize,
    raw_sum: usize,
    live_sum: usize,
    meta_turns: usize,
    jobs_p: usize,
    jobs_i: usize,
    swaps: usize,
    problems: usize,
    first_problem: Option<String>,
    prefix_ok: usize,
    prefix_pairs: usize,
}

pub fn load_captures(dir: &Path) -> Result<BTreeMap<String, Vec<(String, Value)>>, String> {
    let mut groups: BTreeMap<String, Vec<Req>> = BTreeMap::new();
    let rd = std::fs::read_dir(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    for ent in rd.flatten() {
        let name = ent.file_name().to_string_lossy().into_owned();
        if !name.ends_with(".json") || name.ends_with(".request.json") {
            continue;
        }
        let Ok(meta) = std::fs::read_to_string(ent.path()).map(|t| serde_json::from_str::<Value>(&t).unwrap_or(Value::Null)) else { continue };
        let path = meta.get("path").and_then(Value::as_str).unwrap_or("");
        if !path.starts_with("/v1/messages") || path.contains("count_tokens") {
            continue;
        }
        let req_path = ent.path().with_file_name(name.replace(".json", ".request.json"));
        let Ok(body) = std::fs::read_to_string(&req_path).map(|t| serde_json::from_str::<Value>(&t).unwrap_or(Value::Null)) else { continue };
        if !body.get("messages").is_some_and(Value::is_array) {
            continue;
        }
        let key = meta.get("key").and_then(Value::as_str).unwrap_or("?").to_string();
        let ts = meta.get("ts").and_then(Value::as_str).unwrap_or("").to_string();
        groups.entry(key).or_default().push(Req { ts, body });
    }
    Ok(groups
        .into_iter()
        .map(|(k, mut v)| {
            v.sort_by(|a, b| a.ts.cmp(&b.ts));
            (k, v.into_iter().map(|r| (r.ts, r.body)).collect())
        })
        .collect())
}

/// `tool` is the definition of our tool, as a rewritten request carries it.
fn simulate(cfg: &Meta, tool: &Value, reqs: &[(String, Value)], lag: usize, state_tokens: usize) -> ConvReport {
    let mut rep = ConvReport::default();
    let mut ready: Vec<StateInfo> = Vec::new();
    let mut pending: Option<(usize, StateInfo)> = None;
    let mut in_use: Option<i64> = None;
    let mut next_id = 1;
    let mut prev: Option<Conversation> = None;
    for (r, (_, body)) in reqs.iter().enumerate() {
        let c = Conversation::from_body(body, cfg.chars_per_token);
        let msgs = body["messages"].as_array().map_or(&[][..], |v| v.as_slice());
        if let Some(p) = &prev {
            rep.prefix_pairs += 1;
            let k = p.n().saturating_sub(1);
            if c.n() >= k && c.chain[k] == p.chain[k] {
                rep.prefix_ok += 1;
            }
        }
        if let Some((at, _)) = &pending
            && *at <= r
            && let Some((_, s)) = pending.take()
        {
            ready.push(s);
        }
        let cur = in_use.and_then(|id| ready.iter().find(|s| s.id == id)).cloned();
        let sel = plan::select(cfg, &c, cur.as_ref(), &ready);
        let mut live = c.raw_live();
        if let Some(id) = sel.state {
            if sel.swapped && in_use != Some(id) {
                rep.swaps += 1;
            }
            in_use = Some(id);
            if let Some(s) = ready.iter_mut().find(|s| s.id == id) {
                let v = view::extract_verbatim(msgs, s.cut, cfg);
                let verbatim: usize = v.reminders.iter().map(|r| r.len()).sum::<usize>() + v.first_text.as_ref().map_or(0, String::len);
                let warm = *s.warm_tokens.get_or_insert(crate::canon::tokens(verbatim, cfg.chars_per_token) + state_tokens + 300);
                let body2 = view::build_body(body, s.cut, "WARM", tool, &|_, _| None);
                live = crate::canon::tokens(crate::canon::system_tools_chars(&body2), cfg.chars_per_token) + warm + c.span(s.cut, c.n());
                let problems = view::check_messages(body2["messages"].as_array().map_or(&[][..], |v| v.as_slice()));
                if !problems.is_empty() {
                    rep.problems += problems.len();
                    rep.first_problem.get_or_insert_with(|| format!("request {r}, cut {}: {}", s.cut, problems[0]));
                }
            }
            rep.meta_turns += 1;
        }
        if pending.is_none()
            && let Some(p) = plan::plan_job(cfg, &c, &ready)
        {
            match p.kind {
                Kind::P => rep.jobs_p += 1,
                Kind::I => rep.jobs_i += 1,
            }
            let s = StateInfo { id: next_id, kind: p.kind, cut: p.cut, cut_hash: c.chain[p.cut].clone(), p_since_rebuild: p.p_since_rebuild, tokens: state_tokens, warm_tokens: None };
            next_id += 1;
            pending = Some((r + lag, s));
        }
        rep.requests += 1;
        rep.messages = c.n();
        rep.raw_max = rep.raw_max.max(c.raw_live());
        rep.live_max = rep.live_max.max(live);
        rep.raw_sum += c.raw_live();
        rep.live_sum += live;
        prev = Some(c);
    }
    rep
}

const USAGE: &str = "usage: uncursed replay <captures-dir> [--config config.toml] [--lag N] [--state-tokens N] [--swap-at N] [--json]";

pub fn main(args: &[OsString]) -> ExitCode {
    let mut dir: Option<PathBuf> = None;
    let mut config: Option<PathBuf> = None;
    let (mut lag, mut state_tokens, mut swap_at, mut as_json) = (2usize, 2500usize, None::<usize>, false);
    let mut it = args.iter();
    while let Some(a) = it.next() {
        let mut num = |name: &str| -> Option<usize> {
            let v = it.next().and_then(|v| v.to_str()).and_then(|v| v.parse().ok());
            if v.is_none() {
                eprintln!("{name} needs a number");
            }
            v
        };
        match a.to_str().unwrap_or("") {
            "--config" => config = it.next().map(PathBuf::from),
            "--lag" => match num("--lag") {
                Some(v) => lag = v,
                None => return ExitCode::FAILURE,
            },
            "--state-tokens" => match num("--state-tokens") {
                Some(v) => state_tokens = v,
                None => return ExitCode::FAILURE,
            },
            "--swap-at" => match num("--swap-at") {
                Some(v) => swap_at = Some(v),
                None => return ExitCode::FAILURE,
            },
            "--json" => as_json = true,
            s if s.starts_with("--") => {
                eprintln!("unknown option {s}\n{USAGE}");
                return ExitCode::FAILURE;
            }
            _ => dir = Some(PathBuf::from(a)),
        }
    }
    let Some(dir) = dir else {
        eprintln!("{USAGE}");
        return ExitCode::FAILURE;
    };
    let mut cfg = match config.map(|p| Config::load(&p)).unwrap_or_else(|| Ok(Config::default())) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("config: {e}");
            return ExitCode::FAILURE;
        }
    };
    if let Some(s) = swap_at {
        cfg.meta.swap_at = s;
    }
    let groups = match load_captures(&dir) {
        Ok(g) => g,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::FAILURE;
        }
    };
    let mut total = ConvReport::default();
    let mut rows = Vec::new();
    // captured traffic knows no API key of cursed mode: the tool over a session's own log
    let tool = sandbox::tool_definition(cfg.tool.tool_name(), &cfg.tool, false);
    for (key, reqs) in &groups {
        let r = simulate(&cfg.meta, &tool, reqs, lag, state_tokens);
        total.requests += r.requests;
        total.raw_sum += r.raw_sum;
        total.live_sum += r.live_sum;
        total.raw_max = total.raw_max.max(r.raw_max);
        total.live_max = total.live_max.max(r.live_max);
        total.jobs_p += r.jobs_p;
        total.jobs_i += r.jobs_i;
        total.swaps += r.swaps;
        total.problems += r.problems;
        total.meta_turns += r.meta_turns;
        total.prefix_ok += r.prefix_ok;
        total.prefix_pairs += r.prefix_pairs;
        rows.push((key.clone(), r));
    }
    let saved = 1.0 - total.live_sum as f64 / total.raw_sum.max(1) as f64;
    if as_json {
        let convs: Vec<Value> = rows
            .iter()
            .map(|(k, r)| json!({"conv": k, "requests": r.requests, "messages": r.messages, "raw_max": r.raw_max, "live_max": r.live_max,
                "raw_sum": r.raw_sum, "live_sum": r.live_sum, "meta_turns": r.meta_turns, "jobs_p": r.jobs_p, "jobs_i": r.jobs_i,
                "swaps": r.swaps, "problems": r.problems, "first_problem": r.first_problem, "prefix_ok": r.prefix_ok, "prefix_pairs": r.prefix_pairs}))
            .collect();
        println!("{}", json!({"lag": lag, "state_tokens": state_tokens, "swap_at": cfg.meta.swap_at, "conversations": convs,
            "total": {"requests": total.requests, "raw_sum": total.raw_sum, "live_sum": total.live_sum, "saved": saved,
                "jobs_p": total.jobs_p, "jobs_i": total.jobs_i, "swaps": total.swaps, "problems": total.problems}}));
    } else {
        println!(
            "replay of {} conversations, {} requests (lag {lag} requests, state {state_tokens} tok, swap_at {}, fold_at {}, keep_tail {})\n",
            rows.len(),
            total.requests,
            cfg.meta.swap_at,
            cfg.meta.fold_at,
            cfg.meta.keep_tail
        );
        println!("{:<18} {:>5} {:>5} {:>9} {:>9} {:>9} {:>9} {:>5} {:>5} {:>5} {:>6} {:>8}", "conversation", "reqs", "msgs", "raw max", "live max", "raw avg", "live avg", "P", "I", "swaps", "probl", "prefix");
        for (k, r) in &rows {
            let n = r.requests.max(1);
            println!(
                "{:<18} {:>5} {:>5} {:>9} {:>9} {:>9} {:>9} {:>5} {:>5} {:>5} {:>6} {:>7.0}%",
                k,
                r.requests,
                r.messages,
                r.raw_max,
                r.live_max,
                r.raw_sum / n,
                r.live_sum / n,
                r.jobs_p,
                r.jobs_i,
                r.swaps,
                r.problems,
                100.0 * r.prefix_ok as f64 / r.prefix_pairs.max(1) as f64
            );
            if let Some(p) = &r.first_problem {
                println!("    first problem: {p}");
            }
        }
        println!(
            "\nprompt tokens over all requests: raw {} → meta {} ({:.0}% less); largest context: raw {} → meta {}",
            total.raw_sum, total.live_sum, saved * 100.0, total.raw_max, total.live_max
        );
    }
    if total.problems > 0 { ExitCode::FAILURE } else { ExitCode::SUCCESS }
}
