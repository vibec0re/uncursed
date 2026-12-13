//! Pure decisions, shared by the proxy and the offline replay: where to cut, when to start a compaction job, which
//! compaction the backend sees.

use serde_json::Value;

use crate::canon;
use crate::config::Meta;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// Update: edits to the previous state from the next slice of messages.
    P,
    /// Rebuild: a fresh state from an older rebuild (or nothing) plus all raw messages since.
    I,
}

impl Kind {
    pub fn as_str(self) -> &'static str {
        match self {
            Kind::P => "P",
            Kind::I => "I",
        }
    }
    pub fn parse(s: &str) -> Kind {
        if s == "I" { Kind::I } else { Kind::P }
    }
}

/// One request's messages, measured.
#[derive(Debug, Clone)]
pub struct Conversation {
    pub roles: Vec<String>,
    pub tok: Vec<usize>,
    /// prefix[k] = tokens of messages[0..k]
    pub prefix: Vec<usize>,
    pub chain: Vec<String>,
    pub sys_tools: usize,
}

impl Conversation {
    pub fn from_body(body: &Value, chars_per_token: f64) -> Conversation {
        let msgs: &[Value] = body.get("messages").and_then(Value::as_array).map_or(&[], |v| v.as_slice());
        let roles = msgs.iter().map(|m| canon::role(m).to_string()).collect();
        let tok: Vec<usize> = msgs.iter().map(|m| canon::tokens(canon::msg_chars(m), chars_per_token)).collect();
        let mut prefix = Vec::with_capacity(tok.len() + 1);
        prefix.push(0);
        for t in &tok {
            prefix.push(prefix.last().copied().unwrap_or(0) + t);
        }
        Conversation { roles, tok, prefix, chain: canon::chain(msgs), sys_tools: canon::tokens(canon::system_tools_chars(body), chars_per_token) }
    }

    pub fn n(&self) -> usize {
        self.roles.len()
    }

    pub fn span(&self, from: usize, to: usize) -> usize {
        self.prefix[to.min(self.n())] - self.prefix[from.min(to).min(self.n())]
    }

    /// What the backend would see without any rewriting.
    pub fn raw_live(&self) -> usize {
        self.sys_tools + self.span(0, self.n())
    }

    /// A compaction covering messages[0..cut] applies to this request: same prefix, and at least the last two
    /// messages stay verbatim (the very last one is the only one clients change between turns).
    pub fn matches(&self, cut: usize, cut_hash: &str) -> bool {
        cut >= 1 && cut + 2 <= self.n() && self.chain[cut] == cut_hash && self.roles[cut] == "assistant"
    }
}

/// A finished compaction, as far as decisions need it.
#[derive(Debug, Clone)]
pub struct StateInfo {
    pub id: i64,
    pub kind: Kind,
    pub cut: usize,
    pub cut_hash: String,
    pub p_since_rebuild: u32,
    /// Size of the state itself.
    pub tokens: usize,
    /// Size of the rendered warm block, once rendered.
    pub warm_tokens: Option<usize>,
}

/// Largest cut k in (from, n-2] that starts the tail with an assistant message, leaves at least `keep_tail`
/// verbatim, and keeps messages[from..k] within `max_span`.
pub fn choose_cut(c: &Conversation, from: usize, keep_tail: usize, max_span: usize) -> Option<usize> {
    let n = c.n();
    if n < 3 {
        return None;
    }
    let mut k = n - 2;
    while k > from {
        if c.roles[k] == "assistant" && k >= 1 && c.span(k, n) >= keep_tail && c.span(from, k) <= max_span {
            return Some(k);
        }
        k -= 1;
    }
    None
}

fn newest<'a>(c: &Conversation, ready: &'a [StateInfo], pred: impl Fn(&StateInfo) -> bool) -> Option<&'a StateInfo> {
    ready.iter().filter(|s| c.matches(s.cut, &s.cut_hash) && pred(s)).max_by_key(|s| (s.cut, s.id))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Selection {
    pub state: Option<i64>,
    pub swapped: bool,
}

/// Which compaction the backend sees this turn. The one in use stays until the live context passes `swap_at`
/// and a newer one is ready, so the backend's prefix cache keeps working between swaps.
pub fn select(cfg: &Meta, c: &Conversation, in_use: Option<&StateInfo>, ready: &[StateInfo]) -> Selection {
    let best = newest(c, ready, |_| true);
    match in_use.filter(|s| c.matches(s.cut, &s.cut_hash)) {
        Some(cur) => {
            let live = c.sys_tools + cur.warm_tokens.unwrap_or(cur.tokens) + c.span(cur.cut, c.n());
            match best {
                Some(b) if live > cfg.swap_at && b.cut > cur.cut => Selection { state: Some(b.id), swapped: true },
                _ => Selection { state: Some(cur.id), swapped: false },
            }
        }
        None if c.raw_live() > cfg.swap_at => match best {
            Some(b) => Selection { state: Some(b.id), swapped: true },
            None => Selection { state: None, swapped: false },
        },
        None => Selection { state: None, swapped: false },
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobPlan {
    pub kind: Kind,
    /// State the job starts from (P: the newest; I: an older rebuild, or none = from scratch).
    pub base: Option<i64>,
    /// First message of the raw input.
    pub input_from: usize,
    pub cut: usize,
    pub p_since_rebuild: u32,
}

/// The next background job for this conversation, if one is due.
pub fn plan_job(cfg: &Meta, c: &Conversation, ready: &[StateInfo]) -> Option<JobPlan> {
    if c.raw_live() < cfg.start_folding_at {
        return None;
    }
    let latest = newest(c, ready, |_| true);
    let from = latest.map_or(0, |s| s.cut);
    if c.span(from, c.n()) < cfg.fold_at {
        return None;
    }
    let want_rebuild = match latest {
        None => true,
        Some(l) => l.p_since_rebuild + 1 >= cfg.rebuild_every || l.tokens > cfg.state_max,
    };
    if want_rebuild {
        // rebuild from the newest older rebuild (or from scratch) when its raw input fits
        let base_i = newest(c, ready, |s| s.kind == Kind::I && s.cut <= from);
        let start = base_i.map_or(0, |b| b.cut);
        let budget = cfg.max_job_input.saturating_sub(c.span(start, from));
        if budget >= cfg.fold_at
            && let Some(cut) = choose_cut(c, from, cfg.keep_tail, budget)
        {
            return Some(JobPlan { kind: Kind::I, base: base_i.map(|b| b.id), input_from: start, cut, p_since_rebuild: 0 });
        }
        // too much raw history since then: rewrite from the newest state instead
        if let Some(l) = latest {
            let cut = choose_cut(c, from, cfg.keep_tail, cfg.max_job_input)?;
            return Some(JobPlan { kind: Kind::I, base: Some(l.id), input_from: from, cut, p_since_rebuild: 0 });
        }
    }
    // update; also the first chunks of a conversation first seen when it was already huge
    let cut = choose_cut(c, from, cfg.keep_tail, cfg.max_job_input)?;
    Some(JobPlan {
        kind: Kind::P,
        base: latest.map(|l| l.id),
        input_from: from,
        cut,
        p_since_rebuild: latest.map_or(0, |l| l.p_since_rebuild + 1),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// user, then (assistant, user) pairs, each message ~`size` tokens at 1 char per token
    fn conv(pairs: usize, size: usize) -> (Value, Conversation) {
        let text = "x".repeat(size.saturating_sub(12));
        let mut msgs = vec![json!({"role": "user", "content": text})];
        for _ in 0..pairs {
            msgs.push(json!({"role": "assistant", "content": text}));
            msgs.push(json!({"role": "user", "content": text}));
        }
        let body = json!({"messages": msgs});
        let c = Conversation::from_body(&body, 1.0);
        (body, c)
    }

    fn cfg() -> Meta {
        Meta { start_folding_at: 2_000, swap_at: 4_000, fold_at: 1_000, keep_tail: 300, max_job_input: 5_000, rebuild_every: 3, ..Meta::default() }
    }

    fn state(c: &Conversation, id: i64, kind: Kind, cut: usize, p: u32) -> StateInfo {
        StateInfo { id, kind, cut, cut_hash: c.chain[cut].clone(), p_since_rebuild: p, tokens: 200, warm_tokens: Some(300) }
    }

    #[test]
    fn cut_starts_tail_with_assistant_and_keeps_tail() {
        let (_, c) = conv(10, 100); // 21 messages
        let k = choose_cut(&c, 0, 300, 100_000).unwrap();
        assert_eq!(c.roles[k], "assistant");
        assert!(c.span(k, c.n()) >= 300);
        assert!(k <= c.n() - 2);
        // a span limit moves the cut back
        let k2 = choose_cut(&c, 0, 0, 500).unwrap();
        assert!(c.span(0, k2) <= 500);
        assert!(k2 < k);
    }

    #[test]
    fn no_job_below_thresholds() {
        let (_, c) = conv(5, 100);
        assert_eq!(plan_job(&cfg(), &c, &[]), None);
    }

    #[test]
    fn first_job_is_rebuild_from_scratch() {
        let (_, c) = conv(15, 100); // ~3100 tokens
        let p = plan_job(&cfg(), &c, &[]).unwrap();
        assert_eq!(p.kind, Kind::I);
        assert_eq!(p.base, None);
        assert_eq!(p.input_from, 0);
    }

    #[test]
    fn updates_then_rebuild() {
        let (_, c) = conv(40, 100);
        let s1 = state(&c, 1, Kind::I, 11, 0);
        let p = plan_job(&cfg(), &c, std::slice::from_ref(&s1)).unwrap();
        assert_eq!((p.kind, p.base, p.input_from, p.p_since_rebuild), (Kind::P, Some(1), 11, 1));
        let s2 = state(&c, 2, Kind::P, 31, 2);
        let p = plan_job(&cfg(), &c, &[s1, s2]).unwrap();
        assert_eq!(p.kind, Kind::I);
        assert_eq!(p.base, Some(1)); // from the older rebuild + raw since its cut
        assert_eq!(p.input_from, 11);
        assert!(p.cut > 31, "and on past the newest state's cut: {}", p.cut);
    }

    #[test]
    fn select_keeps_state_until_swap_needed() {
        let (_, c) = conv(40, 100); // ~8100 raw
        let s1 = state(&c, 1, Kind::I, 61, 0);
        let s2 = state(&c, 2, Kind::P, 71, 1);
        let mut cfg = cfg();
        // first activation picks the newest
        assert_eq!(select(&cfg, &c, None, &[s1.clone(), s2.clone()]), Selection { state: Some(2), swapped: true });
        // in use and small enough: stays
        cfg.swap_at = 10_000;
        assert_eq!(select(&cfg, &c, Some(&s1), &[s1.clone(), s2.clone()]), Selection { state: Some(1), swapped: false });
        // too big: swaps to newer
        cfg.swap_at = 1_000;
        assert_eq!(select(&cfg, &c, Some(&s1), &[s1.clone(), s2.clone()]), Selection { state: Some(2), swapped: true });
    }

    #[test]
    fn rewound_conversation_falls_back() {
        let (_, c) = conv(40, 100);
        let mut s = state(&c, 1, Kind::I, 61, 0);
        s.cut_hash = "other-branch".into();
        assert_eq!(select(&cfg(), &c, Some(&s), std::slice::from_ref(&s)).state, None);
    }
}
