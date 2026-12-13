//! The backend's view: `[system + tools + the log tool][user: warm block][raw tail]`. In cursed mode a session of an
//! API key has the log tool from its first request: before any compaction its view is `[system + note + tools + the
//! log tool][every message]`, and after it the one above with the note at the end of the system prompt.

use serde_json::{Value, json};

use crate::canon;
use crate::config::{Meta, ToolKind};

/// Verbatim material lifted out of the folded part by code (never summarised).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Verbatim {
    /// `<system-reminder>` blocks of the first user message and the text of inline `role: system` messages,
    /// deduplicated, in order of first appearance.
    pub reminders: Vec<String>,
    /// The first user message without its reminders, when it is small (often just "hi").
    pub first_text: Option<String>,
    /// Reminders that did not fit `reminders_max`.
    pub dropped: usize,
}

pub fn extract_verbatim(msgs: &[Value], cut: usize, cfg: &Meta) -> Verbatim {
    let mut found: Vec<String> = Vec::new();
    let mut first_parts = Vec::new();
    if let Some(first) = msgs.first().filter(|m| canon::role(m) == "user") {
        for b in canon::blocks(first) {
            if b.get("type").and_then(Value::as_str) != Some("text") {
                continue;
            }
            let t = b.get("text").and_then(Value::as_str).unwrap_or("");
            if canon::is_reminder(t) {
                found.push(t.trim().to_string());
            } else if !t.trim().is_empty() {
                first_parts.push(t.trim().to_string());
            }
        }
    }
    for m in msgs.iter().take(cut) {
        if canon::role(m) == "system" {
            let t = canon::system_message_text(m);
            let t = t.trim();
            if t.is_empty() {
                continue;
            }
            found.push(if canon::is_reminder(t) { t.to_string() } else { format!("<system-reminder>\n{t}\n</system-reminder>") });
        }
    }
    let mut out = Verbatim::default();
    let mut used = 0;
    for r in found {
        if out.reminders.contains(&r) {
            continue;
        }
        let t = canon::tokens(r.len(), cfg.chars_per_token);
        if used + t > cfg.reminders_max {
            out.dropped += 1;
            continue;
        }
        used += t;
        out.reminders.push(r);
    }
    let first = first_parts.join("\n\n");
    if !first.is_empty() && canon::tokens(first.len(), cfg.chars_per_token) <= cfg.first_message_verbatim_max {
        out.first_text = Some(first);
    }
    out
}

/// What the warm block's first block (and the note of a session of a key) says of the tool: its name as this request
/// has it, and what its kind does.
fn tool_sentence(tool: &str, kind: ToolKind) -> String {
    let does = match kind {
        ToolKind::Shell => "gives you a shell",
        ToolKind::Python => "runs Python code",
    };
    format!("the `{tool}` tool {does} in the directory that holds it.")
}

/// Does this warm block tell the model of this tool? A frozen block is used again only while it does
/// (`App::ensure_warm`). Only the first block is looked at: the state below it may quote anything.
pub fn warm_names_tool(warm: &str, tool: &str, kind: ToolKind) -> bool {
    warm.split("\n</context-compaction>").next().is_some_and(|first| first.contains(&tool_sentence(tool, kind)))
}

/// The single user message that replaces messages[0..cut]. Its first block states facts and gives no advice: where
/// the log is, what the tool `tool` is, and with `line` the line of log.md above which everything is out of view.
/// Whether to look there is the model's call.
pub fn render_warm(cut: usize, tool: &str, kind: ToolKind, line: Option<u64>, v: &Verbatim, state_md: &str) -> String {
    let names_tool = tool_sentence(tool, kind);
    let line = line.map_or_else(String::new, |l| format!(" What stands above line {l} of log.md is out of your view."));
    let mut s = format!(
        "<context-compaction>\nThis conversation is longer than what you see. Messages #0–#{last} were moved out of your context by the \
serving system and replaced by this message: verbatim system reminders and a compacted state of the work so far. The messages after \
this one are verbatim, starting at #{cut}. Every message of the conversation is in log.md, and {names_tool}{line} The compacted \
state is a summary and can be incomplete or outdated (later messages may have changed a fact). Continue the work seamlessly; do not \
mention this mechanism unless asked.\n</context-compaction>\n\n",
        last = cut.saturating_sub(1)
    );
    for r in &v.reminders {
        s.push_str(r);
        s.push_str("\n\n");
    }
    if let Some(f) = &v.first_text {
        s.push_str(&format!("<original-request>\n{f}\n</original-request>\n\n"));
    }
    s.push_str(&format!("<compacted-state>\n{}\n</compacted-state>", state_md.trim()));
    s
}

/// The note of a session of an API key (cursed mode), at the end of the system prompt of each of its rewritten
/// requests: the log it reads holds the other sessions of the key too, and its headers end with the name of their
/// conversation; this one's is `conv`. It states where the log is and what the tool does, and it does not say to
/// look. It is the same in every request of the session (the backend's prefix cache holds), as long as the tool's
/// name and kind are.
pub fn log_note(tool: &str, kind: ToolKind, conv: &str) -> String {
    format!(
        "<conversation-log>\nEvery message of this conversation and of the other conversations made with the same API key is in log.md, and {} A header line there ends with the name of its conversation; this one is {conv}.\n</conversation-log>",
        tool_sentence(tool, kind)
    )
}

/// Puts a note at the end of a body's system prompt: a string gets an empty line and the note, a list of blocks gets
/// one text block more, and a body without a system prompt gets the note as its system prompt.
pub fn add_system_note(body: &mut Value, note: &str) {
    match body.get_mut("system") {
        Some(Value::String(s)) => {
            s.push_str("\n\n");
            s.push_str(note);
        }
        Some(Value::Array(blocks)) => blocks.push(json!({"type": "text", "text": note})),
        _ => body["system"] = Value::String(note.to_string()),
    }
}

/// The note that follows the warm block when messages #from..#g are neither compacted nor in view (App's emergency
/// trim). `covered`: there is a compacted state above the note. `lines`: where message #from and message #g start
/// in log.md, when both are known.
pub fn gap_note(from: usize, g: usize, tokens: usize, covered: bool, lines: Option<(u64, u64)>) -> String {
    let what = if covered { "the compacted state above" } else { "any compaction yet" };
    let lines = lines.map_or_else(String::new, |(a, b)| format!(": message #{from} starts at line {a} and message #{g} at line {b}"));
    format!(
        "<compaction-gap>\nMessages #{from}–#{last} (about {tokens} tokens) are not covered by {what}, and they are not in your context: \
compaction is behind. The verbatim messages start at #{g}. The left-out messages are in log.md{lines}.\n</compaction-gap>",
        last = g.saturating_sub(1)
    )
}

/// The configured tool name, or a variant that does not collide with one of the client's tools.
pub fn tool_name_for(body: &Value, configured: &str) -> String {
    let taken = |n: &str| body.get("tools").and_then(Value::as_array).is_some_and(|ts| ts.iter().any(|t| t.get("name").and_then(Value::as_str) == Some(n)));
    let mut name = configured.to_string();
    while taken(&name) {
        name.push_str("_meta");
    }
    name
}

/// What the backend saw for one client assistant message whose turn had calls of our tool.
#[derive(Debug, Clone, PartialEq)]
pub struct Expansion {
    /// Replaces the client's message: assistant rounds and the hidden tool results between them.
    pub thor: Vec<Value>,
    /// Results of our tool in the last round (it also called client tools): go next to the client's tool results.
    pub extras: Vec<Value>,
}

fn with_extras(m: &Value, extras: &[Value]) -> Value {
    let mut b = canon::blocks(m);
    let pos = b.iter().rposition(|x| x.get("type").and_then(Value::as_str) == Some("tool_result")).map_or(0, |p| p + 1);
    for (i, e) in extras.iter().enumerate() {
        b.insert(pos + i, e.clone());
    }
    let mut out = m.clone();
    out["content"] = Value::Array(b);
    out
}

/// What each of messages[from..] becomes in the request: the message itself, or what the backend saw in its place
/// when the turn had hidden rounds. `expand` looks that up. It gets the position of the assistant message in the
/// request and the message: a turn's record is found by its place in the conversation and by what the client saw.
fn expand_each(msgs: &[Value], from: usize, expand: &dyn Fn(usize, &Value) -> Option<Expansion>) -> Vec<Vec<Value>> {
    let mut out = Vec::new();
    let mut extras: Vec<Value> = Vec::new();
    for (i, m) in msgs.iter().enumerate().skip(from) {
        let r = canon::role(m);
        if !extras.is_empty() && r == "user" {
            out.push(vec![with_extras(m, &extras)]);
            extras.clear();
            continue;
        }
        if r == "assistant" {
            extras.clear();
            if let Some(e) = expand(i, m) {
                out.push(e.thor);
                extras = e.extras;
                continue;
            }
        }
        out.push(vec![m.clone()]);
    }
    out
}

/// The tail messages[from..] with earlier hidden rounds put back where the backend saw them.
pub fn expand_tail(msgs: &[Value], from: usize, expand: &dyn Fn(usize, &Value) -> Option<Expansion>) -> Vec<Value> {
    expand_each(msgs, from, expand).into_iter().flatten().collect()
}

/// The size of every tail that starts at or after `from`, as it is sent: `sizes[k - from]` is what `tail_tokens`
/// gives for a body that is cut at k. It holds for a cut at an assistant message, and every cut is one: the results
/// that ride with a user message belong to the reply before it.
pub fn tail_sizes(msgs: &[Value], from: usize, expand: &dyn Fn(usize, &Value) -> Option<Expansion>, chars_per_token: f64) -> Vec<usize> {
    let each = expand_each(msgs, from, expand);
    let mut sizes = vec![0; each.len() + 1];
    for (i, sent) in each.iter().enumerate().rev() {
        sizes[i] = sizes[i + 1] + sent.iter().map(|m| canon::tokens(canon::msg_chars(m), chars_per_token)).sum::<usize>();
    }
    sizes
}

/// The size of a rewritten body's tail, in estimated tokens: the messages after the warm block, as they are sent.
/// That is more than the client's own messages when an earlier turn had hidden rounds (`expand_tail`).
pub fn tail_tokens(body: &Value, chars_per_token: f64) -> usize {
    let msgs: &[Value] = body.get("messages").and_then(Value::as_array).map_or(&[], |v| v.as_slice());
    msgs.iter().skip(1).map(|m| canon::tokens(canon::msg_chars(m), chars_per_token)).sum()
}

/// The size of a whole body as it is sent, in estimated tokens: system prompt, tools and every message. What the
/// backend sees of a body that has no warm block (`build_whole_body`).
pub fn body_tokens(body: &Value, chars_per_token: f64) -> usize {
    let msgs: &[Value] = body.get("messages").and_then(Value::as_array).map_or(&[], |v| v.as_slice());
    canon::tokens(canon::system_tools_chars(body), chars_per_token) + msgs.iter().map(|m| canon::tokens(canon::msg_chars(m), chars_per_token)).sum::<usize>()
}

/// The rewritten request body.
pub fn build_body(original: &Value, cut: usize, warm: &str, tool: &Value, expand: &dyn Fn(usize, &Value) -> Option<Expansion>) -> Value {
    let msgs: &[Value] = original.get("messages").and_then(Value::as_array).map_or(&[], |v| v.as_slice());
    let mut out = vec![json!({"role": "user", "content": [{"type": "text", "text": warm}]})];
    out.extend(expand_tail(msgs, cut, expand));
    with_messages_and_tool(original, out, tool)
}

/// The body of a session of an API key that has no compacted state (cursed mode): every message of the client, with
/// the hidden rounds of earlier turns put back from #0 on, and our tool after the client's. Nothing is cut.
pub fn build_whole_body(original: &Value, tool: &Value, expand: &dyn Fn(usize, &Value) -> Option<Expansion>) -> Value {
    let msgs: &[Value] = original.get("messages").and_then(Value::as_array).map_or(&[], |v| v.as_slice());
    with_messages_and_tool(original, expand_tail(msgs, 0, expand), tool)
}

/// The client's body with these messages, and our tool after the client's tools.
fn with_messages_and_tool(original: &Value, messages: Vec<Value>, tool: &Value) -> Value {
    let mut body = original.clone();
    body["messages"] = Value::Array(messages);
    match body.get_mut("tools").and_then(Value::as_array_mut) {
        Some(ts) => ts.push(tool.clone()),
        None => body["tools"] = json!([tool]),
    }
    body
}

/// Structural problems of a rewritten message list (used by tests and the replay): roles must alternate between
/// user and assistant (system messages aside), and every tool_result must answer a tool_use of the assistant
/// message right before it.
pub fn check_messages(msgs: &[Value]) -> Vec<String> {
    let mut problems = Vec::new();
    let mut prev_role = "";
    let mut prev_tool_ids: Vec<String> = Vec::new();
    for (i, m) in msgs.iter().enumerate() {
        let r = canon::role(m);
        if r == "system" {
            continue;
        }
        if r == prev_role && r == "assistant" {
            problems.push(format!("#{i}: two assistant messages in a row"));
        }
        if r == "user" {
            for b in canon::blocks(m) {
                if b.get("type").and_then(Value::as_str) == Some("tool_result") {
                    let id = b.get("tool_use_id").and_then(Value::as_str).unwrap_or("");
                    if !prev_tool_ids.iter().any(|x| x == id) {
                        problems.push(format!("#{i}: tool_result {id} without its tool_use"));
                    }
                }
            }
            prev_tool_ids.clear();
        } else if r == "assistant" {
            prev_tool_ids = canon::blocks(m)
                .iter()
                .filter(|b| b.get("type").and_then(Value::as_str) == Some("tool_use"))
                .filter_map(|b| b.get("id").and_then(Value::as_str).map(String::from))
                .collect();
        }
        prev_role = r;
    }
    if msgs.first().map(canon::role) != Some("user") {
        problems.push("first message is not a user message".into());
    }
    problems
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ToolCfg;
    use crate::sandbox::tool_definition;

    fn tu(id: &str) -> Value {
        json!({"type": "tool_use", "id": id, "name": "Bash", "input": {"command": "ls"}})
    }
    fn tr(id: &str) -> Value {
        json!({"type": "tool_result", "tool_use_id": id, "content": "ok"})
    }

    #[test]
    fn reminders_and_small_first_message() {
        let msgs = vec![
            json!({"role": "user", "content": [
                {"type": "text", "text": "<system-reminder>\nCLAUDE.md says hi\n</system-reminder>"},
                {"type": "text", "text": "hi"}]}),
            json!({"role": "system", "content": "Concise output style is active."}),
            json!({"role": "assistant", "content": "hej"}),
            json!({"role": "system", "content": [{"type": "text", "text": "Concise output style is active."}]}),
            json!({"role": "user", "content": "go"}),
        ];
        let v = extract_verbatim(&msgs, 4, &Meta::default());
        assert_eq!(v.reminders.len(), 2);
        assert!(v.reminders[1].starts_with("<system-reminder>\nConcise"));
        assert_eq!(v.first_text.as_deref(), Some("hi"));
    }

    #[test]
    fn big_first_message_is_not_verbatim() {
        let msgs = vec![json!({"role": "user", "content": "x".repeat(20_000)})];
        assert_eq!(extract_verbatim(&msgs, 0, &Meta::default()).first_text, None);
    }

    #[test]
    fn body_rewrite_and_expansion() {
        let msgs = vec![
            json!({"role": "user", "content": "hi"}),
            json!({"role": "assistant", "content": [tu("a")]}),
            json!({"role": "user", "content": [tr("a")]}),
            json!({"role": "assistant", "content": [{"type": "text", "text": "checking"}, tu("b")]}),
            json!({"role": "user", "content": [tr("b"), {"type": "text", "text": "<system-reminder>x</system-reminder>"}]}),
        ];
        let original = json!({"model": "m", "system": "s", "tools": [{"name": "Bash"}], "messages": msgs});
        let hidden = json!({"role": "assistant", "content": [{"type": "text", "text": "checking"}, tu("b"), tu("m1")]});
        let visible = original["messages"][3].clone(); // what the client received and sends back
        let expand = |i: usize, m: &Value| {
            (i == 3 && canon::fingerprint(m) == canon::fingerprint(&visible)).then(|| Expansion { thor: vec![hidden.clone()], extras: vec![tr("m1")] })
        };
        let body = build_body(&original, 3, "WARM", &tool_definition("log_shell", &ToolCfg::default(), false), &expand);
        let out = body["messages"].as_array().unwrap();
        assert_eq!(out.len(), 3);
        // the tail is measured as it is sent: with the hidden call and its result, which the client's messages lack
        let size = |m: &Value| canon::tokens(canon::msg_chars(m), 3.0);
        assert_eq!(tail_tokens(&body, 3.0), size(&out[1]) + size(&out[2]));
        assert!(tail_tokens(&body, 3.0) > size(&msgs[3]) + size(&msgs[4]));
        assert_eq!(tail_tokens(&build_body(&original, 3, "WARM", &json!({}), &|_, _| None), 3.0), size(&msgs[3]) + size(&msgs[4]), "no hidden round: the client's messages");
        // the same sizes for every cut at once: the emergency trim picks its cut by them
        let sizes = tail_sizes(&msgs, 1, &expand, 3.0);
        assert_eq!(sizes.len(), 5, "one for each cut from #1 to the end");
        assert_eq!((sizes[2], sizes[4]), (tail_tokens(&body, 3.0), 0), "the cut at #3 and the empty tail");
        assert_eq!(sizes[0], tail_tokens(&build_body(&original, 1, "WARM", &json!({}), &expand), 3.0), "the cut at #1");
        assert_eq!(tail_sizes(&msgs, 1, &|_, _| None, 3.0)[0], (1..5).map(|k| size(&msgs[k])).sum::<usize>(), "no hidden round: the client's messages");
        assert_eq!(out[0]["content"][0]["text"], "WARM");
        assert_eq!(out[1], hidden);
        // our tool's result right after the client's tool results, before the trailing text
        let c = out[2]["content"].as_array().unwrap();
        assert_eq!(c[0]["tool_use_id"], "b");
        assert_eq!(c[1]["tool_use_id"], "m1");
        assert_eq!(c[2]["type"], "text");
        // our tool comes last, after the client's
        let tools = body["tools"].as_array().unwrap();
        assert_eq!((tools.len(), &tools[0]["name"], &tools[1]["name"]), (2, &json!("Bash"), &json!("log_shell")));
        assert_eq!(tools[1], tool_definition("log_shell", &ToolCfg::default(), false));
        assert!(check_messages(out).is_empty(), "{:?}", check_messages(out));
    }

    /// The lookup gets the position of each assistant message in the request, wherever the tail starts: a turn's
    /// record is kept under its place, and two turns can look the same to the client.
    #[test]
    fn the_lookup_gets_the_position_of_each_assistant_message() {
        let yes = json!({"role": "assistant", "content": "Yes."});
        let msgs = vec![
            json!({"role": "user", "content": "one?"}),
            yes.clone(),
            json!({"role": "user", "content": "two?"}),
            yes.clone(),
            json!({"role": "user", "content": "three?"}),
            json!({"role": "assistant", "content": "No."}),
            json!({"role": "user", "content": "thanks"}),
        ];
        let asked = std::cell::RefCell::new(Vec::new());
        let none = |i: usize, m: &Value| {
            asked.borrow_mut().push((i, m.clone()));
            None
        };
        let positions = || asked.take().into_iter().map(|(i, m)| (i, m["content"].as_str().unwrap().to_string())).collect::<Vec<_>>();
        let at = |i: usize, text: &str| (i, text.to_string());
        assert_eq!(expand_tail(&msgs, 0, &none), msgs);
        assert_eq!(positions(), [at(1, "Yes."), at(3, "Yes."), at(5, "No.")], "every assistant message, and no other");
        // a tail that starts in the middle of the request: the positions are still the ones in the request
        assert_eq!(expand_tail(&msgs, 3, &none), msgs[3..]);
        assert_eq!(positions(), [at(3, "Yes."), at(5, "No.")]);
        assert_eq!(expand_tail(&msgs, 4, &none), msgs[4..]);
        assert_eq!(positions(), [at(5, "No.")]);
        assert_eq!(tail_sizes(&msgs, 2, &none, 3.0).len(), 6);
        assert_eq!(positions(), [at(3, "Yes."), at(5, "No.")]);
        let body = build_body(&json!({"messages": msgs}), 3, "WARM", &json!({}), &none);
        assert_eq!(body["messages"].as_array().unwrap()[1..], msgs[3..]);
        assert_eq!(positions(), [at(3, "Yes."), at(5, "No.")]);
        assert!(expand_tail(&msgs, 7, &none).is_empty() && positions().is_empty());

        // the two "Yes." are the same message: only the position tells which turn's hidden round goes where
        let round = |turn: &str| vec![json!({"role": "assistant", "content": [tu(turn)]}), json!({"role": "user", "content": [tr(turn)]}), yes.clone()];
        let by_place = |i: usize, _: &Value| match i {
            1 => Some(Expansion { thor: round("first"), extras: vec![] }),
            3 => Some(Expansion { thor: round("second"), extras: vec![] }),
            _ => None,
        };
        let want = |from: usize| {
            let mut out = Vec::new();
            for (i, m) in msgs.iter().enumerate().skip(from) {
                match i {
                    1 => out.extend(round("first")),
                    3 => out.extend(round("second")),
                    _ => out.push(m.clone()),
                }
            }
            out
        };
        assert_eq!(expand_tail(&msgs, 0, &by_place), want(0));
        assert_eq!(expand_tail(&msgs, 3, &by_place), want(3), "the second turn's round, not the first one's");
        assert!(check_messages(&expand_tail(&msgs, 0, &by_place)).is_empty());
    }

    #[test]
    fn checker_finds_orphans() {
        let msgs = vec![json!({"role": "user", "content": "w"}), json!({"role": "user", "content": [tr("zz")]})];
        assert!(!check_messages(&msgs).is_empty());
    }

    #[test]
    fn tool_name_collision() {
        let body = json!({"tools": [{"name": "log_shell"}]});
        assert_eq!(tool_name_for(&body, "log_shell"), "log_shell_meta");
        assert_eq!(tool_name_for(&body, "log_python"), "log_python");
        assert_eq!(tool_name_for(&json!({"tools": [{"name": "log_shell"}, {"name": "log_shell_meta"}]}), "log_shell"), "log_shell_meta_meta");
        assert_eq!(tool_name_for(&json!({}), "log_shell"), "log_shell");
    }

    /// The first block as the step that built it spells it out: one line between the two tags.
    fn first_block(last: usize, cut: usize, tool_does: &str, line: &str) -> String {
        format!(
            "<context-compaction>\nThis conversation is longer than what you see. Messages #0–#{last} were moved out of your context by the serving system and replaced by this message: verbatim system reminders and a compacted state of the work so far. The messages after this one are verbatim, starting at #{cut}. Every message of the conversation is in log.md, and the {tool_does} in the directory that holds it.{line} The compacted state is a summary and can be incomplete or outdated (later messages may have changed a fact). Continue the work seamlessly; do not mention this mechanism unless asked.\n</context-compaction>"
        )
    }

    #[test]
    fn the_warm_block_states_where_the_log_is() {
        let none = Verbatim::default();
        // the shell, with the line above which everything is out of view
        let warm = render_warm(40, "log_shell", ToolKind::Shell, Some(1234), &none, "STATE\n");
        let line = " What stands above line 1234 of log.md is out of your view.";
        assert_eq!(warm, format!("{}\n\n<compacted-state>\nSTATE\n</compacted-state>", first_block(39, 40, "`log_shell` tool gives you a shell", line)));
        // a message whose append failed has no line: the sentence is left out
        let warm = render_warm(40, "log_shell", ToolKind::Shell, None, &none, "STATE");
        assert_eq!(warm, format!("{}\n\n<compacted-state>\nSTATE\n</compacted-state>", first_block(39, 40, "`log_shell` tool gives you a shell", "")));
        // the Python kind, and a name that a collision changed
        let warm = render_warm(2, "log_python_meta", ToolKind::Python, Some(7), &none, "STATE");
        let line = " What stands above line 7 of log.md is out of your view.";
        assert_eq!(warm, format!("{}\n\n<compacted-state>\nSTATE\n</compacted-state>", first_block(1, 2, "`log_python_meta` tool runs Python code", line)));
        let warm = render_warm(2, "log_python", ToolKind::Python, None, &none, "STATE");
        assert_eq!(warm, format!("{}\n\n<compacted-state>\nSTATE\n</compacted-state>", first_block(1, 2, "`log_python` tool runs Python code", "")));

        // the blocks after it, in their order: reminders, the first request, the state. Nothing follows the state
        let v = Verbatim { reminders: vec!["<system-reminder>\none\n</system-reminder>".into(), "<system-reminder>\ntwo\n</system-reminder>".into()], first_text: Some("hi".into()), dropped: 0 };
        let warm = render_warm(40, "log_shell", ToolKind::Shell, None, &v, "STATE");
        assert_eq!(
            warm,
            format!(
                "{}\n\n<system-reminder>\none\n</system-reminder>\n\n<system-reminder>\ntwo\n</system-reminder>\n\n<original-request>\nhi\n</original-request>\n\n<compacted-state>\nSTATE\n</compacted-state>",
                first_block(39, 40, "`log_shell` tool gives you a shell", "")
            )
        );

        // a block names one tool: its name and its kind. What the state quotes does not count
        let quoted = "the `log_python` tool runs Python code in the directory that holds it.";
        let warm = render_warm(40, "log_shell", ToolKind::Shell, Some(1234), &none, quoted);
        assert!(warm_names_tool(&warm, "log_shell", ToolKind::Shell));
        for (tool, kind) in [("log_shell_meta", ToolKind::Shell), ("log_shell", ToolKind::Python), ("log_python", ToolKind::Python), ("log", ToolKind::Shell)] {
            assert!(!warm_names_tool(&warm, tool, kind), "{tool} {kind:?}");
        }
        assert!(!warm_names_tool("<context-compaction>\nlook it up with `memory`\n</context-compaction>\n\n<memory-index>\n</memory-index>", "log_shell", ToolKind::Shell), "a block of an earlier build");

        // the first block is one line, and it tells the model nothing about how or when to look
        for kind in [ToolKind::Shell, ToolKind::Python] {
            let warm = render_warm(40, "log_shell", kind, Some(1234), &none, "STATE");
            assert_eq!(warm.split("\n</context-compaction>").next().unwrap().lines().count(), 2, "the tag and one line");
            for word in ["look it up", "before answering", "before redoing", "Nothing is lost", "index", "query", "turns", "topic", "page", "id="] {
                assert!(!warm.contains(word), "{word}: {warm}");
            }
        }
    }

    /// A small warm block, whole and written out without a helper: the first block, one reminder, the first
    /// request and the state, in that order, and nothing after the state.
    #[test]
    fn the_whole_warm_block() {
        let v = Verbatim { reminders: vec!["<system-reminder>\nCLAUDE.md: always say hej\n</system-reminder>".into()], first_text: Some("hi".into()), dropped: 0 };
        let state = crate::compactor::State { task: "fix the pool".into(), facts: vec!["the bug is in src/pool.rs".into()], plan: vec!["run the tests".into()], now: "editing".into(), ..Default::default() };
        assert_eq!(
            render_warm(12, "log_shell", ToolKind::Shell, Some(57), &v, &state.render_md()),
            "<context-compaction>\n\
This conversation is longer than what you see. Messages #0–#11 were moved out of your context by the serving system and replaced by this message: verbatim system reminders and a compacted state of the work so far. The messages after this one are verbatim, starting at #12. Every message of the conversation is in log.md, and the `log_shell` tool gives you a shell in the directory that holds it. What stands above line 57 of log.md is out of your view. The compacted state is a summary and can be incomplete or outdated (later messages may have changed a fact). Continue the work seamlessly; do not mention this mechanism unless asked.\n\
</context-compaction>\n\
\n\
<system-reminder>\n\
CLAUDE.md: always say hej\n\
</system-reminder>\n\
\n\
<original-request>\n\
hi\n\
</original-request>\n\
\n\
<compacted-state>\n\
## Task\n\
fix the pool\n\
\n\
## Verified facts\n\
- the bug is in src/pool.rs\n\
\n\
## Plan / next steps\n\
1. run the tests\n\
\n\
## Where things stood\n\
editing\n\
</compacted-state>"
        );
    }

    #[test]
    fn the_gap_note() {
        // with a compacted state above it, and both lines known
        assert_eq!(
            gap_note(40, 90, 5120, true, Some((1234, 2345))),
            "<compaction-gap>\nMessages #40–#89 (about 5120 tokens) are not covered by the compacted state above, and they are not in your context: compaction is behind. The verbatim messages start at #90. The left-out messages are in log.md: message #40 starts at line 1234 and message #90 at line 2345.\n</compaction-gap>"
        );
        // no compaction yet, and no lines
        assert_eq!(
            gap_note(0, 12, 800, false, None),
            "<compaction-gap>\nMessages #0–#11 (about 800 tokens) are not covered by any compaction yet, and they are not in your context: compaction is behind. The verbatim messages start at #12. The left-out messages are in log.md.\n</compaction-gap>"
        );
        assert!(gap_note(40, 90, 5120, true, None).ends_with("The left-out messages are in log.md.\n</compaction-gap>"));
        assert!(gap_note(0, 12, 800, false, Some((1, 37))).ends_with("The left-out messages are in log.md: message #0 starts at line 1 and message #12 at line 37.\n</compaction-gap>"));
    }

    /// The note of a session of a key, word for word: where the log is, what the tool does, and the session's name.
    #[test]
    fn the_note_of_a_session_of_a_key() {
        assert_eq!(
            log_note("log_shell", ToolKind::Shell, "h0123456789abcdef"),
            "<conversation-log>\nEvery message of this conversation and of the other conversations made with the same API key is in log.md, and the `log_shell` tool gives you a shell in the directory that holds it. A header line there ends with the name of its conversation; this one is h0123456789abcdef.\n</conversation-log>"
        );
        let python = log_note("log_python_meta", ToolKind::Python, "c42");
        assert!(python.contains(", and the `log_python_meta` tool runs Python code in the directory that holds it. A header line ") && python.contains("this one is c42.\n</conversation-log>"), "{python}");
        // it tells the model nothing about how or when to look
        for word in ["look it up", "before answering", "search", "always", "should"] {
            assert!(!log_note("log_shell", ToolKind::Shell, "c").contains(word), "{word}");
        }
    }

    /// The note goes at the end of the system prompt, whatever form the prompt has.
    #[test]
    fn the_note_goes_at_the_end_of_the_system_prompt() {
        let note = "<conversation-log>\nN\n</conversation-log>";
        let mut body = json!({"system": "you are a test", "messages": []});
        add_system_note(&mut body, note);
        assert_eq!(body["system"], format!("you are a test\n\n{note}"));
        let blocks = json!([{"type": "text", "text": "one"}, {"type": "text", "text": "two", "cache_control": {"type": "ephemeral"}}]);
        let mut body = json!({"system": blocks, "messages": []});
        add_system_note(&mut body, note);
        assert_eq!(body["system"], json!([{"type": "text", "text": "one"}, {"type": "text", "text": "two", "cache_control": {"type": "ephemeral"}}, {"type": "text", "text": note}]));
        let mut body = json!({"model": "m", "messages": []});
        add_system_note(&mut body, note);
        assert_eq!(body, json!({"model": "m", "messages": [], "system": note}));
        // what the size of a request counts
        assert_eq!(canon::system_tools_chars(&body), note.len());
    }

    /// Without a compacted state a session of a key gets every message, with the hidden rounds of earlier turns put
    /// back from #0 on, and our tool after the client's.
    #[test]
    fn the_whole_body() {
        let msgs = vec![
            json!({"role": "user", "content": "hi"}),
            json!({"role": "assistant", "content": [{"type": "text", "text": "Yes."}]}),
            json!({"role": "user", "content": "and?"}),
        ];
        let original = json!({"model": "m", "system": "s", "tools": [{"name": "Bash"}], "messages": msgs});
        let round = vec![json!({"role": "assistant", "content": [tu("m1")]}), json!({"role": "user", "content": [tr("m1")]}), msgs[1].clone()];
        let expand = |i: usize, _: &Value| (i == 1).then(|| Expansion { thor: round.clone(), extras: vec![] });
        let tool = tool_definition("log_shell", &ToolCfg::default(), true);
        let body = build_whole_body(&original, &tool, &expand);
        let out = body["messages"].as_array().unwrap();
        assert_eq!(out[..], [msgs[0].clone(), round[0].clone(), round[1].clone(), msgs[1].clone(), msgs[2].clone()]);
        assert_eq!(body["tools"], json!([{"name": "Bash"}, tool]));
        assert_eq!((&body["model"], &body["system"]), (&json!("m"), &json!("s")), "the rest of the body is the client's");
        assert!(check_messages(out).is_empty());
        // its size: system, tools and every message as it is sent
        let size = |m: &Value| canon::tokens(canon::msg_chars(m), 3.0);
        assert_eq!(body_tokens(&body, 3.0), canon::tokens(canon::system_tools_chars(&body), 3.0) + out.iter().map(size).sum::<usize>());
        // no record: the client's messages as they are, and a client without tools gets ours alone
        let plain = build_whole_body(&json!({"messages": msgs}), &tool, &|_, _| None);
        assert_eq!((&plain["messages"], &plain["tools"]), (&json!(msgs), &json!([tool])));
    }
}
