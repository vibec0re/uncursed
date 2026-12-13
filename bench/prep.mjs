// Prepare benchmark samples as JSONL: {id, bench, type, history, final, answer, ...}
//   node bench/prep.mjs lme  <longmemeval_s_cleaned.json> <out.jsonl> [per_ability=6]
//   node bench/prep.mjs lmem <longmemeval_m_cleaned.json> <out.jsonl> [count=3]      (streamed: the file is 2.6 GB)
//   node bench/prep.mjs mrcr <mrcr_2needle.jsonl> <out.jsonl> [raw_count=16] [beyond_count=6]
// history = the conversation before the question (ends with an assistant message), final = the question message.
import fs from 'node:fs';

const [kind, input, output, a1, a2] = process.argv.slice(2);
let seed = 20261201;
const rnd = () => ((seed = (seed * 1103515245 + 12345) % 2147483648) / 2147483648);
const shuffle = (a) => { for (let i = a.length - 1; i > 0; i--) { const j = Math.floor(rnd() * (i + 1)); [a[i], a[j]] = [a[j], a[i]]; } return a; };
const est = (msgs) => Math.round(JSON.stringify(msgs).length / 3.1);

/** user/assistant alternation (merging same-role neighbours); returns {history, final} with history ending on assistant. */
function split(messages, question) {
  const msgs = [];
  for (const m of messages) {
    const text = typeof m.content === 'string' ? m.content : JSON.stringify(m.content);
    const last = msgs.at(-1);
    if (last && last.role === m.role) last.content += '\n\n' + text;
    else msgs.push({ role: m.role, content: text });
  }
  while (msgs.length && msgs[0].role !== 'user') msgs.shift();
  if (msgs.at(-1)?.role === 'user') {
    const u = msgs.pop();
    return { history: msgs, final: { role: 'user', content: `${u.content}\n\n${question}` } };
  }
  return { history: msgs, final: { role: 'user', content: question } };
}

function lmeSample(q) {
  const turns = [];
  q.haystack_sessions.forEach((session, i) => {
    session.forEach((t, j) => {
      const prefix = j === 0 ? `[Session ${i + 1} — ${q.haystack_dates[i]}]\n` : '';
      turns.push({ role: t.role, content: prefix + t.content });
    });
  });
  const { history, final } = split(turns, `[Current date: ${q.question_date}]\n${q.question}`);
  const abs = q.question_id.endsWith('_abs');
  return { id: q.question_id, bench: 'longmemeval', type: q.question_type, abs, ability: abs ? 'ABS' : ability(q.question_type),
    question: q.question, answer: String(q.answer), sessions: q.haystack_sessions.length, est_tokens: est(history), history, final };
}

function ability(t) {
  return { 'single-session-user': 'IE', 'single-session-assistant': 'IE', 'single-session-preference': 'IE', 'multi-session': 'MR', 'temporal-reasoning': 'TR', 'knowledge-update': 'KU' }[t] || t;
}

/** Top-level elements of a huge JSON array, one at a time (bracket depth, strings and escapes respected). */
function* streamArray(path) {
  const fd = fs.openSync(path, 'r');
  const buf = Buffer.alloc(1 << 24);
  let depth = 0, inStr = false, esc = false, start = -1, parts = [];
  let n;
  while ((n = fs.readSync(fd, buf, 0, buf.length, null)) > 0) {
    let segStart = start >= 0 ? 0 : -1;
    for (let i = 0; i < n; i++) {
      const c = buf[i];
      if (inStr) { if (esc) esc = false; else if (c === 92) esc = true; else if (c === 34) inStr = false; continue; }
      if (c === 34) { inStr = true; continue; }
      if (c === 123 || c === 91) { depth++; if (depth === 2 && c === 123) { start = i; segStart = i; parts = []; } }
      else if (c === 125 || c === 93) {
        if (depth === 2 && c === 125 && start >= 0) {
          parts.push(Buffer.from(buf.subarray(segStart, i + 1)));
          yield JSON.parse(Buffer.concat(parts).toString('utf8'));
          start = -1; segStart = -1; parts = [];
        }
        depth--;
      }
    }
    if (start >= 0) parts.push(Buffer.from(buf.subarray(segStart, n)));
  }
  fs.closeSync(fd);
}

const out = [];
if (kind === 'lme') {
  const per = Number(a1 || 6);
  const data = JSON.parse(fs.readFileSync(input, 'utf8'));
  const groups = { IE: [], MR: [], TR: [], KU: [], ABS: [] };
  for (const q of shuffle(data)) {
    const s = q.question_id.endsWith('_abs') ? 'ABS' : ability(q.question_type);
    groups[s].push(q);
  }
  // IE: spread over the three single-session types
  const ie = ['single-session-user', 'single-session-assistant', 'single-session-preference'].flatMap((t) => groups.IE.filter((q) => q.question_type === t).slice(0, Math.ceil(per / 3)));
  for (const q of [...ie.slice(0, per), ...groups.MR.slice(0, per), ...groups.TR.slice(0, per), ...groups.KU.slice(0, per), ...groups.ABS.slice(0, per)]) out.push(lmeSample(q));
} else if (kind === 'lmem') {
  const count = Number(a1 || 3);
  const wanted = ['multi-session', 'knowledge-update', 'temporal-reasoning', 'single-session-user', 'single-session-assistant'];
  const got = new Map();
  for (const q of streamArray(input)) {
    if (q.question_id.endsWith('_abs')) continue;
    const t = q.question_type;
    if (wanted.slice(0, count).includes(t) && !got.has(t)) got.set(t, lmeSample(q));
    if (got.size >= count) break;
  }
  out.push(...got.values());
} else if (kind === 'mrcr') {
  const rawCount = Number(a1 || 16), beyondCount = Number(a2 || 6);
  // line by line: the file is bigger than the largest string V8 can hold
  const rows = [];
  const { createInterface } = await import('node:readline');
  for await (const line of createInterface({ input: fs.createReadStream(input), crlfDelay: Infinity })) {
    if (!line.trim()) continue;
    const r = JSON.parse(line);
    if ((r.n_chars >= 250_000 && r.n_chars <= 480_000) || (r.n_chars >= 1_000_000 && r.n_chars <= 4_000_000)) rows.push(r);
  }
  const sample = (r, phase) => {
    const msgs = JSON.parse(r.prompt);
    const final = msgs.at(-1);
    const { history } = split(msgs.slice(0, -1), '');
    return { id: `mrcr-${r.n_chars}-${r.desired_msg_index}`, bench: 'mrcr', phase, n_chars: r.n_chars, est_tokens: est(history), answer: r.answer,
      random_string_to_prepend: r.random_string_to_prepend, desired_msg_index: r.desired_msg_index, total_messages: r.total_messages, history, final };
  };
  // within the backend's window (raw and meta) and past it (meta only); spread over the size range
  const pickSpread = (list, n) => { list.sort((x, y) => x.n_chars - y.n_chars); return Array.from({ length: Math.min(n, list.length) }, (_, i) => list[Math.floor((i + 0.5) * list.length / n)]); };
  out.push(...pickSpread(rows.filter((r) => r.n_chars >= 250_000 && r.n_chars <= 480_000), rawCount).map((r) => sample(r, 'window')));
  out.push(...pickSpread(rows.filter((r) => r.n_chars >= 1_000_000 && r.n_chars <= 4_000_000), beyondCount).map((r) => sample(r, 'beyond')));
} else if (kind === 'locomo') {
  // one conversation log = sessions as user messages (with a short acknowledgement); questions share it (multi-query)
  const per = { 4: 9, 1: 6, 2: 6, 3: 3, 5: 6 }; // single-hop, multi-hop, temporal, open-domain, adversarial
  const CAT = { 1: 'multi-hop', 2: 'temporal', 3: 'open-domain', 4: 'single-hop', 5: 'adversarial' };
  const data = JSON.parse(fs.readFileSync(input, 'utf8'));
  for (const conv of data) {
    const c = conv.conversation;
    const ids = Object.keys(c).filter((k) => /^session_\d+$/.test(k)).map((k) => Number(k.split('_')[1])).sort((a, b) => a - b);
    const history = [];
    ids.forEach((n, i) => {
      const lines = c[`session_${n}`].map((t) => `${t.speaker}: ${t.text}${t.blip_caption ? ` [shares a photo: ${t.blip_caption}]` : ''}`);
      const intro = i === 0 ? `Here are the logs of a long chat between ${c.speaker_a} and ${c.speaker_b}, one session per message. Keep them in mind; I will ask questions later.\n\n` : '';
      history.push({ role: 'user', content: `${intro}[Session ${n} — ${c[`session_${n}_date_time`]}]\n${lines.join('\n')}` });
      history.push({ role: 'assistant', content: `Noted session ${n}.` });
    });
    const byCat = {};
    for (const q of shuffle([...conv.qa])) (byCat[q.category] ||= []).push(q);
    for (const [cat, n] of Object.entries(per)) {
      for (const q of (byCat[cat] || []).slice(0, n)) {
        out.push({ id: `locomo-${conv.sample_id}-${out.length}`, bench: 'locomo', conv_id: conv.sample_id, type: CAT[cat], ability: CAT[cat],
          question: q.question, answer: String(q.answer ?? ''), adversarial_answer: q.adversarial_answer ?? null, abs: Number(cat) === 5,
          est_tokens: est(history), history, final: { role: 'user', content: `Question about the chats: ${q.question}\nAnswer briefly.` } });
      }
    }
  }
} else {
  console.error('usage: prep.mjs lme|lmem|mrcr|locomo <input> <out.jsonl> [...]');
  process.exit(1);
}
fs.writeFileSync(output, out.map((x) => JSON.stringify(x)).join('\n') + '\n');
const tok = out.map((x) => x.est_tokens).sort((a, b) => a - b);
console.error(`${kind}: ${out.length} samples, est tokens ${tok[0]}–${tok.at(-1)} (median ${tok[Math.floor(tok.length / 2)]})`, JSON.stringify(out.reduce((m, x) => ((m[x.ability || x.phase] = (m[x.ability || x.phase] || 0) + 1), m), {})));
