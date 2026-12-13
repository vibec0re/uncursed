// Benchmark 3: the same long agent session through the plain router (raw) and through the proxy (meta).
// 8 exact-detail questions at different depths, asked as independent branches at TARGET tokens; then the meta
// session keeps growing past the backend's context limit (BEYOND) and gets the same questions again.
//   MODES=raw,meta TARGET=140000 BEYOND=250000 node bench/recall.mjs > bench/results/recall.json
const ROUTER = process.env.ROUTER || 'http://127.0.0.1:4000';
const META = process.env.META || 'http://127.0.0.1:4300';
const MODEL = 'Qwen3.8-Flash-Next';
const TARGET = Number(process.env.TARGET || 140000);
const BEYOND = Number(process.env.BEYOND || 250000);
const MODES = (process.env.MODES || 'raw,meta').split(',');
const CPT = 3.1; // characters per token, as the router and the proxy estimate
const TURN_CHARS = 11000;
const RUN = Date.now();
const log = (...a) => console.error(new Date().toISOString().slice(11, 19), ...a);

// ---------------------------------------------------------------- deterministic session
let seed = 4242;
const rnd = () => ((seed = (seed * 1103515245 + 12345) % 2147483648) / 2147483648);
const pick = (a) => a[Math.floor(rnd() * a.length)];
const W = 'pool backend request latency ledger invoice settlement router shard worker queue retry budget lease commit index state stream gateway webhook refund currency payout batch'.split(' ');
const FILES = ['src/gateway/mod.rs', 'src/ledger/rounding.py', 'src/payouts/batch.go', 'deploy/helm/values.yaml', 'src/webhooks/retry.ts', 'src/settlement/worker.rs', 'config/ferris.toml'];

function logs(chars, extra = []) {
  const out = [];
  let n = 0;
  while (n < chars) {
    const l = `2026-11-30T${String(Math.floor(rnd() * 24)).padStart(2, '0')}:${String(Math.floor(rnd() * 60)).padStart(2, '0')}:${String(Math.floor(rnd() * 60)).padStart(2, '0')}Z ferris[${1000 + Math.floor(rnd() * 8999)}]: ${pick(W)}=${Math.floor(rnd() * 10000)} ${pick(W)}_ms=${Math.floor(rnd() * 900)} status=${rnd() < 0.12 ? pick([502, 503, 429]) : 200}`;
    out.push(l);
    n += l.length + 1;
  }
  for (const x of extra) out.splice(Math.floor(rnd() * out.length), 0, x);
  return out.join('\n');
}
function code(chars, extra = []) {
  const out = [];
  let n = 0;
  while (n < chars) {
    const l = rnd() < 0.15 ? `fn ${pick(W)}_${pick(W)}(&mut self, ${pick(W)}: u64) -> Result<${pick(['Ledger', 'Batch', 'Lease', 'Payout'])}, Error> {` : `    let ${pick(W)}_${Math.floor(rnd() * 99)} = self.${pick(W)}.get(${Math.floor(rnd() * 64)})?.${pick(['map', 'and_then', 'unwrap_or'])}(|x| x * ${Math.floor(rnd() * 9) + 1});`;
    out.push(l);
    n += l.length + 1;
  }
  for (const x of extra) out.splice(Math.floor(rnd() * out.length), 0, x);
  return out.join('\n');
}
function tests(chars, extra = []) {
  const out = [];
  let n = 0;
  while (n < chars) {
    const l = `tests/test_${pick(W)}.py::test_${pick(W)}_${pick(W)} PASSED${' '.repeat(Math.floor(rnd() * 20))}[${Math.floor(rnd() * 100)}%]`;
    out.push(l);
    n += l.length + 1;
  }
  for (const x of extra) out.splice(Math.floor(rnd() * out.length), 0, x);
  return out.join('\n');
}
function kv(chars, extra = []) {
  const out = [];
  let n = 0;
  while (n < chars) {
    const l = `${pick(W).toUpperCase()}_${pick(W).toUpperCase()}_${Math.floor(rnd() * 99)}=${Math.floor(rnd() * 1e9).toString(36)}`;
    out.push(l);
    n += l.length + 1;
  }
  for (const x of extra) out.splice(Math.floor(rnd() * out.length), 0, x);
  return out.join('\n');
}

const NEEDLES = [
  { at: 0.05, cmd: 'cat deploy/.env.production', gen: kv, lines: ['RELEASE_SIGNING_KEY_ID=ksk-4f9a-77c1'],
    q: 'What is the value of RELEASE_SIGNING_KEY_ID in deploy/.env.production?', expect: ['ksk-4f9a-77c1'] },
  { at: 0.15, cmd: 'docker ps --format "{{.Names}} {{.Status}}"', gen: logs, lines: [], userText: 'btw: never restart the billing-gw container before 02:00 UTC, finance runs batch jobs until then.',
    q: 'Before what time (UTC) did I say the billing-gw container must not be restarted?', expect: ['02:00'] },
  { at: 0.30, cmd: 'pytest -q tests/', gen: tests, lines: ['FAILED tests/test_ledger.py::test_rounding_half_even - AssertionError: 0.30000000000000004 != 0.3'],
    q: 'Which test function in tests/test_ledger.py failed?', expect: ['test_rounding_half_even'] },
  { at: 0.45, cmd: 'git log --oneline -40', gen: logs, lines: ['9c41d07e fix: clamp retry budget to 37'],
    q: "What is the short commit hash of the 'fix: clamp retry budget to 37' commit?", expect: ['9c41d07e'] },
  { at: 0.60, cmd: 'ss -ltnp', gen: logs, lines: ['LISTEN 0 4096 0.0.0.0:9417 0.0.0.0:* users:(("ferris-metrics",pid=2211,fd=9))'],
    q: 'On which TCP port does ferris-metrics listen?', expect: ['9417'] },
  { at: 0.75, cmd: 'cat src/gateway/pool.rs', gen: code, lines: [], asstText: 'Tried bumping pool_size to 64 — throughput dropped 18%, so I reverted it. Moving on to the lease handling.',
    q: 'By how many percent did throughput drop when pool_size was bumped to 64?', expect: ['18'] },
  { at: 0.88, cmd: 'journalctl -u ferris --since "-2h" | grep -i lease', gen: logs, lines: ['2026-11-30T04:12:55Z ferris[2201]: lease renewal failed: E_LEASE_EXPIRED (code 4471), backing off'],
    q: 'Which numeric code accompanied the E_LEASE_EXPIRED error?', expect: ['4471'] },
  { at: 0.97, cmd: 'df -h', gen: logs, lines: ['/dev/nvme0n1p3  938G  853G   85G  91% /var/lib/ferris'],
    q: 'According to df, what percentage of /var/lib/ferris was in use?', expect: ['91'] },
];

const SYSTEM = 'You are an autonomous software engineering agent working on the ferris payment gateway through tools. Work carefully, verify before claiming, keep notes of what you tried. Be concise in prose.';
const TOOLS = [
  { name: 'Bash', description: 'Run a shell command and return its output.', input_schema: { type: 'object', properties: { command: { type: 'string' } }, required: ['command'] } },
  { name: 'Read', description: 'Read a file.', input_schema: { type: 'object', properties: { path: { type: 'string' } }, required: ['path'] } },
];
const FIRST = 'The ferris payment gateway is flaky in production (502s, stuck payouts). Investigate, find root causes, fix what you can. I am around if you need decisions.';

const totalTurns = Math.ceil((BEYOND * CPT) / TURN_CHARS) + 2;
const targetTurns = Math.floor((TARGET * CPT) / (TURN_CHARS + 400)); // a turn is ~TURN_CHARS + 400 characters of JSON
const needleAt = new Map(NEEDLES.map((nd) => [Math.max(1, Math.round(nd.at * targetTurns)), nd]));
const turns = [];
for (let i = 0; i < totalTurns; i++) {
  const nd = needleAt.get(i);
  const id = `toolu_b${i}`;
  const gen = nd ? nd.gen : pick([logs, code, tests, logs]);
  const cmd = nd ? nd.cmd : gen === code ? `cat ${pick(FILES)}` : gen === tests ? 'pytest -q tests/' : `journalctl -u ferris --since "-${1 + Math.floor(rnd() * 12)}h" | tail -300`;
  const asst = { role: 'assistant', content: [{ type: 'text', text: nd?.asstText || `Checking ${cmd.split(' ')[0]} output.` }, { type: 'tool_use', id, name: 'Bash', input: { command: cmd } }] };
  const userContent = [{ type: 'tool_result', tool_use_id: id, content: gen(TURN_CHARS, nd ? nd.lines : []) }];
  if (nd?.userText) userContent.push({ type: 'text', text: nd.userText });
  turns.push([asst, { role: 'user', content: userContent }]);
}
const est = (msgs) => Math.round(JSON.stringify(msgs).length / CPT);
if (process.env.DRY) {
  const msgs = [{ role: 'user', content: FIRST }];
  let i = 0;
  while (est(msgs) < TARGET) msgs.push(...turns[i++]);
  const present = NEEDLES.map((n) => `${n.at}:${JSON.stringify(msgs).includes(n.expect[0])}`);
  console.log(`turns to target ${i}, est ${est(msgs)}, needles in target part: ${present.join(' ')}, total turns ${turns.length}`);
  process.exit(0);
}

// ---------------------------------------------------------------- HTTP
import http from 'node:http';
/** POST without client-side timeouts (a cold read of a long conversation can take minutes before the first byte). */
function post(url, headers, body) {
  return new Promise((resolve, reject) => {
    const req = http.request(new URL(url), { method: 'POST', headers: { 'content-type': 'application/json', ...headers } }, resolve);
    req.on('error', reject);
    req.end(body);
  });
}
async function call(base, session, messages, { stream = false, maxTokens = 8, thinking = false } = {}) {
  const body = { model: MODEL, max_tokens: maxTokens, stream, system: SYSTEM, tools: TOOLS, messages };
  if (!thinking) body.chat_template_kwargs = { enable_thinking: false };
  const t0 = performance.now();
  const r = await post(`${base}/v1/messages`, { 'anthropic-version': '2023-06-01', 'x-claude-code-session-id': session }, JSON.stringify(body));
  r.status = r.statusCode;
  r.ok = r.statusCode >= 200 && r.statusCode < 300;
  const h = Object.fromEntries(Object.entries(r.headers).filter(([k]) => k.startsWith('x-meta') || k === 'x-router-backend'));
  if (!stream) {
    let text = '';
    for await (const c of r) text += c;
    let v = null;
    try { v = JSON.parse(text); } catch {}
    return { status: r.status, h, ms: performance.now() - t0, usage: v?.usage, error: r.ok ? null : text.slice(0, 300) };
  }
  let first = null, answer = '', thinkingChars = 0, usage = {}, blocks = [], buf = '';
  const dec = new TextDecoder();
  for await (const chunk of r) {
    buf += dec.decode(chunk, { stream: true });
    let i;
    while ((i = buf.indexOf('\n\n')) >= 0) {
      const ev = buf.slice(0, i); buf = buf.slice(i + 2);
      const line = ev.split('\n').find((l) => l.startsWith('data: '));
      if (!line) continue;
      const v = JSON.parse(line.slice(6));
      if (v.type === 'message_start') Object.assign(usage, v.message?.usage || {});
      if (v.type === 'content_block_start') { first ??= performance.now(); blocks.push(v.content_block.type + (v.content_block.name ? ':' + v.content_block.name : '')); }
      if (v.type === 'content_block_delta' && v.delta.type === 'text_delta') answer += v.delta.text;
      if (v.type === 'content_block_delta' && v.delta.type === 'thinking_delta') thinkingChars += v.delta.thinking.length;
      if (v.type === 'message_delta') Object.assign(usage, v.usage || {});
    }
  }
  return { status: r.status, h, ms: performance.now() - t0, ttft_ms: first ? first - t0 : null, answer: answer.trim(), thinking_chars: thinkingChars, blocks, usage };
}

const metaStatus = async () => (await fetch(`${META}/meta/status`)).json();
async function waitJobs(conv) {
  const t0 = performance.now();
  for (;;) {
    const s = await metaStatus();
    const c = s.conversations.find((x) => x.conv === conv);
    if (!c || !c.job_running) return performance.now() - t0;
    await new Promise((r) => setTimeout(r, 1000));
  }
}

// ---------------------------------------------------------------- run
async function grow(mode, base, session, msgs, upTo, rec) {
  let conv = null;
  for (let i = rec.turns.length; i < turns.length && est(msgs) < upTo; i++) {
    msgs.push(...turns[i]);
    const r = await call(base, session, msgs);
    conv ??= r.h['x-meta-conv'];
    const waited = mode === 'meta' && conv ? await waitJobs(conv) : 0;
    const u = r.usage || {};
    rec.turns.push({ turn: i, est: est(msgs), status: r.status, ms: Math.round(r.ms), prompt_tokens: (u.input_tokens || 0) + (u.cache_read_input_tokens || 0),
      cached: u.cache_read_input_tokens || 0, mode: r.h['x-meta-mode'], live_est: Number(r.h['x-meta-live-est'] || 0) || null, swap: r.h['x-meta-swap'] === '1',
      job: r.h['x-meta-job'] || null, job_wait_ms: Math.round(waited), backend: r.h['x-router-backend'], error: r.error });
    if (i % 5 === 0 || r.status !== 200) log(mode, 'turn', i, 'est', est(msgs), 'status', r.status, 'prompt', rec.turns.at(-1).prompt_tokens, 'ms', Math.round(r.ms), r.h['x-meta-mode'] || '', r.error || '');
  }
  return conv;
}

async function questions(mode, base, session, msgs, conv, label) {
  const out = [];
  for (const nd of NEEDLES) {
    const s0 = mode === 'meta' ? (await metaStatus()).stats : null;
    const q = `${nd.q}\n\nAnswer from what we have seen in this session — do not run any commands. Reply with just the value.`;
    const r = await call(base, session, [...msgs, { role: 'user', content: q }], { stream: true, maxTokens: 6000, thinking: true });
    const s1 = mode === 'meta' ? (await metaStatus()).stats : null;
    const correct = nd.expect.every((x) => r.answer.toLowerCase().includes(x.toLowerCase()));
    const u = r.usage || {};
    out.push({ at: nd.at, q: nd.q, expect: nd.expect, answer: r.answer.slice(0, 200), correct, status: r.status, ms: Math.round(r.ms), ttft_ms: r.ttft_ms && Math.round(r.ttft_ms),
      prompt_tokens: (u.input_tokens || 0) + (u.cache_read_input_tokens || 0), cached: u.cache_read_input_tokens || 0, output_tokens: u.output_tokens, thinking_chars: r.thinking_chars,
      // the proxy's count is stats.tool_calls; the record keeps the field name that report.mjs reads
      blocks: r.blocks, memory_calls: s1 ? s1.tool_calls - s0.tool_calls : 0, live_est: Number(r.h['x-meta-live-est'] || 0) || null });
    log(mode, label, `@${nd.at}`, correct ? 'OK ' : 'MISS', `${Math.round(r.ms / 1000)}s`, 'prompt', out.at(-1).prompt_tokens, 'mem', out.at(-1).memory_calls, JSON.stringify(r.answer.slice(0, 60)));
  }
  return out;
}

const results = { run: RUN, target: TARGET, beyond: BEYOND, turn_chars: TURN_CHARS, needles: NEEDLES.map((n) => n.at), modes: {} };
for (const mode of MODES) {
  const base = mode === 'raw' ? ROUTER : META;
  const session = `bench-${mode}-${RUN}`;
  const msgs = [{ role: 'user', content: FIRST }];
  const rec = { turns: [], questions: {}, beyond: null };
  const t0 = performance.now();
  const conv = await grow(mode, base, session, msgs, TARGET, rec);
  rec.grow_s = (performance.now() - t0) / 1000;
  rec.est_at_questions = est(msgs);
  rec.questions.target = await questions(mode, base, session, msgs, conv, 'target');
  if (mode === 'meta' && BEYOND > TARGET) {
    const t1 = performance.now();
    await grow(mode, base, session, msgs, BEYOND, rec);
    rec.grow_beyond_s = (performance.now() - t1) / 1000;
    rec.est_beyond = est(msgs);
    // the same conversation straight to the router: past the backend's window
    const raw = await call(ROUTER, `bench-rawcheck-${RUN}`, msgs);
    rec.raw_at_beyond = { status: raw.status, error: raw.error };
    log('raw at', est(msgs), 'est tokens:', raw.status, (raw.error || '').slice(0, 120));
    rec.questions.beyond = await questions(mode, base, session, msgs, conv, 'beyond');
    rec.conv = conv;
    rec.meta_conv = await (await fetch(`${META}/meta/conv/${conv}`)).json();
    delete rec.meta_conv?.current;
  }
  results.modes[mode] = rec;
}
results.meta_status = await metaStatus();
console.log(JSON.stringify(results, null, 1));
