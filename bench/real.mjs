// Real benchmarks (LongMemEval, OpenAI MRCR): one worker per mode, resumable.
//   node bench/real.mjs raw  http://127.0.0.1:8000 <samples.jsonl> <out.jsonl> [phase]
//   node bench/real.mjs meta http://127.0.0.1:4300          <samples.jsonl> <out.jsonl> [phase]
// raw:  the whole conversation + question straight to vLLM (cold: each sample is a new conversation).
// meta: POST /meta/ingest with the conversation (compaction, as if it had happened along the way),
//       then the question through the proxy as the next turn of the same conversation.
import fs from 'node:fs';
import http from 'node:http';

const [mode, base, input, output, phase] = process.argv.slice(2);
const MODEL = 'Qwen3.8-Flash-Next';
const MAX_TOKENS = Number(process.env.MAX_TOKENS || 8192);
const log = (...a) => console.error(new Date().toISOString().slice(11, 19), mode, ...a);

function post(url, headers, body) {
  return new Promise((resolve, reject) => {
    const req = http.request(new URL(url), { method: 'POST', headers: { 'content-type': 'application/json', 'anthropic-version': '2023-06-01', ...headers } }, resolve);
    req.on('error', reject);
    req.end(JSON.stringify(body));
  });
}
async function text(res) { let t = ''; for await (const c of res) t += c; return t; }
async function metrics(host) {
  try {
    const t = await (await fetch(`${host}/metrics`)).text();
    return t.split('\n').filter((l) => /^vllm:num_requests_(running|waiting)[{ ]/.test(l)).reduce((a, l) => a + Number(l.split(' ').pop()), 0);
  } catch { return 0; }
}
async function waitIdle(host, label) {
  let n = 0, idle = 0;
  while (idle < 2) {
    idle = (await metrics(host)) === 0 ? idle + 1 : 0;
    if (idle < 2) { if (n++ % 30 === 0) log(`waiting for ${host} to be idle before ${label}`); await new Promise((r) => setTimeout(r, 2000)); }
  }
}

/** Stream one /v1/messages turn; returns answer text, timings, usage. */
async function turn(url, headers, messages) {
  const t0 = performance.now();
  const res = await post(url, headers, { model: MODEL, max_tokens: MAX_TOKENS, stream: true, messages });
  const h = res.headers;
  if (res.statusCode !== 200) return { status: res.statusCode, error: (await text(res)).slice(0, 400), ms: performance.now() - t0 };
  let first = null, answer = '', thinking = 0, usage = {}, stop = null, buf = '';
  const dec = new TextDecoder();
  for await (const chunk of res) {
    buf += dec.decode(chunk, { stream: true });
    let i;
    while ((i = buf.indexOf('\n\n')) >= 0) {
      const ev = buf.slice(0, i); buf = buf.slice(i + 2);
      const line = ev.split('\n').find((l) => l.startsWith('data: '));
      if (!line) continue;
      const v = JSON.parse(line.slice(6));
      if (v.type === 'message_start') Object.assign(usage, v.message?.usage || {});
      if (v.type === 'content_block_start') first ??= performance.now();
      if (v.type === 'content_block_delta' && v.delta.type === 'text_delta') answer += v.delta.text;
      if (v.type === 'content_block_delta' && v.delta.type === 'thinking_delta') thinking += v.delta.thinking.length;
      if (v.type === 'message_delta') { Object.assign(usage, v.usage || {}); stop = v.delta?.stop_reason; }
      if (v.type === 'error') return { status: 200, error: JSON.stringify(v.error).slice(0, 400), ms: performance.now() - t0 };
    }
  }
  return { status: 200, ms: performance.now() - t0, ttft_ms: first && first - t0, answer: answer.trim(), thinking_chars: thinking, stop, usage,
    meta: Object.fromEntries(Object.entries(h).filter(([k]) => k.startsWith('x-meta'))) };
}

const done = new Set(fs.existsSync(output) ? fs.readFileSync(output, 'utf8').trim().split('\n').filter(Boolean).map((l) => JSON.parse(l).id) : []);
const samples = fs.readFileSync(input, 'utf8').trim().split('\n').map((l) => JSON.parse(l)).filter((s) => !phase || s.phase === phase || s.ability === phase);
const vllm = mode === 'raw' ? base : process.env.META_BACKEND || 'http://127.0.0.1:8000';
const RUN_TAG = Date.now();
const ingested = new Map(); // conv_id -> ingest record (questions sharing one conversation: ingest once)
for (const s of samples) {
  if (done.has(s.id)) continue;
  if (!process.env.NO_IDLE_WAIT) await waitIdle(vllm, s.id); // NO_IDLE_WAIT=1: scores only, timings may be disturbed
  const rec = { id: s.id, bench: s.bench, mode, ability: s.ability, type: s.type, phase: s.phase, est_tokens: s.est_tokens, real_tokens: s.real_tokens };
  const session = { 'x-claude-code-session-id': s.conv_id ? `bench-${s.conv_id}-${RUN_TAG}` : `bench-${s.id}-${Date.now()}` };
  const messages = [...s.history, s.final];
  if (mode === 'meta') {
    const s0 = (await (await fetch(`${base}/meta/status`)).json()).stats;
    if (s.conv_id && ingested.has(s.conv_id)) {
      rec.ingest = { ...ingested.get(s.conv_id), shared: true };
    } else {
      const t0 = performance.now();
      const res = await post(`${base}/meta/ingest`, session, { model: MODEL, max_tokens: 1, messages: s.history });
      const ing = JSON.parse(await text(res));
      rec.ingest = { status: res.statusCode, ms: Math.round(performance.now() - t0), jobs: ing.jobs?.length, cut: ing.cut, error: ing.error?.message };
      if (s.conv_id) ingested.set(s.conv_id, rec.ingest);
      log(s.id, `ingest ${Math.round(rec.ingest.ms / 1000)}s, ${rec.ingest.jobs} jobs`, ing.error?.message || '');
    }
    const r = await turn(`${base}/v1/messages`, session, messages);
    const s1 = (await (await fetch(`${base}/meta/status`)).json()).stats;
    // the proxy counts the calls of the model's tool as tool_calls and tool_rounds; the record keeps its field names, which report.mjs reads
    Object.assign(rec, r, { memory_calls: s1.tool_calls - s0.tool_calls, memory_rounds: s1.tool_rounds - s0.tool_rounds });
  } else {
    Object.assign(rec, await turn(`${base}/v1/messages`, session, messages));
  }
  rec.ms = Math.round(rec.ms);
  rec.ttft_ms = rec.ttft_ms && Math.round(rec.ttft_ms);
  fs.appendFileSync(output, JSON.stringify(rec) + '\n');
  const u = rec.usage || {};
  log(s.id, rec.error ? `ERROR ${rec.status} ${rec.error.slice(0, 120)}` : `${Math.round(rec.ms / 1000)}s ttft ${Math.round((rec.ttft_ms || 0) / 1000)}s prompt ${(u.input_tokens || 0) + (u.cache_read_input_tokens || 0)} mem ${rec.memory_calls ?? '-'} answer ${JSON.stringify((rec.answer || '').slice(0, 70))}`);
}
log('done');
