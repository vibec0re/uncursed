import fs from 'node:fs';
// Benchmark 1: what context length costs on one Thor (vLLM direct, single stream and 4 in parallel).
//   LENGTHS=8000,16000 PARALLEL=40000 node bench/thor_ctx.mjs [base_url] [results.json]   (merges into the results file)
// Every prompt starts with a nonce, so nothing is served from the prefix cache unless the run says "cached".
import http from 'node:http';
const BASE = process.argv[2] || 'http://127.0.0.1:8000';
const OUT = process.argv[3] || new URL('./results/thor_ctx.json', import.meta.url).pathname;
const MODEL = 'Qwen3.8-Flash-Next';
const LENGTHS = (process.env.LENGTHS || '8000,16000,32000,64000,96000,128000,170000').split(',').map(Number);
const DECODE = 256;

let seed = 7;
const rnd = () => ((seed = (seed * 1103515245 + 12345) % 2147483648) / 2147483648);
const words = 'pool backend request latency tokens cache prefix router shard worker queue retry budget lease commit index state agent compaction summary vector kernel stream decode prefill thor jetson nvfp4 sparse expert'.split(' ');
function filler(chars) {
  const out = [];
  let n = 0;
  while (n < chars) {
    const kind = rnd();
    let line;
    if (kind < 0.4) line = `2026-11-30T0${Math.floor(rnd() * 9)}:${String(Math.floor(rnd() * 60)).padStart(2, '0')}:07Z svc[${Math.floor(rnd() * 9000)}]: ${words[Math.floor(rnd() * words.length)]}=${Math.floor(rnd() * 10000)} status=${rnd() < 0.1 ? 502 : 200} ms=${Math.floor(rnd() * 900)}`;
    else if (kind < 0.75) line = `    let ${words[Math.floor(rnd() * words.length)]}_${Math.floor(rnd() * 99)} = ${words[Math.floor(rnd() * words.length)]}.get(${Math.floor(rnd() * 64)}).map(|x| x * ${Math.floor(rnd() * 9) + 1});`;
    else line = Array.from({ length: 12 }, () => words[Math.floor(rnd() * words.length)]).join(' ') + '.';
    out.push(line);
    n += line.length + 1;
  }
  return out.join('\n');
}

async function tokenize(text) {
  const r = await fetch(`${BASE}/tokenize`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ model: MODEL, prompt: text }) });
  return (await r.json()).count;
}

/** A prompt of about `target` tokens (calibrated with /tokenize). */
async function prompt(target) {
  const nonce = `run ${Date.now()}-${Math.random()}\n`;
  let text = nonce + filler(target * 3);
  const n = await tokenize(text);
  text = nonce + filler(Math.floor(target * 3 * (target / n)));
  return text + '\n\nSummarise the material above in detail, section by section.';
}

async function one(text) {
  const t0 = performance.now();
  // node:http: no body/header timeouts (a cold 128k prefill sends nothing for minutes)
  const body = JSON.stringify({ model: MODEL, stream: true, stream_options: { include_usage: true }, max_tokens: DECODE, ignore_eos: true, temperature: 0.7,
    chat_template_kwargs: { enable_thinking: false }, messages: [{ role: 'user', content: text }] });
  const r = await new Promise((resolve, reject) => {
    const req = http.request(new URL(`${BASE}/v1/chat/completions`), { method: 'POST', headers: { 'content-type': 'application/json' } }, resolve);
    req.on('error', reject);
    req.end(body);
  });
  if (r.statusCode !== 200) { let t = ''; for await (const c of r) t += c; return { error: `HTTP ${r.statusCode}: ${t.slice(0, 200)}` }; }
  let first = null, last = null, usage = null, buf = '';
  const dec = new TextDecoder();
  for await (const chunk of r) {
    buf += dec.decode(chunk, { stream: true });
    let i;
    while ((i = buf.indexOf('\n\n')) >= 0) {
      const ev = buf.slice(0, i); buf = buf.slice(i + 2);
      for (const line of ev.split('\n')) {
        if (!line.startsWith('data: ') || line === 'data: [DONE]') continue;
        const v = JSON.parse(line.slice(6));
        if (v.usage) usage = v.usage;
        if (v.choices?.[0]?.delta?.content) { const now = performance.now(); first ??= now; last = now; }
      }
    }
  }
  const out = usage?.completion_tokens ?? DECODE;
  return { prompt_tokens: usage?.prompt_tokens, cached: usage?.prompt_tokens_details?.cached_tokens ?? 0, completion_tokens: out,
    ttft_s: (first - t0) / 1000, decode_tps: (out - 1) / ((last - first) / 1000), total_s: (last - t0) / 1000 };
}

async function preemptions() {
  const t = await (await fetch(`${BASE}/metrics`)).text();
  return t.split('\n').filter((l) => l.startsWith('vllm:num_preemptions_total')).reduce((a, l) => a + Number(l.split(' ').pop()), 0);
}

// ---- contention: other traffic on the box (e.g. pinned conversations through the router) spoils timings
async function busy() {
  try {
    const t = await (await fetch(`${BASE}/metrics`)).text();
    return t.split('\n').filter((l) => /^vllm:num_requests_(running|waiting)[{ ]/.test(l)).reduce((a, l) => a + Number(l.split(' ').pop()), 0);
  } catch { return 0; }
}
/** Wait until nothing runs on the box (two idle samples in a row), at most maxS seconds. */
async function waitIdle(maxS = 1800) {
  const t0 = performance.now();
  let idle = 0;
  while ((performance.now() - t0) / 1000 < maxS) {
    idle = (await busy()) === 0 ? idle + 1 : 0;
    if (idle >= 2) return (performance.now() - t0) / 1000;
    await new Promise((r) => setTimeout(r, 2000));
  }
  return -1;
}
/** Run fn while sampling the box; contended = more requests seen than our own. */
async function measured(own, fn) {
  let max = 0, stop = false;
  const sampler = (async () => { while (!stop) { max = Math.max(max, await busy()); await new Promise((r) => setTimeout(r, 1500)); } })();
  const r = await fn();
  stop = true;
  await sampler;
  return { r, others: Math.max(0, max - own) };
}
/** Up to 3 attempts until a measurement saw no other traffic. */
async function clean(own, fn, label) {
  let last;
  for (let attempt = 1; attempt <= 3; attempt++) {
    const waited = await waitIdle();
    last = await measured(own, fn);
    if (last.others === 0) return { ...last.r, waited_s: Math.round(waited), attempts: attempt, contended: false };
    console.error(`${label}: ${last.others} other request(s) on the box during attempt ${attempt}, repeating`);
  }
  return { ...last.r, attempts: 3, contended: true, others: last.others };
}

let results = { base: BASE, model: MODEL, decode_tokens: DECODE, single: [], parallel: [] };
try { results = JSON.parse(fs.readFileSync(OUT, 'utf8')); } catch {}
const save = () => fs.writeFileSync(OUT, JSON.stringify(results, null, 1));
for (const n of LENGTHS) {
  // cold: a fresh prompt per attempt; cached: the same prompt as the accepted cold run, now in the prefix cache
  let text = null;
  const cold = await clean(1, async () => one((text = await prompt(n))), `cold ${n}`);
  const cached = await clean(1, () => one(text), `cached ${n}`);
  results.single = results.single.filter((x) => x.target !== n).concat([{ target: n, cold, cached }]).sort((a, b) => a.target - b.target);
  save();
  console.error(`single ${n}: prompt ${cold.prompt_tokens} ttft ${cold.ttft_s?.toFixed(1)}s (cached ${cached.ttft_s?.toFixed(2)}s, ${cached.cached} cached) decode ${cold.decode_tps?.toFixed(1)} tok/s${cold.contended || cached.contended ? ' CONTENDED' : ''}`);
}
for (const n of (process.env.PARALLEL || '40000,120000').split(',').map(Number)) {
  const texts = await Promise.all([0, 1, 2, 3].map(() => prompt(n)));
  let p0 = 0, p1 = 0, wall = 0;
  const res = await clean(4, async () => { p0 = await preemptions(); const t0 = performance.now(); const rs = await Promise.all(texts.map(one)); wall = (performance.now() - t0) / 1000; p1 = await preemptions(); return { rs }; }, `parallel ${n}`);
  const rs = res.rs;
  const out = rs.reduce((a, r) => a + (r.completion_tokens || 0), 0);
  results.parallel = results.parallel.filter((x) => x.target !== n).concat([{ target: n, wall_s: wall, aggregate_decode_tps: out / wall, preemptions: p1 - p0, contended: res.contended, requests: rs }]);
  save();
  console.error(`parallel 4x${n}: wall ${wall.toFixed(1)}s, ${out} tokens out, preemptions ${p1 - p0}, ttft ${rs.map((r) => r.ttft_s?.toFixed(0)).join('/')}s`);
}
save();
