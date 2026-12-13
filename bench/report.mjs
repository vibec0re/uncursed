// node bench/report.mjs  →  markdown summary of bench/results/*.json
import fs from 'node:fs';
const dir = new URL('./results/', import.meta.url);
const load = (f) => { try { return JSON.parse(fs.readFileSync(new URL(f, dir))); } catch { return null; } };
const f1 = (x) => (x == null || Number.isNaN(x) ? '–' : x.toFixed(1));
const k = (x) => (x == null ? '–' : x >= 1000 ? `${(x / 1000).toFixed(1)}k` : String(x));
const med = (a) => { const s = a.filter((x) => x != null).sort((x, y) => x - y); return s.length ? s[Math.floor(s.length / 2)] : null; };
const out = [];

const ctx = load('thor_ctx.json');
if (ctx) {
  out.push('## 1. What context length costs on one Thor (vLLM direct, Qwen3.8-Flash-Next NVFP4, MTP 4)\n');
  out.push('| prompt tokens | cold TTFT | prefill tok/s | cached TTFT | decode tok/s (256 tokens) |', '| ---: | ---: | ---: | ---: | ---: |');
  for (const r of ctx.single) {
    const c = r.cold, h = r.cached;
    out.push(`| ${k(c.prompt_tokens)} | ${f1(c.ttft_s)} s | ${c.prompt_tokens && c.ttft_s ? Math.round(c.prompt_tokens / c.ttft_s) : '–'} | ${f1(h.ttft_s)} s | ${f1(c.decode_tps)} |`);
  }
  out.push('', '4 requests in parallel (each its own prompt):', '', '| each | wall | aggregate decode tok/s | TTFTs | vLLM preemptions |', '| ---: | ---: | ---: | --- | ---: |');
  for (const p of ctx.parallel) out.push(`| ${k(p.requests[0]?.prompt_tokens)} | ${f1(p.wall_s)} s | ${f1(p.aggregate_decode_tps)} | ${p.requests.map((r) => f1(r.ttft_s)).join(' / ')} s | ${p.preemptions} |`);
  out.push('');
}

const sweep = fs.readdirSync(dir).filter((f) => f.startsWith('replay_s')).map((f) => [f, load(f)]).filter(([, v]) => v);
if (sweep.length) {
  out.push('## 2. Replay of 231 captured Claude Code requests (offline, simulated compaction lag in requests)\n');
  out.push('| swap_at | lag | prompt tokens raw → meta | saved | largest live context per conversation | swaps | problems |', '| ---: | ---: | --- | ---: | --- | ---: | ---: |');
  sweep.sort((a, b) => a[1].swap_at - b[1].swap_at || a[1].lag - b[1].lag);
  for (const [, v] of sweep) {
    const t = v.total;
    out.push(`| ${k(v.swap_at)} | ${v.lag} | ${(t.raw_sum / 1e6).toFixed(1)}M → ${(t.live_sum / 1e6).toFixed(1)}M | ${Math.round(t.saved * 100)}% | ${v.conversations.map((c) => k(c.live_max)).join(', ')} | ${t.swaps} | ${t.problems} |`);
  }
  out.push('');
}

const rc = load('recall.json');
if (rc) {
  out.push(`## 3. Same agent session, router vs the proxy: 8 exact-detail questions at ~${k(rc.target)} tokens\n`);
  const modes = Object.entries(rc.modes);
  out.push('| | correct | median time | median TTFT | median prompt tokens | memory calls | session growth (wall) |', '| --- | ---: | ---: | ---: | ---: | ---: | ---: |');
  for (const [m, r] of modes) {
    const q = r.questions.target;
    out.push(`| ${m} @ ${k(r.est_at_questions)} | ${q.filter((x) => x.correct).length}/${q.length} | ${f1(med(q.map((x) => x.ms)) / 1000)} s | ${f1(med(q.map((x) => x.ttft_ms)) / 1000)} s | ${k(med(q.map((x) => x.prompt_tokens)))} | ${q.reduce((a, x) => a + x.memory_calls, 0)} | ${Math.round(r.grow_s)} s |`);
    if (r.questions.beyond) {
      const b = r.questions.beyond;
      out.push(`| ${m} @ ${k(r.est_beyond)} (past the 180k window) | ${b.filter((x) => x.correct).length}/${b.length} | ${f1(med(b.map((x) => x.ms)) / 1000)} s | ${f1(med(b.map((x) => x.ttft_ms)) / 1000)} s | ${k(med(b.map((x) => x.prompt_tokens)))} | ${b.reduce((a, x) => a + x.memory_calls, 0)} | +${Math.round(r.grow_beyond_s)} s |`);
    }
  }
  const meta = rc.modes.meta;
  if (meta?.raw_at_beyond) out.push('', `The same ${k(meta.est_beyond)}-token conversation sent straight to the router: HTTP ${meta.raw_at_beyond.status} ${meta.raw_at_beyond.error ? '(' + meta.raw_at_beyond.error.replace(/\s+/g, ' ').slice(0, 140) + ')' : ''}`);
  out.push('', 'Per question (depth = position in the session when asked at the target size):', '');
  const cols = modes.flatMap(([m, r]) => Object.keys(r.questions).map((ph) => [m, ph]));
  out.push(`| depth | question | ${cols.map(([m, ph]) => `${m}${ph === 'beyond' ? ' (beyond)' : ''}`).join(' | ')} |`, `| ---: | --- | ${cols.map(() => '---').join(' | ')} |`);
  rc.needles.forEach((at, i) => {
    const cells = cols.map(([m, ph]) => {
      const x = rc.modes[m].questions[ph][i];
      return `${x.correct ? '✅' : '❌'} ${f1(x.ms / 1000)} s${x.memory_calls ? `, ${x.memory_calls} mem` : ''}${x.correct ? '' : ` (“${x.answer.replace(/\s+/g, ' ').slice(0, 30)}”)`}`;
    });
    out.push(`| ${Math.round(at * 100)}% | ${rc.modes[modes[0][0]].questions.target[i].q} | ${cells.join(' | ')} |`);
  });
  for (const [m, r] of modes) {
    const t = r.turns;
    const last = t.filter((x) => x.est <= r.est_at_questions).at(-1);
    out.push('', `**${m} growth**: ${t.length} turns, median turn ${f1(med(t.map((x) => x.ms)) / 1000)} s, prompt at the target ${k(last?.prompt_tokens)} tokens` +
      (m === 'meta' ? `, swaps ${t.filter((x) => x.swap).length}, jobs ${t.filter((x) => x.job).length}, time waiting for jobs ${Math.round(t.reduce((a, x) => a + x.job_wait_ms, 0) / 1000)} s, largest prompt ${k(Math.max(...t.map((x) => x.prompt_tokens)))}` : ''));
  }
  const states = meta?.meta_conv?.states || [];
  if (states.length) {
    const by = (kind) => states.filter((s) => s.kind === kind);
    out.push('', `**Compaction jobs** (${states.length}): ` + ['P', 'I'].map((kd) => `${kd} ×${by(kd).length}, median ${f1(med(by(kd).map((s) => s.job_ms)) / 1000)} s, state ${k(med(by(kd).map((s) => s.tokens)))} tokens`).join('; ') +
      `; backends ${[...new Set(states.map((s) => s.backend))].join(', ')}`);
  }
  out.push('');
}
// ---- real benchmarks (graded files: results/real_<mode>_<set>.graded.jsonl)
const graded = (mode, set) => {
  try { return fs.readFileSync(new URL(`real_${mode}_${set}.graded.jsonl`, dir), 'utf8').trim().split('\n').filter(Boolean).map((l) => JSON.parse(l)); } catch { return []; }
};
const mean = (a) => (a.length ? a.reduce((x, y) => x + y, 0) / a.length : null);
const pct = (x) => (x == null ? '–' : `${Math.round(x * 100)}%`);
const prompt = (r) => (r.usage ? (r.usage.input_tokens || 0) + (r.usage.cache_read_input_tokens || 0) : null);
const row = (label, rs) => `| ${label} | ${rs.length} | ${pct(mean(rs.map((r) => r.score)))} | ${f1(med(rs.map((r) => r.ms)) / 1000)} s | ${f1(med(rs.map((r) => r.ttft_ms)) / 1000)} s | ${k(med(rs.map(prompt)))} | ${rs[0]?.mode === 'meta' ? `${f1(mean(rs.map((r) => r.memory_calls || 0)))} | ${f1(med(rs.map((r) => r.ingest?.ms)) / 1000)} s, ${f1(mean(rs.map((r) => r.ingest?.jobs || 0)))} jobs` : '– | –'} | ${rs.filter((r) => r.error).length} |`;
const head = ['| | n | score | median time | median TTFT | median prompt | memory calls / q | compaction (ingest) | errors |', '| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |'];
const lmeRaw = graded('raw', 'lme_s'), lmeMeta = graded('meta', 'lme_s'), lmeMeta2 = graded('meta2', 'lme_s'), lmeMeta3 = graded('meta3', 'lme_s'), lmeMeta5 = graded('meta5', 'lme_s');
if (lmeRaw.length || lmeMeta.length) {
  out.push('## 4. LongMemEval_S (~110k-token chat histories; official judge prompts, Qwen3.8 as judge)\n', ...head);
  out.push(row('raw (whole history → Thor)', lmeRaw), row('meta v1 (the proxy)', lmeMeta));
  if (lmeMeta2.length) out.push(row('meta v2 (lookup nudge, fact updates, round fix)', lmeMeta2));
  if (lmeMeta3.length) out.push(row('meta v3 (v2 + speculative synthetic rollout)', lmeMeta3));
  if (lmeMeta5.length) out.push(row('meta v5 (v4 + facts archive + digest)', lmeMeta5));
  out.push('', '| ability | raw | meta v1 | meta v2 | meta v3 | meta v5 |', '| --- | ---: | ---: | ---: | ---: | ---: |');
  for (const ab of ['IE', 'MR', 'TR', 'KU', 'ABS']) {
    const a = lmeRaw.filter((r) => r.ability === ab), b = lmeMeta.filter((r) => r.ability === ab), c2 = lmeMeta2.filter((r) => r.ability === ab), c3 = lmeMeta3.filter((r) => r.ability === ab), c5 = lmeMeta5.filter((r) => r.ability === ab);
    out.push(`| ${ab} | ${pct(mean(a.map((r) => r.score)))} (${a.length}) | ${pct(mean(b.map((r) => r.score)))} (${b.length}) | ${pct(mean(c2.map((r) => r.score)))} (${c2.length}) | ${pct(mean(c3.map((r) => r.score)))} (${c3.length}) | ${pct(mean(c5.map((r) => r.score)))} (${c5.length}) |`);
  }
  const both = lmeMeta.filter((m) => lmeRaw.some((r) => r.id === m.id));
  const agree = both.filter((m) => lmeRaw.find((r) => r.id === m.id).score === m.score).length;
  out.push('', `Same verdict on ${agree} of ${both.length} questions answered in both modes.`, '');
}
const lmeM = graded('meta', 'lme_m'), lmeM2 = graded('meta2', 'lme_m'), lmeM4 = graded('meta4', 'lme_m');
if (lmeM.length || lmeM2.length) {
  out.push('### LongMemEval_M (~1.6M-token histories, ~9× the Thor window: meta only)\n', ...head, row('meta v1', lmeM), row('meta v2 (+ compactor output fix)', lmeM2));
  if (lmeM4.length) out.push(row('meta v4 (+ state budget: shrink pass, emergency trim)', lmeM4));
  for (const r of lmeM4) out.push(`- v4 ${r.type}: ${r.score ? '✅' : '❌'} ${f1(r.ms / 1000)} s, ingest ${f1(r.ingest?.ms / 60000)} min / ${r.ingest?.jobs} jobs, ${r.memory_calls} memory calls${r.error ? ' — ' + r.error.slice(0, 120) : ''}`);
  for (const r of lmeM2) out.push(`- v2 ${r.type}: ${r.score ? '✅' : '❌'} ${f1(r.ms / 1000)} s, ingest ${f1(r.ingest?.ms / 60000)} min / ${r.ingest?.jobs} jobs, ${r.memory_calls} memory calls${r.error ? ' — ' + r.error.slice(0, 120) : ''}`);
  for (const r of lmeM) out.push(`- ${r.type}: ${r.score ? '✅' : '❌'} ${f1(r.ms / 1000)} s, ingest ${f1(r.ingest?.ms / 60000)} min / ${r.ingest?.jobs} jobs, ${r.memory_calls} memory calls`);
  out.push('');
}
const mRaw = graded('raw', 'mrcr'), mMeta = graded('meta', 'mrcr'), mMeta2 = [...graded('meta2', 'mrcr'), ...graded('meta2', 'mrcr_beyond')], mMeta3 = graded('meta3', 'mrcr');
if (mRaw.length || mMeta.length) {
  out.push('## 5. OpenAI MRCR, 2 needles (reproduce an earlier answer verbatim; official SequenceMatcher score)\n', ...head);
  out.push(row('raw, within the window (55–105k)', mRaw.filter((r) => r.phase === 'window')), row('meta v1, within the window', mMeta.filter((r) => r.phase === 'window')));
  if (mMeta2.length) out.push(row('meta v2, within the window', mMeta2.filter((r) => r.phase === 'window')));
  out.push(row('meta v1, past the window (290k–890k)', mMeta.filter((r) => r.phase === 'beyond')));
  if (mMeta2.length) out.push(row('meta v2, past the window (290k–890k)', mMeta2.filter((r) => r.phase === 'beyond')));
  if (mMeta3.length) out.push(row('meta v3, within the window', mMeta3.filter((r) => r.phase === 'window')), row('meta v3, past the window (290k–890k)', mMeta3.filter((r) => r.phase === 'beyond')));
  out.push('');
}
const lcRaw = graded('raw', 'locomo'), lcV2 = graded('meta2', 'locomo'), lcV2b = graded('meta2b', 'locomo'), lcV3 = graded('meta3', 'locomo'), lcV3d = graded('meta3d', 'locomo'), lcV5 = graded('meta5', 'locomo'), lcV6a = graded('meta6a', 'locomo');
if (lcRaw.length || lcV2.length || lcV3.length) {
  // only questions of the 148-question subset that every finished mode answered
  const ids = [lcRaw, lcV2, lcV2b, lcV3, lcV3d, lcV5, lcV6a].filter((x) => x.length).map((x) => new Set(x.map((r) => r.id))).reduce((a, b) => new Set([...a].filter((i) => b.has(i))));
  const keep = (rs) => rs.filter((r) => ids.has(r.id));
  out.push('## 6. LoCoMo (10 multi-session chats, 14–26k tokens; 148 stratified questions; compaction forced on with low thresholds; generous LLM judge)\n', ...head);
  out.push(row('raw (whole chat → Thor)', keep(lcRaw)), row('meta v2', keep(lcV2)), ...(lcV2b.length ? [row('meta v2, repeat (fresh store, other Thor): noise', keep(lcV2b))] : []), row('meta v3 (+ speculative synthetic rollout)', keep(lcV3)), ...(lcV3d.length ? [row('meta v3d (rollout, digest section only)', keep(lcV3d))] : []), ...(lcV5.length ? [row('meta v5 (v4 + facts archive + digest)', keep(lcV5))] : []), ...(lcV6a.length ? [row('meta v6a (v5 + search hits show ~400 characters, not ~25)', keep(lcV6a))] : []));
  out.push('', '| category | raw | meta v2 | meta v2 repeat | meta v3 | meta v3d | meta v5 |' + (lcV6a.length ? ' meta v6a |' : ''), '| --- | ---: | ---: | ---: | ---: | ---: | ---: |' + (lcV6a.length ? ' ---: |' : ''));
  for (const c of ['single-hop', 'multi-hop', 'temporal', 'open-domain', 'adversarial']) {
    const cell = (rs) => { const x = keep(rs).filter((r) => r.ability === c); return `${pct(mean(x.map((r) => r.score)))} (${x.length})`; };
    out.push(`| ${c} | ${cell(lcRaw)} | ${cell(lcV2)} | ${cell(lcV2b)} | ${cell(lcV3)} | ${cell(lcV3d)} | ${cell(lcV5)} |${lcV6a.length ? ` ${cell(lcV6a)} |` : ''}`);
  }
  const disc = (a, b) => { const m = new Map(keep(b).map((r) => [r.id, r.score])); let w = 0, l = 0; for (const r of keep(a)) { if (!m.has(r.id)) continue; if (r.score > m.get(r.id)) w++; else if (r.score < m.get(r.id)) l++; } return `${w} vs ${l}`; };
  out.push('', `Questions one run got right and the other wrong: v2 vs raw ${disc(lcV2, lcRaw)}; v3 vs v2 ${disc(lcV3, lcV2)}${lcV2b.length ? `; v2 repeat vs v2 ${disc(lcV2b, lcV2)} (the noise floor)` : ''}${lcV3d.length ? `; v3d vs v2 ${disc(lcV3d, lcV2)}` : ''}${lcV5.length ? `; v5 vs v2 ${disc(lcV5, lcV2)}` : ''}${lcV6a.length ? `; v6a vs v5 ${disc(lcV6a, lcV5)}` : ''}.`);
  out.push('');
}
// ---- contamination probe: the same questions with no conversation at all
const ncL = graded('nocontext', 'locomo'), ncS = graded('nocontext', 'lme_s');
if (ncL.length || ncS.length) {
  out.push('## 7. Contamination probe: the questions alone, no conversation (raw, thor01)\n',
    'If the model had memorised the benchmark, it would score well here. Expected without memorisation: ~0, except',
    'questions whose correct answer is "not mentioned" (LoCoMo adversarial, LongMemEval abstention).\n',
    '| set | n | score without context | with context (raw) |', '| --- | ---: | ---: | ---: |');
  if (ncS.length) out.push(`| LongMemEval_S | ${ncS.length} | ${pct(mean(ncS.map((r) => r.score)))} | ${pct(mean(lmeRaw.map((r) => r.score)))} |`);
  if (ncL.length) {
    out.push(`| LoCoMo | ${ncL.length} | ${pct(mean(ncL.map((r) => r.score)))} | ${pct(mean(lcRaw.map((r) => r.score)))} |`);
    for (const c of ['single-hop', 'multi-hop', 'temporal', 'open-domain', 'adversarial']) {
      const x = ncL.filter((r) => r.ability === c), y = lcRaw.filter((r) => r.ability === c);
      out.push(`| LoCoMo ${c} | ${x.length} | ${pct(mean(x.map((r) => r.score)))} | ${pct(mean(y.map((r) => r.score)))} |`);
    }
  }
  if (ncS.length) {
    for (const ab of ['IE', 'MR', 'TR', 'KU', 'ABS']) {
      const x = ncS.filter((r) => r.ability === ab), y = lmeRaw.filter((r) => r.ability === ab);
      if (x.length) out.push(`| LongMemEval ${ab} | ${x.length} | ${pct(mean(x.map((r) => r.score)))} | ${pct(mean(y.map((r) => r.score)))} |`);
    }
  }
  out.push('');
}
console.log(out.join('\n'));
