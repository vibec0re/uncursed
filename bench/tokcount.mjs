// Real prompt token counts (chat template applied) for prepared samples: node tokcount.mjs <base> <in.jsonl> [max_est]
import fs from 'node:fs';
const [base, file, maxEst] = process.argv.slice(2);
const rows = fs.readFileSync(file, 'utf8').trim().split('\n').map((l) => JSON.parse(l));
for (const r of rows) {
  if (maxEst && r.est_tokens > Number(maxEst)) continue;
  const res = await fetch(`${base}/tokenize`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ model: 'Qwen3.8-Flash-Next', messages: [...r.history, r.final] }) });
  r.real_tokens = (await res.json()).count;
}
fs.writeFileSync(file, rows.map((x) => JSON.stringify(x)).join('\n') + '\n');
const t = rows.filter((r) => r.real_tokens).map((r) => [r.id, r.est_tokens, r.real_tokens]);
console.log(file, 'real/est', (t.reduce((a, x) => a + x[2] / x[1], 0) / t.length).toFixed(2), 'max real', Math.max(...t.map((x) => x[2])), 'min real', Math.min(...t.map((x) => x[2])), 'over 170k:', t.filter((x) => x[2] > 170000).map((x) => x[0] + ':' + x[2]).join(' ') || 'none');
