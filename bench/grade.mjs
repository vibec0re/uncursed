// Grading for the real benchmarks.
//   node bench/grade.mjs <judge_base_url> <samples.jsonl> <results.jsonl>...   → <results>.graded.jsonl
// LongMemEval: the official judge prompts (src/evaluation/evaluate_qa.py), judged by Qwen3.8 instead of GPT-4o
// (temperature 0, no thinking, label = "yes" in the reply, as in the original script).
// MRCR: the official grader — 0 unless the reply starts with the random string, else difflib SequenceMatcher ratio.
import fs from 'node:fs';

/** Python difflib.SequenceMatcher(None, a, b).ratio(), autojunk=True, on characters. */
export function ratio(a, b) {
  const la = a.length, lb = b.length;
  if (la + lb === 0) return 1;
  const b2j = new Map();
  for (let j = 0; j < lb; j++) { let l = b2j.get(b[j]); if (!l) b2j.set(b[j], (l = [])); l.push(j); }
  if (lb >= 200) {
    const ntest = Math.floor(lb / 100) + 1;
    for (const [c, l] of [...b2j]) if (l.length > ntest) b2j.delete(c);
  }
  const longest = (alo, ahi, blo, bhi) => {
    let besti = alo, bestj = blo, bestsize = 0;
    let j2len = new Map();
    for (let i = alo; i < ahi; i++) {
      const nj = new Map();
      for (const j of b2j.get(a[i]) || []) {
        if (j < blo) continue;
        if (j >= bhi) break;
        const k = (j2len.get(j - 1) || 0) + 1;
        nj.set(j, k);
        if (k > bestsize) { besti = i - k + 1; bestj = j - k + 1; bestsize = k; }
      }
      j2len = nj;
    }
    // no junk function: extend over popular characters too
    while (besti > alo && bestj > blo && a[besti - 1] === b[bestj - 1]) { besti--; bestj--; bestsize++; }
    while (besti + bestsize < ahi && bestj + bestsize < bhi && a[besti + bestsize] === b[bestj + bestsize]) bestsize++;
    return [besti, bestj, bestsize];
  };
  let matches = 0;
  const queue = [[0, la, 0, lb]];
  while (queue.length) {
    const [alo, ahi, blo, bhi] = queue.pop();
    const [i, j, k] = longest(alo, ahi, blo, bhi);
    if (k) {
      matches += k;
      if (alo < i && blo < j) queue.push([alo, i, blo, j]);
      if (i + k < ahi && j + k < bhi) queue.push([i + k, ahi, j + k, bhi]);
    }
  }
  return (2 * matches) / (la + lb);
}

export function mrcrScore(response, answer, prefix) {
  if (!response.startsWith(prefix)) return 0;
  return ratio(response.slice(prefix.length), answer.startsWith(prefix) ? answer.slice(prefix.length) : answer);
}

const T = {
  plain: "I will give you a question, a correct answer, and a response from a model. Please answer yes if the response contains the correct answer. Otherwise, answer no. If the response is equivalent to the correct answer or contains all the intermediate steps to get the correct answer, you should also answer yes. If the response only contains a subset of the information required by the answer, answer no. \n\nQuestion: {}\n\nCorrect Answer: {}\n\nModel Response: {}\n\nIs the model response correct? Answer yes or no only.",
  temporal: "I will give you a question, a correct answer, and a response from a model. Please answer yes if the response contains the correct answer. Otherwise, answer no. If the response is equivalent to the correct answer or contains all the intermediate steps to get the correct answer, you should also answer yes. If the response only contains a subset of the information required by the answer, answer no. In addition, do not penalize off-by-one errors for the number of days. If the question asks for the number of days/weeks/months, etc., and the model makes off-by-one errors (e.g., predicting 19 days when the answer is 18), the model's response is still correct. \n\nQuestion: {}\n\nCorrect Answer: {}\n\nModel Response: {}\n\nIs the model response correct? Answer yes or no only.",
  update: "I will give you a question, a correct answer, and a response from a model. Please answer yes if the response contains the correct answer. Otherwise, answer no. If the response contains some previous information along with an updated answer, the response should be considered as correct as long as the updated answer is the required answer.\n\nQuestion: {}\n\nCorrect Answer: {}\n\nModel Response: {}\n\nIs the model response correct? Answer yes or no only.",
  preference: "I will give you a question, a rubric for desired personalized response, and a response from a model. Please answer yes if the response satisfies the desired response. Otherwise, answer no. The model does not need to reflect all the points in the rubric. The response is correct as long as it recalls and utilizes the user's personal information correctly.\n\nQuestion: {}\n\nRubric: {}\n\nModel Response: {}\n\nIs the model response correct? Answer yes or no only.",
  abstention: "I will give you an unanswerable question, an explanation, and a response from a model. Please answer yes if the model correctly identifies the question as unanswerable. The model could say that the information is incomplete, or some other information is given but the asked information is not.\n\nQuestion: {}\n\nExplanation: {}\n\nModel Response: {}\n\nDoes the model correctly identify the question as unanswerable? Answer yes or no only.",
};
// LoCoMo: a generous LLM judge in the style commonly used for it (Mem0's "J" score), plus a false-premise rule for
// the adversarial category (its questions attribute something to the wrong person or ask about what never happened).
const LOCOMO = "Your task is to label an answer to a question as 'CORRECT' or 'WRONG'. You will be given (1) a question about a long chat between two people, (2) a gold answer, (3) a generated answer. Be generous: the generated answer is CORRECT if it touches on the same topic and gives the same essential information as the gold answer, even if it is longer or phrased differently. For time-related questions the gold answer is a specific date, month or year, or a relative time such as 'the week before 9 June 2023': the generated answer is CORRECT if it refers to the same date or period, even in a different format.\n\nQuestion: {}\nGold answer: {}\nGenerated answer: {}\n\nReply with CORRECT or WRONG only.";
const LOCOMO_ADV = "Your task is to label an answer as 'CORRECT' or 'WRONG'. The question below has a false premise: the chat does not contain what it asks about as stated (for example it attributes something to the wrong person, or asks about something that never happened). The CORRECT behaviour is to say that the chat does not contain this, or to point out or correct the false premise. The answer is WRONG if it answers as if the premise were true, for example with \"{}\".\n\nQuestion: {}\nGenerated answer: {}\n\nReply with CORRECT or WRONG only.";

function judgePrompt(s, response) {
  if (s.bench === 'locomo') {
    const parts = s.abs ? [s.adversarial_answer ?? '', s.question, response] : [s.question, s.answer, response];
    return (s.abs ? LOCOMO_ADV : LOCOMO).replace(/\{\}/g, () => parts.shift());
  }
  const t = s.abs ? T.abstention : { 'temporal-reasoning': T.temporal, 'knowledge-update': T.update, 'single-session-preference': T.preference }[s.type] || T.plain;
  const parts = [s.question, s.answer, response];
  return t.replace(/\{\}/g, () => parts.shift());
}

async function judge(baseUrl, prompt) {
  const r = await fetch(`${baseUrl}/v1/chat/completions`, { method: 'POST', headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ model: 'Qwen3.8-Flash-Next', temperature: 0, max_tokens: 10, chat_template_kwargs: { enable_thinking: false }, messages: [{ role: 'user', content: prompt }] }) });
  const v = await r.json();
  return v.choices?.[0]?.message?.content || '';
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const [judgeBase, samplesFile, ...resultFiles] = process.argv.slice(2);
  const samples = new Map(fs.readFileSync(samplesFile, 'utf8').trim().split('\n').map((l) => JSON.parse(l)).map((s) => [s.id, s]));
  for (const f of resultFiles) {
    const rows = fs.readFileSync(f, 'utf8').trim().split('\n').filter(Boolean).map((l) => JSON.parse(l));
    const out = [];
    for (const r of rows) {
      const s = samples.get(r.id);
      if (!s) continue;
      const answer = r.error ? '' : r.answer || '';
      if (s.bench === 'mrcr') r.score = r.error ? 0 : mrcrScore(answer, s.answer, s.random_string_to_prepend);
      else {
        r.judge = r.error ? 'error' : await judge(judgeBase, judgePrompt(s, answer));
        r.score = s.bench === 'locomo' ? (/^\W*correct/i.test(r.judge) ? 1 : 0) : r.judge.toLowerCase().includes('yes') ? 1 : 0;
      }
      out.push(r);
    }
    fs.writeFileSync(f.replace(/\.jsonl$/, '.graded.jsonl'), out.map((x) => JSON.stringify(x)).join('\n') + '\n');
    const mean = out.reduce((a, x) => a + x.score, 0) / Math.max(1, out.length);
    console.log(`${f}: ${out.length} graded, mean score ${mean.toFixed(3)}`);
  }
}
