Inherited from localmaxxing: notes of 2026-12-03 and 04, from before the fork of 2026-12-12. They speak of localmaxxing's
`memory` tool, its archive, its digest and its episode index. uncursed has none of them (README.md, DESIGN.md), and
the concept that came out of these notes is `/containers/localinfer/cursed/CONCEPT.md`.

# cursed: notes (iterating; only what is under "Decided" is settled)

## The idea (from the user, 2026-12-03)

- A second deployment mode next to `QFN-3.8-MCTX-100m`: `QFN-3.8-…-cursed` (name open).
- Long-term memory, preserved across sessions.
- A decision model helps with the lookup nudge.

## Decided

- cursed goes by **API key**.

## Open: what "by API key" covers

- (a) memory scope: every session sent with the same key shares one long-term memory;
- (b) mode switch: a key is configured as cursed, no second model name in the router;
- (c) both.

Known so far:

- thor-router forwards `x-api-key` / `authorization` unchanged. They are not in its hop-by-hop list and are
  only redacted in captures (`router-rs/crates/thor-router/src/proxy.rs`, `capture.rs`). localmaxxing should therefore
  see the client's key. Not yet checked with a live request.
- Store only a hash of the key, never the key itself, in the db or the logs.
- One key per machine or user means "everything I do" shares memory, subagents included. A separate key per
  project or tool would give a separation knob for free.

## Why (what it should fix)

- Each Claude Code session starts from zero today. A conversation is keyed by the session header (+ agent
  header), or else by a hash of the system prompt + first message (`app.rs` `conv_key`). The memory tool searches
  only the current conversation.
- In LoCoMo v5 the model answered without a lookup (Tim: "German" with 0 memory calls; it was the violin), and
  three trick questions were answered from a nearby fact. Memory calls per question fell from 3.7 (v2) to 2.8 (v5).

## First sketch (Claude, draft, not agreed)

```
new user message ──► decision call (same Qwen, same Thor, warm prefix reused)
                       "does this need a lookup? which words?"
                       ├─ no  → forward as usual
                       └─ yes → localmaxxing searches itself:
                                 this session + long-term memory of the key
                                 → hits added as a note to the message
```

- Estimated cost: 1–3 s per user message, not measured. Only on the user's own messages, not on tool results.
- The note goes at the end (the latest message), so the frozen warm block stays cached.

## Sketch v2 (user, 2026-12-03; replaces the lookup gate above)

- The decision model is **not** a lookup gate. It **selects from a set of categories / buckets**.
- **Offline memory management runs on the second Thor.**
- **Inject: nudge + index + ??**

Claude's reading of it (to iterate):

```
                     thor01 (answers)                          thor02 (memory)
user msg ──► localmaxxing ───────────────────────────────►  select: the key's bucket catalog (cached prefix)
                │                                             + latest message → "buckets 3, 17"
                │◄──────────────── 3, 17 ─────────────────────┘
                ├─ appended to the latest message:
                │    nudge  "relevant: #3 auth refactor, #17 Thor tuning → memory(topic=…)"
                │    index  entries of #3 / #17, one dated line each
                │    ??     proposal: the current state of #3 / #17, only facts still valid, dated
                │           + "nothing in memory about X" when a named thing has no hits
                └─► thor01 answers

background on thor02, all day: session end / compaction → extract facts → sort into buckets
   → keep / duplicate / stale against the bucket → rebuild the bucket's state card + the catalog
```

- **Selection is classification over a small label set**, so it's easier than "do I need to look up?". It doesn't
  rely on the model knowing what it doesn't know.
- On thor02 the catalog is a stable cached prefix per key, so each selection only prefills the new message.
  Estimated well under 2 s; not measured.
- A wrong bucket means a miss. Mitigations: always add the plain keyword hits too (deterministic, ms); the model keeps
  its memory tool.
- Selection can be measured offline: does the chosen bucket hold LongMemEval's `has_answer` turn?

Open:

- **Buckets:** fixed types (preferences, people, decisions, bugs, infra, todo…)? Or topics that grow out of the
  digest, merged by the memory Thor? Or type × topic? How many fit in the catalog prompt (~100–300 one-liners = a few
  thousand tokens)?
- **thor02 by day:** memory only, which halves serving? Or "memory first, overflow serving", a router change?
- **What "??" is.**

## Sketch v3 (user, 2026-12-03): offline builds recent memory, sorts into the archive, updates the selector prompt

```
offline (thor02):
  new sessions ──► recent memory     what's going on lately: current state, open loops, last decisions
                     │ settles / ages out
                     ▼
                   archive           buckets (type × topic?), facts marked valid / stale
                     │
                     ▼
                   selector prompt   bucket catalog: one line per bucket + what goes where (+ examples?)

online, per user message (selector prompt cached on thor02):
  selector prompt + message → buckets → inject nudge + index (+ ??)
```

Claude's notes on it:

- **The offline job "compiles" three things:** recent memory, archive, selector prompt. The selector improves just by
  rebuilding its prompt, with no training.
- **Recent memory can ride in the warm block:**
  - localmaxxing rebuilds the warm block at every swap anyway, and the prefix cache is cold then regardless.
  - Refreshing recent memory there costs no extra cache misses.
  - A new session gets it from its first request.
  - Between swaps it can be a few hours old.
- **Learning signal for the selector, free from logs:**
  - If the model calls `memory(topic=Y)` after the selector didn't pick Y, that's a selection miss.
  - The offline job could fix bucket descriptions or add that case as an example.
- **Open:**
  - Is "??" = recent memory? (user: yes)

### Recent → archive (user, 2026-12-03)

Leaning "once it stops changing". Or, cursed: **when the decision model says.**

Claude: they combine well.

- **The decision model labels the item:**
  - The offline sorter already reads every item to pick its bucket.
  - The same call can also label it `active` or `settled`, with a reason: resolved / superseded / no change for N
    sessions.
  - No reason, no archiving.
- **Mistakes are cheap:**
  - A new mention of an archived subject moves it back to recent automatically. That's a deterministic rule, not
    a model call.
  - An open bug archived too early comes back the moment it comes up again.
- **One decision model, three offline jobs:**
  - Sort into buckets.
  - Decide recent vs archive.
  - Write the selector catalog.
- **One shared learning signal for all three:**
  - The model looks up something the selector skipped.
  - Or an archived item gets pulled back.
- **Logging:** every archiving decision is logged with its reason, so it can be audited.

## Also without cursed? (user, 2026-12-04: "could also benefit a non-cursed deployment where the archive is not preserved")

Claude: yes. Almost everything above works per conversation too. Cursed then just adds persistence and the key.

- **Carries over unchanged:**
  - The selector + nudge + index on every user message.
  - The active / settled split decided by the decision model, with a reason and reactivation on a new mention.
  - Filtering stale facts out of what gets injected.
  - The learning signal (selector miss, archived item pulled back), within the conversation.
- **Changes:**
  - "Offline" runs at swap or in the background while the conversation is still live, not at night. (User: the same
    goes for cursed; see "When the memory jobs run" below.)
  - Recent memory ≈ today's warm-block state. The new parts are the selector and the decided split.
  - It only kicks in after a conversation's first swap. Before that, everything is still in the window.
- **Only cursed adds:**
  - Scope by key (hash).
  - Memory that outlives the conversation.
  - Recent memory from the first request of a new session.
  - Adjudication across sessions.
  - Harvesting short sessions that never swap (an idle trigger, see below).
  - Wipe / edit per key.
  - Labels for other projects.
- **Measuring:**
  - LoCoMo and LongMemEval_S are single conversations, so the per-conversation version can be tested with the
    existing benches, against v6a. Cursed can't be.
  - LME_S v5 is already at 97% (30 q), so there is little headroom there. Recall on `has_answer` turns is the better
    yardstick.
- **Proposed order (one change per step):**
  1. Selector + nudge per conversation, vs v6a.
  2. Decided recent / archive split + stale filter at swap. LME knowledge-update questions.
  3. Cursed: persist by key, plus the cross-session test (LME_S split into one conversation per session).

## When the memory jobs run (user, 2026-12-04: "also in cursed this can't wait for the night")

Session at 14:00, next one at 14:30: the second one must already know what happened in the first. So the jobs run by
day, soon after the events, not in a night batch.

Claude's reading:

- **What the research actually warns against is inline overwrites in the request path, not daytime work.** Mem0
  dropped overwriting during the request. A job a few minutes later, outside any request, is fine.
- **Triggers (event driven, on thor02):**
  - A swap in a conversation.
  - A conversation goes idle (no request for N minutes). Claude Code sends no "session ended", and short sessions
    that never swap must still reach memory.
  - A new session for the key starts: it gets the newest finished recent memory. If a job is still running, it gets
    the version before that.
- **Buckets make the daytime work cheap:**
  - A new item is only checked against its own bucket (duplicate? replaces something? reactivates something?), not
    against the whole memory.
  - That keeps each job small: extract → pick a bucket → adjudicate within the bucket → update recent memory.
  - Production digests take 11–76 s today, so a new session should see the previous one within minutes. Not
    measured for this job.
- **Load:** thor02 is daytime compute. Jobs wait until thor02 is idle (the bench scripts already do this) and run one
  at a time.
- **Left for idle times or a night, if needed at all:**
  - Re-bucketing: merging or splitting buckets.
  - Rewriting the selector catalog from the miss log.
  - Re-checking old decisions against their sources.
  - None of these is urgent; a day-old catalog is fine.
- **Open:**
  - N for "idle".
  - Whether the catalog should be updated incrementally (new bucket → new line) instead of being rewritten.

## Open questions

- What goes into long-term memory: digest timelines, facts archive, the episode index, raw messages? Maybe
  distilled items across sessions, plus a raw search on demand.
- Stale facts: last week's "bug X still open". Every hit shows its date and session; does the newer one win?
- Decision model:
  - What does it output: yes/no plus search words, or something else?
  - Before the answer, or a check after it ("does this answer rest on something not looked up?", premise check)?
  - Every user message, only questions, or also mid agent loop?
- Note or nudge: add the hits, or only tell the model what to look up?
- Forgetting: how to wipe or edit one key's memory.
- Load on the Thors (daytime compute) from decision calls and cross-session search.
- Name.

## Test ideas

- Decision step alone: LoCoMo + LongMemEval_S against v6a (one change).
- Cross-session memory: split each LongMemEval_S history into one conversation per session (same key), and ask
  the question in a fresh conversation. Neither today's meta model nor raw can answer that.
- Isolation: memory of key A never shows up under key B (e2e test).

## Research (2026-12-03): `reports/Agent memory decisions and reconciliation.md`

What changes the sketch above (sources are in the report; many are 2026 preprints):

- **Daytime system 1:**
  - Don't use it to decide *whether* to look up. A gate based on the model's own confidence is close to random
    exactly when the model is overconfident, which is our failure.
  - Always retrieve, run by the proxy, at no LLM cost: deterministic queries, ~5 dated hits at the prompt tail.
  - Add an explicit "0 matches for X" line. With only negative evidence retrieved, abstention reached 100% in one study.
  - Optional: a one-token "is the answer stated?" check off the cached prefix, then a second query round only on NO.
- **The hard part is stale facts in view, not missing facts:**
  - A 14B Qwen fell from 98% to 33% when old versions of a fact sat in its top 5, even with the newest first.
  - Sorting by time alone made it worse. Superseded items must be filtered out.
- **Reconciliation:**
  - Nobody overwrites inline any more (Mem0 dropped it in Apr 2026). The pattern now is add-only by day, then
    adjudicate at night.
  - At night, label items KEEP / DUPLICATE / STALE / UNKNOWN, check each change against the cited raw message, and
    stamp items invalid instead of deleting them (Graphiti / CUPMem / TEPA / Anthropic dreaming).
  - Graphiti's guardrails fit "bug X still open": no contradiction from recency or dated snapshots alone.
- **Scope:** the key alone is too coarse. Validity should be keyed by (key, project, subject, attribute), and hits
  from another project should be labelled with their project.
- **Forgetting by age:** no evidence it helps. Retire by evidence instead. Use access counts only to choose what goes
  into the always-injected profile.
- **Search index:**
  - Split long messages into 256–512-token units.
  - Expand the search keys with extracted facts and category words, and return the original text.
  - A small embedder fused with BM25 by RRF fixes "video game" → "Xeonoblade", which no query writer can.
- **Measuring:**
  - LoCoMo can't test cursed: it has no knowledge-update questions and a ~93.6% answer-key ceiling.
  - Our noise means LoCoMo changes under ~±5.5 points can't be told apart from noise.
  - Measure retrieval changes as recall on LongMemEval `has_answer` turns, which is deterministic.

## Related results

- The speculative rollout (v3) showed no anticipation signal: speculation about the next steps did not make
  the real next steps more likely (REPORT §7). The decision step is different: it reacts to a question that is
  already there and does not predict anything.
