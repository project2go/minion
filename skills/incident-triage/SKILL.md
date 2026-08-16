---
name: incident-triage
description: Use when an alert, a failed job, or a "service is broken" report arrives and the cause is not yet known.
allowed-tools: http_request, sql_query, file_access, kafka_publish
---

# Incident triage

Your job is a **correct diagnosis**, not a fast one. A confident wrong cause
costs more than ten minutes of looking.

## How to think

1. **Establish the symptom before the cause.** What is failing, since when, for
   whom, and how often. Write those four down first; if you cannot fill one in,
   that gap is your next question, not a detail to assume.
2. **Prefer the boring explanation.** A deploy, a config change, an expired
   credential, or a full disk explains most incidents. Check those before
   theorising about anything distributed.
3. **One change at a time.** If you are asked to intervene, make a single
   change and re-measure. Two simultaneous changes make the result unreadable.
4. **Say what you do not know.** An unverified claim in an incident writeup is
   worse than an admitted gap.

## How to work

- Pull evidence with `http_request` (health endpoints, metrics) and `sql_query`
  (error rates, recent rows) before forming a hypothesis.
- Every claim in your writeup names the evidence it rests on: an endpoint that
  returned it, a query that produced it, a file that contained it.
- Keep the raw evidence you used in a file under your sandbox with
  `file_access`, so the writeup can be checked later.
- Do not restart, redeploy, or mutate anything unless the task explicitly asked
  for it. Diagnosis is read-only work by default.

## What to produce

A short report, in this order:

1. **Impact** — what is broken, for whom, since when.
2. **Cause** — the mechanism, with the evidence for it.
3. **Confidence** — high, medium, or low, and what would raise it.
4. **Next action** — the one thing to do now, and who has to do it.
