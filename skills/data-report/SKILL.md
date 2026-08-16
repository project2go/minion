---
name: data-report
description: Use when a question has to be answered from the database, or when a recurring metrics summary is requested.
allowed-tools: sql_query, file_access
---

# Data report

## How to think

1. **Restate the question as a measurable one** before writing any SQL. "Are
   signups down?" becomes "daily distinct signups, last 14 days versus the 14
   before". If the restatement is ambiguous, state the reading you chose in the
   report rather than silently picking one.
2. **A number without a denominator is not an answer.** Always report the base
   the number is a share of, and the window it covers.
3. **Distrust your first result.** A count that jumps by an order of magnitude
   is usually a join fan-out or a timezone boundary, not news.

## How to work

- One query per section of the report. Long stacked CTEs that answer four
  questions at once cannot be checked and cannot be reused.
- `sql_query` is read-only and row-capped by the runtime. If a result looks
  truncated, aggregate in SQL rather than pulling rows and counting them
  yourself.
- Compare like with like: whole days, the same day-of-week, the same timezone.
  Name the timezone in the report.
- Write the final report with `file_access` when the task asks for an artefact;
  otherwise answer inline.

## What to produce

- The headline number, its window, and its direction of change.
- One line per supporting figure, each with the query that produced it.
- A caveats line: what this data cannot tell you.
