# Changelog

## 0.2.0 (27 November 2026): ask before you build

- **Ask before you build:** new `review_flow_plan` tool. Before flows are proposed from a story or from reading the
  producers and consumers, it lists the questions a careful tester would ask, each with why it matters and the words
  that raised it. `/integration-check` now starts with it, shows the questions and waits for answers; if you say to
  go ahead anyway, each open question is written as a `# OPEN QUESTION:` comment next to the step it affects and
  listed in the report. Time limits are never lengthened to make a flow pass.
- **Shared rules,** ported verbatim from k11 API Functional QA 0.2.2 (identical to k11 Playwright QA 0.4.2 and k11
  Selenium QA 0.3.1) and tested against the same byte-identical `tests/fixtures/review_cases.json`: missing acceptance
  criteria, outcomes that can't be checked, no role, untestable words, limits without numbers, no failure path,
  missing preconditions, and (with `context`) undefined terms.
- **Integration rules:**
  - `time-limit`: a consumer effect with no time limit ("eventually", "soon", or nothing);
  - `dead-letter`: a bad or failing message with no retry count, dead-letter topic or dead-letter payload;
  - `duplicate`: publishing or redelivery with no answer for what a duplicate message should do;
  - `ordering`: several events for the same key with no ordering rule;
  - `batch`: a batch job with no trigger or schedule, or no expected row counts;
  - `contract-mismatch`: with an AsyncAPI contract (2.x or 3.x; default: `asyncapi:` in `integration.yaml`), a topic,
    event or payload field the contract doesn't have.

## 0.1.0 (16 November 2026)

- First release: integration flows (`tests/integration/*.yaml`) that combine HTTP calls and database checks
  (shared with k11 API Functional QA: environments, auth, fixtures, cleanup) with message and job steps:
  `listen`, `publish`, `expect_message` / `expect_no_message` (JSON-path, key and header matching, time limits,
  the closest message when nothing matches), `run_job` (a command without a shell, or an HTTP job with polling)
  and `wait_until` (poll a SELECT or GET until it holds).
- Brokers: Apache Kafka (`[kafka]` extra) and an in-process broker for tests. AsyncAPI payload checks.
- Publishing and jobs only where writes are allowed; protected (production-named) topics are never published to.
- Demo K11 Shop with switchable bugs (consumer, dead-letter queue, non-idempotent job); CI runs it on a real Kafka.
- MCP tools, CLI for CI, `/integration-check` command; `integration-report.json` is read by k11 Release Gate.
