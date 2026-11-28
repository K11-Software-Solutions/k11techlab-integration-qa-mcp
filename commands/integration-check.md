---
description: Run the integration flows (API, Kafka, batch jobs, database) and explain what broke
argument-hint: "[environment] [flow paths or tags] [or a user story / integration path to cover]"
---

Test how this system's parts work together with the integration-qa MCP tools, and explain the result.

Input: $ARGUMENTS

1. **Ask before you build.** Before proposing any flow, call `review_flow_plan` with the user story or a short
   description of the integration path (the producer, the topic, each consumer's effect, the dead-letter queue, the
   job), plus the AsyncAPI contract if there is one. If `ready` is false, show the questions, each with its `why` and
   `quote`, then **stop and wait for answers**. Don't pick time limits, dead-letter topics, retry counts, what a
   duplicate message should do or what the consumer must change in the database yourself. Add the answers to the
   description and call `review_flow_plan` again. If the user says to go ahead without answering, write each open
   question as a `# OPEN QUESTION: ...` YAML comment next to the step it affects (for example above the
   `expect_message` whose `within:` it is about), and list them all in the report.
2. Call `integration_config`. Use a test environment; publishing and jobs are refused where writes are not allowed and on protected topics. Never try to get around that, and never point a broker at production.
3. If there are no flows yet, read the code that produces and consumes messages (producers, consumers, listeners, job schedulers), run step 1 on what you found, and then propose flows for the riskiest paths using the agreed answers: an event is published with the right payload, each consumer does its work (check the database with `wait_until`), unreadable messages go to the dead-letter queue, a duplicate message or a retried job does not double-count. Use `watch_topic` to learn message shapes. Ask before writing files.
4. Call `run_integration_tests` (with the environment, paths or tags given).
5. For each failing flow, say which part of the chain broke, in order: the API call, the event (missing, or the closest message and how it differed), the consumer's effect in the database, the dead-letter queue, the job. Quote the evidence: the matched or closest message, the query result, the job output.
6. Say what was not covered: topics with no flow, jobs never run, no AsyncAPI contract, and every `# OPEN QUESTION:` still in the flows.

Never lengthen time limits, loosen a match or delete a step just to make a flow pass; a slow consumer is a finding.
