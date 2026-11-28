"""Review a flow plan before writing integration flows from it: what would a careful tester ask first?

Proposing a flow from an unclear story doesn't remove the ambiguity; it hides it inside the flow, as guessed time
limits (`within:`, `wait_until`), a guessed dead-letter topic, a guessed answer to "what does a duplicate message
do?" and guessed database effects. Then the flow passes or fails for the wrong reason. This review finds the gaps
and turns each into a question for a person to answer, with the reason it matters and, where it applies, the exact
words that raised it.

The rules are deterministic (no LLM), so the same story always gets the same questions, and they can be tested.

Shared rules (review_story), ported verbatim from k11 API Functional QA. These match k11 Playwright QA, k11 Selenium
QA and k11 API Functional QA exactly; all of them test against the same cases in tests/fixtures/review_cases.json:

  outcome         a scenario has no observable result, or the result is vague ("works", "correctly")
  criteria        no acceptance criteria at all; the only "scenario" is the goal itself
  role            no user role (permissions and test accounts depend on it)
  vague-term      words a test can't check: fast, easy, many, appropriate, user-friendly...
  limit           a limit or threshold without a number ("up to", "maximum", "expires")
  failure-path    no scenario says what happens when things go wrong
  precondition    scenarios with actions but no starting state (who is signed in, what data exists)
  undefined-term  with context: a term the story relies on that the context never explains

Integration rules (review_integration), for what a flow across APIs, brokers, jobs and databases has to pin down:

  time-limit         a consumer effect with no time limit ("eventually", "soon", or nothing): how long may it take?
  dead-letter        a failure or bad message with no retry or dead-letter behaviour: retries, DLQ topic, payload
  duplicate          publishing or redelivery with no idempotency answer: what should a duplicate message do?
  ordering           several events for the same key: must they be processed in order, and what if they aren't?
  batch              a batch job with no trigger or schedule, or no expected row counts
  contract-mismatch  with an AsyncAPI contract: a topic, event or field the contract doesn't have
"""

from __future__ import annotations

import re
from typing import Any, Optional

# ---- story parsing (same formats as the other k11 QA tools) ---------------------------------------

STEP_RE = re.compile(r"^(given|when|then|and|but)\b[:\s]*(.*)$", re.I)


def parse_story(raw: str) -> dict[str, Any]:
    """As a <role>, I want <goal> so that <benefit>; Scenario/Given/When/Then; or acceptance-criteria bullets."""
    text = raw.replace("\r", "")
    story: dict[str, Any] = {"title": "", "scenarios": []}
    m = re.search(r"as an?\s+(.+?),?\s+i (?:want|need|would like)(?: to)?\s+(.+?)(?:,?\s+so that\s+(.+?))?(?:\.|\n|$)", text, re.I)
    if m:
        story["role"], story["goal"] = m.group(1).strip(), m.group(2).strip()
        if m.group(3):
            story["benefit"] = m.group(3).strip()
    t = re.search(r"^(?:title|story|feature)\s*:\s*(.+)$", text, re.I | re.M)
    first = next((ln for ln in text.split("\n") if ln.strip()), "User story")
    title = (t.group(1) if t else story.get("goal") or first).strip()
    story["title"] = title[:1].upper() + title[1:]

    current = None
    bullets: list[str] = []
    for line in (ln.strip() for ln in text.split("\n")):
        if not line:
            continue
        sc = re.match(r"^scenario(?: outline)?\s*:\s*(.+)$", line, re.I)
        if sc:
            current = {"name": sc.group(1).strip(), "steps": []}
            story["scenarios"].append(current)
            continue
        st = STEP_RE.match(re.sub(r"^[-*•]\s*", "", line))
        if st:
            if current is None:
                current = {"name": f"Scenario {len(story['scenarios']) + 1}", "steps": []}
                story["scenarios"].append(current)
            current["steps"].append({"keyword": st.group(1).capitalize(), "text": st.group(2).strip()})
            continue
        b = re.match(r"^(?:[-*•]|\d+[.)]|ac\s*\d+\s*[:.-])\s*(.+)$", line, re.I)
        if b and not re.match(r"^as an?\s", b.group(1), re.I):
            bullets.append(b.group(1).strip())
    if not story["scenarios"]:
        story["scenarios"] = [{"name": b, "steps": [{"keyword": "Check", "text": b}]} for b in bullets]
    if not story["scenarios"] and story.get("goal"):
        story["scenarios"] = [{"name": story["goal"], "steps": [{"keyword": "Check", "text": story["goal"]}]}]
    return story


# ---- shared rules (keep identical to k11 Playwright QA and k11 Selenium QA) -----------------------

VAGUE = [
    "fast", "quickly", "quick", "slow", "easy", "easily", "simple", "simply", "intuitive", "user-friendly", "user friendly",
    "seamless", "seamlessly", "many", "several", "some", "few", "large", "small", "appropriate", "appropriately",
    "properly", "correctly", "as needed", "as expected", "efficient", "efficiently", "reasonable", "secure", "robust",
    "and/or", "etc", "usually", "normally", "relevant", "nice", "better",
]
VAGUE_OUTCOME = re.compile(r"\b(works?|working|is successful|succeeds?|correctly|properly|as expected|is handled|handles it|is fine|is ok(ay)?)\b", re.I)
OBSERVABLE = re.compile(r'\b(see|sees|shown?|shows|display(s|ed)?|visible|message|redirect(s|ed)?|page|url|receives?|email|download(s|ed)?|disabled|enabled|error|text|title|heading|count|list|button|link|status|toast|banner|notification|"[^"]+")\b', re.I)
FAILURE = re.compile(r"\b(invalid|wrong|incorrect|error|fail(s|ed|ure)?|denied|forbidden|reject(s|ed)?|refuse[sd]?|declined|disallowed|blocked|unauthori[sz]ed|expired?|empty|missing|blank|not\b|no\b|cannot|can't|unknown|locked|timeout|offline|duplicate|too (long|many|short))\b", re.I)
LIMIT = re.compile(r"\b(up to|at most|at least|maximum|minimum|max|min|limit(ed)?|expires?|timeout|within|no more than|no less than|threshold|retries|attempts)\b", re.I)
HAS_NUMBER = re.compile(r"\d")
STOP_TERMS = {"As", "I", "Given", "When", "Then", "And", "But", "Scenario", "Title", "Story", "Feature",
              "Acceptance", "AC", "The", "A", "An", "If", "So", "On", "In", "My", "Our", "This", "That", "It"}
TRAILING = re.compile(r"[,.;:!?)]+$")
CAPITALISED = re.compile(r"^[A-Z][a-zA-Z0-9-]+$")


def _sentences(text: str) -> list[str]:
    parts = re.split(r"(?<=[.!?])\s+|\n+", text.replace("\r", ""))
    out = [re.sub(r"^[-*•]\s*|^\d+[.)]\s*", "", p, count=1).strip() for p in parts]
    return [s for s in out if s]


def _word_re(term: str) -> re.Pattern[str]:
    return re.compile(r"(^|[^a-z])" + re.escape(term) + r"([^a-z]|$)", re.I)


def _named_terms(raw: str) -> list[str]:
    """Terms a story relies on: quoted phrases and Capitalised Multi Word names that aren't sentence starts."""
    out: dict[str, None] = {}
    for m in re.finditer(r'"([^"]{2,40})"', raw):
        out[m.group(1).strip()] = None
    for s in _sentences(raw):
        words = re.split(r"\s+", s)
        i = 1
        while i < len(words):
            run: list[str] = []
            while i < len(words) and CAPITALISED.match(TRAILING.sub("", words[i])) and words[i] not in STOP_TERMS:
                run.append(TRAILING.sub("", words[i]))
                i += 1
            if run:
                out[" ".join(run)] = None
            i += 1
    return list(out)


def review_story(story: dict[str, Any], raw: str, context: Optional[str] = None) -> dict[str, Any]:
    """story: the dict parse_story returns. Returns {ready, questions, assumptions}."""
    questions: list[dict[str, str]] = []
    scenarios = story.get("scenarios", [])
    every = _sentences(raw)
    only_goal = (len(scenarios) == 1 and len(scenarios[0]["steps"]) == 1
                 and scenarios[0]["steps"][0]["keyword"] == "Check" and scenarios[0]["steps"][0]["text"] == story.get("goal"))

    if not scenarios or only_goal:
        questions.append({
            "kind": "criteria",
            "question": "What are the acceptance criteria? List what must be true for this story to be done.",
            "why": "Without criteria, tests can only check that the page loads, and anything else they assert is a guess.",
        })
    else:
        for sc in scenarios:
            outcomes = [s for s in sc["steps"] if s["keyword"] in ("Then", "Check")]
            text = " ".join(s["text"] for s in outcomes)
            if not outcomes:
                questions.append({
                    "kind": "outcome",
                    "question": f'In "{sc["name"]}", what should the user see or what should change at the end?',
                    "why": "A scenario with no Then has nothing to assert.",
                })
            elif VAGUE_OUTCOME.search(text) and not OBSERVABLE.search(text):
                questions.append({
                    "kind": "outcome",
                    "question": f'In "{sc["name"]}", what exactly shows that it worked: a message, a page, a value, an email?',
                    "why": "\"Works\" or \"correctly\" can't be asserted; a test needs something observable.",
                    "quote": "; ".join(f'{s["keyword"]} {s["text"]}' for s in outcomes),
                })
            acts = any(s["keyword"] == "When" for s in sc["steps"])
            if acts and not any(s["keyword"] == "Given" for s in sc["steps"]):
                questions.append({
                    "kind": "precondition",
                    "question": f'In "{sc["name"]}", what is the starting state: who is signed in, and what data already exists?',
                    "why": "Tests need set-up; guessing it makes them pass for the wrong reason or fail on a clean environment.",
                })

    if not story.get("role"):
        questions.append({
            "kind": "role",
            "question": "Who is the user: a visitor, a signed-in customer, an admin? Does anyone else get different behaviour?",
            "why": "Permissions, test accounts and what the page shows all depend on the role.",
        })

    seen: set[str] = set()
    outcome_quotes = {part for q in questions if q["kind"] == "outcome" and q.get("quote") for part in q["quote"].split("; ")}
    for s in every:
        # Quoted text is what the page shows ("This code has expired"), not a requirement to question.
        req = re.sub(r'"[^"]*"', '""', s)
        for term in VAGUE:
            if s in outcome_quotes:
                continue                                   # already asked about as a vague outcome
            if _word_re(term).search(req) and term not in seen:
                seen.add(term)
                questions.append({
                    "kind": "vague-term",
                    "question": f'"{term}" can\'t be tested as written. What is the measurable version (a number, a time, a specific behaviour)?',
                    "why": "A test needs a threshold or a concrete expectation.",
                    "quote": s,
                })
        if LIMIT.search(req) and not HAS_NUMBER.search(s):
            questions.append({
                "kind": "limit",
                "question": "What is the actual number for this limit, and what happens exactly at it and one past it?",
                "why": "Boundary tests need the boundary.",
                "quote": s,
            })

    scenario_text = " ".join(f'{sc["name"]} {" ".join(s["text"] for s in sc["steps"])}' for sc in scenarios)
    if scenarios and not only_goal and not FAILURE.search(scenario_text):
        questions.append({
            "kind": "failure-path",
            "question": "What should happen when it goes wrong: invalid input, no permission, an expired session, a server error?",
            "why": "Every scenario is a success path, so failures are untested; this is where most production bugs are.",
        })

    if context:
        for term in _named_terms(raw):
            if not _word_re(term).search(context):
                questions.append({
                    "kind": "undefined-term",
                    "question": f'What does "{term}" mean here? The context provided doesn\'t mention it.',
                    "why": "The story depends on it, and a test built on a wrong reading checks the wrong thing.",
                    "quote": term,
                })

    role = story.get("role")
    assumptions = [
        f"The tests will use a {role} account." if role else "The tests will use a standard signed-in user.",
        "Anything a question above asks about will be left as a TODO, not guessed.",
    ]
    return {"ready": not questions, "questions": questions, "assumptions": assumptions}


# ---- integration rules ----------------------------------------------------------------------------

DURATION = re.compile(r"\b\d+(\.\d+)?\s*(ms|milliseconds?|s|secs?|seconds?|m|mins?|minutes?|h|hrs?|hours?)\b", re.I)
EVENTUAL = re.compile(r"\b(eventually|soon|shortly|later|at some point|after a while|asynchronously|in the background|in due course|in time)\b", re.I)
ASYNC = re.compile(r"\b(consumers?|consumes?|consumed|listeners?|subscribers?|handlers?|workers?|publish(es|ed|ing)?|emit(s|ted)?"
                   r"|events?|messages?|topics?|queues?|dlq|dead[- ]letter(ed)?|delivered|redeliver(s|ed|y)?)\b", re.I)
EVENTUAL_OR_ASYNC = re.compile(EVENTUAL.pattern + "|" + ASYNC.pattern, re.I)

BAD_MESSAGE = re.compile(r"\b(poison|malformed|unreadable|corrupt(ed)?|unparse?able|garbled"
                         r"|(invalid|bad|broken|wrong) (message|event|payload|command|json|record)s?"
                         r"|(can ?not|can't|cannot|fails? to|unable to) (be )?(parsed?|process(ed)?|read|handled?|consumed?|deserial[iz]sed?)"
                         r"|schema (violation|mismatch)|deserial[iz]ation (error|fails?|failure))\b", re.I)
FAILING = re.compile(r"\b(fail(s|ed|ure|ing)?|errors?|exceptions?|crash(es|ed)?|throws?|times? out|unavailable|down|rejects?|rejected)\b", re.I)
MESSAGE_CONTEXT = re.compile(r"\b(consumers?|listeners?|handlers?|subscribers?|messages?|events?|processing)\b", re.I)
DEAD_LETTER = re.compile(r"\b(dead[- ]letter(ed)?|dlq|parking[- ]lot)\b", re.I)
DROPPED = re.compile(r"\b(dropped|discarded|skipped|ignored|logged and (skipped|dropped|acknowledged))\b", re.I)
RETRY_DEFINED = re.compile(r"\b(\d+\s+(re)?tr(y|ies)|retr(y|ies|ied)\s+(\d+|up to \d+|once|twice)|\d+\s+(times|attempts)|no retr(y|ies)"
                           r"|not retried|never retried|without retr(y|ying|ies)|immediately|straight|at once)\b", re.I)
DLQ_PAYLOAD = re.compile(r"\b(payload|original (message|event|command|value|body)|headers?|reason|error (message|code|text)|unchanged|as[- ]is)\b", re.I)

PUBLISH = re.compile(r"\b(publish(es|ed|ing)?|emit(s|ted)?|produce[sd]?|redeliver(s|ed|y|ies)?|replay(s|ed)?|reprocess(es|ed)?|at[- ]least[- ]once)\b", re.I)
DUPLICATE = re.compile(r"\b(duplicates?|duplicated|twice|again|more than once|a second time|redeliver(s|ed|y|ies)?|replay(s|ed)?|same (message|event|command))\b", re.I)
DUPLICATE_RESULT = re.compile(r"\b(only once|once|ignored|skipped|discarded|dropped|unchanged|stays|remains|still"
                              r"|no (second|new|extra|additional|duplicate|other)|not (applied|processed|counted|reserved|charged|sent|published) (again|twice)"
                              r"|twice|two (rows|records|reservations|copies))\b", re.I)
IDEMPOTENT = re.compile(r"\b(idempoten\w*|dedup\w*|de-dup\w*|exactly[- ]once)\b", re.I)

EVENT_NAME = re.compile(r"\b([A-Z][a-z0-9]+)((?:[A-Z][a-z0-9]*)*[A-Z][a-z]*ed)\b")
NAMED_MESSAGE = re.compile(r"\b([A-Z][a-z0-9]+)((?:[A-Z][a-z0-9]*)+)\s+(events?|messages?|commands?)\b")
ORDER_DEFINED = re.compile(r"\b(out[- ]of[- ]order|in (the )?order (they|it) (were|was|are|is) (sent|published|produced|received)"
                           r"|order(ing)?( of (the )?(events|messages))? (does not|doesn't|do not|don't) matter|in any order|regardless of (the )?order"
                           r"|ordered (by|per)|partition(ed)? (by|key)|keyed by|same partition|sequence( number)?|version( number)?"
                           r"|last (one |write |event )?wins|latest wins|per[- ]key order)\b", re.I)

BATCH = re.compile(r"\b(batch|jobs?|cron|nightly|daily|hourly|weekly|monthly|scheduled|scheduler|etl|backfill)\b", re.I)
TRIGGER_DEFINED = re.compile(r"\b(cron|\d{1,2}:\d\d|at \d{1,2}\s*(am|pm)|every \d+|on demand|manually|commands?|cli|run_job"
                             r"|(triggered|started|run|runs|kicked off) (by|via|with|from)|(GET|POST|PUT|PATCH) /)", re.I)
ROWS_DEFINED = re.compile(r"\b(\d+\s+(new |more |fewer |extra |duplicate )?(rows?|records?|lines?|entries|totals?)"
                          r"|no (new |extra |duplicate |additional )?(rows?|records?|totals?)|(row|record) counts?"
                          r"|same (rows|records|totals|count|number of rows))\b", re.I)

DOTTED = re.compile(r"(?<![\w./$-])([a-z][a-z0-9_-]+(?:\.[a-z][a-z0-9_-]+)+)(?![\w/-])")
TOPIC_WORD = re.compile(r"\b(?:topic|queue|channel)\s+[`\"']?([a-z0-9][\w.-]*[a-z0-9])", re.I)
NOT_TOPICS = {"py", "js", "ts", "yaml", "yml", "json", "csv", "sql", "txt", "md", "xml", "html", "db", "log", "sh",
              "com", "org", "io", "net"}
TOPIC_STOP = {"the", "a", "an", "it", "is", "and", "or", "with", "for", "to", "of", "in", "on", "that", "this", "name",
              "names", "are", "was", "be"}
JSON_PATH = re.compile(r"\$\.([A-Za-z_][\w.\[\]]*)")
CAMEL = re.compile(r"\b([a-z]+(?:[A-Z][a-z0-9]*)+)\b")


def _steps_text(steps: list[str]) -> str:
    return re.sub(r'"[^"]*"', '""', " ".join(steps))


def _resolve(doc: Any, node: Any, depth: int = 0) -> Any:
    """Follow a local $ref ("#/components/messages/X") inside the AsyncAPI document."""
    while isinstance(node, dict) and isinstance(node.get("$ref"), str) and node["$ref"].startswith("#/") and depth < 20:
        target: Any = doc
        for part in node["$ref"][2:].split("/"):
            target = target.get(part.replace("~1", "/").replace("~0", "~")) if isinstance(target, dict) else None
        node, depth = target, depth + 1
    return node


def contract_names(doc: Any) -> dict[str, set[str]]:
    """Topics (channel names and addresses), message names and payload field names (any depth) in an AsyncAPI
    2.x or 3.x document, lower-cased."""
    topics: set[str] = set()
    messages: set[str] = set()
    fields: set[str] = set()
    if not isinstance(doc, dict):
        return {"topics": topics, "messages": messages, "fields": fields}

    def walk(schema: Any, depth: int = 0) -> None:
        schema = _resolve(doc, schema)
        if not isinstance(schema, dict) or depth > 8:
            return
        for k, v in (schema.get("properties") or {}).items():
            fields.add(str(k).lower())
            walk(v, depth + 1)
        for key in ("items", "additionalProperties"):
            walk(schema.get(key), depth + 1)
        for key in ("allOf", "anyOf", "oneOf"):
            for sub in schema.get(key) or []:
                walk(sub, depth + 1)

    def message(key: Optional[str], m: Any) -> None:
        m = _resolve(doc, m)
        if not isinstance(m, dict):
            return
        if isinstance(m.get("oneOf"), list):                       # AsyncAPI 2.x: message: { oneOf: [...] }
            for sub in m["oneOf"]:
                message(None, sub)
            return
        for name in (key, m.get("name"), m.get("messageId"), m.get("title")):
            if isinstance(name, str) and name:
                messages.add(name.lower())
        walk(m.get("payload"))

    for key, ch in (doc.get("channels") or {}).items():
        topics.add(str(key).lower())
        ch = _resolve(doc, ch)
        if not isinstance(ch, dict):
            continue
        if isinstance(ch.get("address"), str):
            topics.add(ch["address"].lower())
        for mk, m in (ch.get("messages") or {}).items():           # AsyncAPI 3.x
            message(mk, m)
        for op in ("publish", "subscribe"):                         # AsyncAPI 2.x
            if isinstance(ch.get(op), dict) and ch[op].get("message"):
                message(None, ch[op]["message"])
    for mk, m in ((doc.get("components") or {}).get("messages") or {}).items():
        message(mk, m)
    return {"topics": topics, "messages": messages, "fields": fields}


def _event_names(raw: str) -> list[tuple[str, str]]:
    """(entity, full name) for event-like names: OrderCreated, StockReserved, or a PascalCase name followed by
    "event", "message" or "command" (ReserveStock command). In order of first appearance."""
    out: dict[str, str] = {}
    hits = [(m.start(), m.group(1), m.group(1) + m.group(2)) for m in EVENT_NAME.finditer(raw)]
    hits += [(m.start(), m.group(1), m.group(1) + m.group(2)) for m in NAMED_MESSAGE.finditer(raw)]
    for _, entity, name in sorted(hits):
        out.setdefault(name, entity)
    return [(entity, name) for name, entity in out.items()]


def _topics(raw: str) -> list[str]:
    out: dict[str, None] = {}
    hits = [(m.start(), m.group(1)) for m in DOTTED.finditer(raw)]
    hits += [(m.start(), m.group(1)) for m in TOPIC_WORD.finditer(raw)]
    for _, name in sorted(hits):
        name = name.rstrip(".-")
        if name.lower() in TOPIC_STOP or name.rsplit(".", 1)[-1].lower() in NOT_TOPICS:
            continue
        out.setdefault(name, None)
    return list(out)


def _exchanges(story: dict[str, Any]) -> list[tuple[list[str], str]]:
    """Split scenarios into exchanges: each When (with the Givens before it) and the Then/And/But steps after it,
    or a single acceptance criterion. Returns (step lines, outcome text) pairs. Same as k11 API Functional QA."""
    out: list[tuple[list[str], str]] = []
    for sc in story.get("scenarios", []):
        lines: list[str] = []
        outcome: list[str] = []
        for s in sc["steps"]:
            kw = s["keyword"]
            if kw == "Check":
                out.append(([s["text"]], s["text"]))
                continue
            if kw in ("When", "Given") and outcome:          # the previous exchange is complete
                out.append((lines, " ".join(outcome)))
                lines, outcome = [], []
            lines.append(f"{kw} {s['text']}")
            if kw in ("Then", "And", "But") and (outcome or kw == "Then"):
                outcome.append(s["text"])
        if lines:
            out.append((lines, " ".join(outcome)))
    return out


def review_integration(story: dict[str, Any], raw: str, contract: Any = None) -> list[dict[str, str]]:
    """The extra questions an integration flow needs answered. contract: a parsed AsyncAPI document, or None."""
    questions: list[dict[str, str]] = []
    every = _sentences(raw)
    whole = re.sub(r'"[^"]*"', '""', " ".join(every))
    # Quote a step or criterion before the "As a ..., I want ..." line when both raised the same question.
    quotable = sorted(every, key=lambda s: bool(re.match(r"as an?\s", s, re.I)))
    exchanges = _exchanges(story)

    # time-limit: per exchange, a consumer effect (an asynchronous word in the outcome, or an outcome that follows
    # a message being published, consumed or delivered) needs a number of seconds in that outcome.
    for steps, outcome in exchanges:
        if not outcome:
            continue                                         # the shared "outcome" rule already asks
        actions = [s for s in steps if not s.startswith(("Then ", "And ", "But "))] or steps
        async_outcome = EVENTUAL_OR_ASYNC.search(re.sub(r'"[^"]*"', '""', outcome))
        after_message = ASYNC.search(_steps_text(actions)) or _event_names(" ".join(actions))
        thens = [s for s in steps if s.startswith(("Then ", "And ", "But "))] or steps
        eventual = [s for s in thens if EVENTUAL.search(s) and not DURATION.search(s)]
        if eventual or ((async_outcome or after_message) and not DURATION.search(outcome)):
            vague = EVENTUAL.search(eventual[0] if eventual else outcome)
            questions.append({
                "kind": "time-limit",
                "question": ("How long may this take at most (for example within 10 seconds)? "
                             + (f'"{vague.group(0)}" is not a time limit.' if vague else "The story gives no time limit.")),
                "why": "Every expect_message and wait_until needs a limit. A guessed one fails on a slow but correct consumer, "
                       "or passes a consumer that is too slow for the business.",
                "quote": next(iter(eventual),
                              next((s for s in thens if ASYNC.search(s)), thens[0])),
            })

    # dead-letter: a bad message, or a failing consumer, needs retries, a destination and a payload.
    bad = [s for s in quotable if BAD_MESSAGE.search(s) or (FAILING.search(s) and MESSAGE_CONTEXT.search(s))]
    if bad:
        missing = []
        if not RETRY_DEFINED.search(whole) and not DROPPED.search(whole):
            missing.append("how many times it is retried (or that it is not retried)")
        if not ((DEAD_LETTER.search(whole) and (_topics(raw) or re.search(r"`[^`]+`", raw))) or DROPPED.search(whole)):
            missing.append("which dead-letter topic it goes to (or that it is dropped)")
        if not DLQ_PAYLOAD.search(whole) and not DROPPED.search(whole):
            missing.append("what the dead-letter message contains (the original payload, an error reason, headers)")
        if missing:
            questions.append({
                "kind": "dead-letter",
                "question": "When a message can't be processed, what should happen: " + "; ".join(missing) + "?",
                "why": "A dead-letter flow checks a topic, a count and a payload. Guessing them passes a consumer that "
                       "silently drops messages, or fails one that correctly retries first.",
                "quote": bad[0],
            })

    # duplicate: anything published or redelivered needs an answer for a second copy of the same message.
    published = [s for s in quotable if PUBLISH.search(re.sub(r'"[^"]*"', '""', s))]
    answered = IDEMPOTENT.search(whole) or any(
        DUPLICATE.search(_steps_text(steps)) and DUPLICATE_RESULT.search(outcome) for steps, outcome in exchanges)
    if published and not answered:
        questions.append({
            "kind": "duplicate",
            "question": "What should happen when the same message is delivered twice (brokers redeliver after a "
                        "timeout or a restart): is the second copy ignored, or applied again? Which field identifies a duplicate (such as eventId)?",
            "why": "At-least-once delivery makes duplicates normal. Without an expected result a flow can't tell an "
                   "idempotent consumer from one that double-counts.",
            "quote": published[0],
        })

    # ordering: two or more events about the same entity (OrderCreated, OrderCancelled).
    by_entity: dict[str, list[str]] = {}
    for entity, name in _event_names(raw):
        by_entity.setdefault(entity, []).append(name)
    for entity, names in by_entity.items():
        if len(names) >= 2 and not ORDER_DEFINED.search(whole):
            questions.append({
                "kind": "ordering",
                "question": f"{', '.join(names)} can arrive for the same {entity.lower()}. Must they be processed in the "
                            f"order they were published, and what should happen if {names[-1]} arrives before {names[0]}?",
                "why": "Brokers keep order only within a partition (the message key). If the expected order isn't "
                       "stated, a flow can't tell a correct reordering from a lost update.",
                "quote": ", ".join(names),
            })
            break                                            # one ordering question is enough

    # batch: a job needs a trigger and expected row counts.
    jobs = [s for s in quotable if BATCH.search(re.sub(r'"[^"]*"', '""', s))]
    if jobs:
        missing = []
        if not TRIGGER_DEFINED.search(" ".join(every)):
            missing.append("how it is started in a test (a schedule, a command or an API call)")
        if not ROWS_DEFINED.search(whole):
            missing.append("how many rows it should read and write, and what a second run should change")
        if missing:
            questions.append({
                "kind": "batch",
                "question": "For this job: " + "; ".join(missing) + "?",
                "why": "A job flow runs the job and counts what it wrote; without the trigger it can't run it, and "
                       "without row counts it can't catch a job that skips rows or double-counts when re-run.",
                "quote": jobs[0],
            })

    # contract-mismatch: topics, events and fields the AsyncAPI contract doesn't have.
    if contract is not None:
        names = contract_names(contract)
        for topic in _topics(raw):
            if topic.lower() not in names["topics"]:
                questions.append({
                    "kind": "contract-mismatch",
                    "question": f'The story uses the topic "{topic}", but the AsyncAPI contract has no such channel. '
                                "Is the contract out of date, or should the flow use another topic?",
                    "why": "A flow listens on real topics; one the contract doesn't document is either a contract gap or a misread story.",
                    "quote": topic,
                })
        for _, event in _event_names(raw):
            if event.lower() not in names["messages"]:
                questions.append({
                    "kind": "contract-mismatch",
                    "question": f'The story mentions "{event}", but the AsyncAPI contract has no message with that name. '
                                "Which message does it mean?",
                    "why": "expect_message checks the payload against the contract's schema; an event the contract "
                           "doesn't have can't be checked.",
                    "quote": event,
                })
        asked: set[str] = set()
        for name in [*JSON_PATH.findall(raw), *CAMEL.findall(re.sub(r"\$\.[\w.\[\]]*", "", raw))]:
            parts = [p for p in re.split(r"[.\[\]]", name) if p and not p.isdigit()]
            leaf = parts[-1] if parts else name
            if leaf.lower() in names["fields"] or leaf.lower() in asked:
                continue
            asked.add(leaf.lower())
            questions.append({
                "kind": "contract-mismatch",
                "question": f'The story uses the field "{leaf}", but no message payload in the AsyncAPI contract has it. '
                            "Which field does it mean?",
                "why": "Matches are written against real payload fields; a field the contract doesn't have is either a "
                       "contract gap or a misread story.",
                "quote": leaf,
            })
    return questions


def review_flow_plan(raw: str, context: Optional[str] = None, contract: Any = None) -> dict[str, Any]:
    """Shared rules plus integration rules: {ready, questions, assumptions}."""
    story = parse_story(raw)
    out = review_story(story, raw, context)
    out["questions"] += review_integration(story, raw, contract)
    out["ready"] = not out["questions"]
    out["assumptions"].append("Time limits will be exactly the ones you give; a slow consumer is reported as a finding, "
                              "never fixed by a longer limit.")
    return out
