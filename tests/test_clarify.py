"""review_flow_plan: the questions a careful tester asks before any integration flow is written.

The shared cases live in tests/fixtures/review_cases.json, byte-identical to k11 Playwright QA, k11 Selenium QA and
k11 API Functional QA: every implementation must produce exactly the same questions for the same story, so the
shared rules can't drift apart. The integration rules are tested below in both directions: each gap must be
caught, and a fully specified flow description must get no questions.
"""
import json
from pathlib import Path

import pytest
import yaml

from k11_integration_qa.clarify import contract_names, parse_story, review_flow_plan, review_integration, review_story

HERE = Path(__file__).parent
CASES = json.loads((HERE / "fixtures" / "review_cases.json").read_text(encoding="utf-8"))["cases"]
DEMO_CONTRACT = yaml.safe_load((HERE.parent / "demo" / "shop" / "asyncapi.yaml").read_text("utf8"))

# The demo contract plus the command and dead-letter topics the clear stories use.
CONTRACT = {**DEMO_CONTRACT, "channels": {**DEMO_CONTRACT["channels"],
                                          "orderCommands": {"address": "orders.commands"},
                                          "orderDeadLetters": {"address": "orders.dlq"}},
            "components": {"messages": {**DEMO_CONTRACT["components"]["messages"],
                                        "OrderCancelled": {"payload": {"properties": {"orderId": {"type": "string"}}}}}}}


def kinds(raw, contract=None, context=None):
    return [q["kind"] for q in review_flow_plan(raw, context, contract)["questions"]]


def questions(raw, kind, contract=None):
    return [q for q in review_flow_plan(raw, None, contract)["questions"] if q["kind"] == kind]


# ---- shared rules ---------------------------------------------------------------------------------

@pytest.mark.parametrize("case", CASES, ids=[c["name"] for c in CASES])
def test_matches_the_shared_cases(case):
    r = review_story(parse_story(case["story"]), case["story"], case.get("context"))
    got = [{k: q[k] for k in ("kind", "question", "quote") if k in q} for q in r["questions"]]
    assert {"ready": r["ready"], "questions": got} == case["expect"]


def test_the_shared_cases_cover_every_kind_and_both_directions():
    covered = {q["kind"] for c in CASES for q in c["expect"]["questions"]}
    assert covered == {"criteria", "role", "vague-term", "outcome", "precondition", "limit", "failure-path", "undefined-term"}
    assert sum(c["expect"]["ready"] for c in CASES) >= 3


def test_the_shared_cases_file_is_the_api_functional_qa_copy():
    # Byte-identical across the k11 QA tools; this pins the size and hash so an edit here is noticed.
    import hashlib

    data = (HERE / "fixtures" / "review_cases.json").read_bytes().replace(b"\r\n", b"\n")
    assert hashlib.sha256(data).hexdigest() == SHARED_CASES_SHA256


SHARED_CASES_SHA256 = "424de18cd3dc493dacdee38ba899f473c12dbd1a456ef2a3addcb52a2eabd1f1"


# ---- fully specified flow descriptions get no questions -------------------------------------------

CLEAR_ORDER = """As an inventory service owner, I want orders to reserve stock so that we never oversell.
Given SKU "A-1" has 10 in stock and no reservations
When a customer sends POST /orders for 3 of "A-1"
Then OrderCreated is published on orders.events with orderId, sku and qty 3 within 5 seconds
And the inventory consumer publishes StockReserved with qty 3 within 10 seconds
When the same OrderCreated event is delivered twice
Then stock is reserved only once and reserved stays 3 after 10 seconds
When an unreadable message is published on orders.commands
Then it is not retried and goes to orders.dlq with the original payload within 10 seconds"""

CLEAR_JOB = """As an operator, I want the nightly sku_totals job to sum sales so that reports are right.
Given 3 orders for "A-1" and no totals yet
When the sku_totals job is run with the command "python jobs/sku_totals.py"
Then it writes 1 row for "A-1" with total 3
When the job is run a second time
Then there is still 1 row for "A-1" and the total is unchanged
When the database is unavailable
Then the job fails with exit code 1 and writes no rows"""

CLEAR_CANCEL = """As an inventory service owner, I want a cancelled order to release its stock.
Given an order for 3 of "A-1" with 3 reserved
When OrderCreated and OrderCancelled are published for the same orderId, keyed by orderId
Then the inventory consumer releases the reservation and reserved is 0 within 10 seconds
And events are processed in the order they were published, since they share a partition
When OrderCancelled is delivered again
Then nothing changes and reserved stays 0 after 10 seconds
When an OrderCancelled with an unknown orderId is published
Then it is retried 3 times and goes to orders.dlq with the original payload and an error reason within 30 seconds"""


@pytest.mark.parametrize("raw", [CLEAR_ORDER, CLEAR_JOB, CLEAR_CANCEL], ids=["order", "job", "cancel"])
def test_fully_specified_descriptions_get_no_questions(raw):
    r = review_flow_plan(raw)
    assert r["ready"] and r["questions"] == [], r["questions"]
    r = review_flow_plan(raw, None, CONTRACT)
    assert r["ready"] and r["questions"] == [], r["questions"]


# ---- time-limit -----------------------------------------------------------------------------------

def test_a_consumer_effect_without_a_time_limit():
    raw = CLEAR_ORDER.replace("with qty 3 within 10 seconds", "with qty 3 eventually")
    qs = questions(raw, "time-limit")
    assert len(qs) == 1 and qs[0]["quote"] == "And the inventory consumer publishes StockReserved with qty 3 eventually"
    assert '"eventually" is not a time limit' in qs[0]["question"]
    soon = questions(CLEAR_ORDER.replace("within 10 seconds\nWhen the same", "soon\nWhen the same"), "time-limit")
    assert len(soon) == 1 and '"soon"' in soon[0]["question"]


def test_a_consumer_effect_with_no_time_at_all():
    raw = ("As a customer, I want my order to reserve stock.\nGiven SKU \"A-1\" has 10 in stock\n"
           "When OrderCreated is consumed\nThen the stock is reserved")
    qs = questions(raw, "time-limit")
    assert [q["quote"] for q in qs] == ["Then the stock is reserved"]
    assert "gives no time limit" in qs[0]["question"]
    assert not questions(raw.replace("is reserved", "is reserved within 5 seconds"), "time-limit")
    assert not questions(raw.replace("is reserved", "is reserved within 500 ms"), "time-limit")


def test_a_synchronous_outcome_needs_no_time_limit():
    raw = "As a customer, I want to see my order.\nGiven I have an order\nWhen I send GET /orders/1\nThen I get 200"
    assert "time-limit" not in kinds(raw)


# ---- dead-letter ----------------------------------------------------------------------------------

def test_a_bad_message_without_dead_letter_behaviour():
    raw = ("As an inventory service owner, I want bad commands handled.\nGiven the consumer is running\n"
           "When a malformed message is published on orders.commands\nThen it is rejected")
    qs = questions(raw, "dead-letter")
    assert len(qs) == 1 and qs[0]["quote"] == "When a malformed message is published on orders.commands"
    for part in ("retried", "dead-letter topic", "contains"):
        assert part in qs[0]["question"]


def test_dead_letter_asks_only_for_what_is_missing():
    raw = ("As an inventory service owner, I want bad commands handled.\nGiven the consumer is running\n"
           "When a malformed message is published on orders.commands\nThen it goes to orders.dlq within 5 seconds")
    q = questions(raw, "dead-letter")[0]["question"]
    assert "retried" in q and "contains" in q and "dead-letter topic" not in q
    assert not questions(raw.replace("it goes to", "it is not retried and goes with the original payload to"), "dead-letter")
    assert not questions(raw.replace("it goes to orders.dlq", "it is logged and skipped"), "dead-letter")


def test_a_failing_consumer_counts_as_a_bad_message():
    raw = "As an operator, I want failures handled.\n- When the consumer throws, the order stays pending"
    assert "dead-letter" in kinds(raw)
    assert "dead-letter" not in kinds("As an operator, I want failures handled.\n- When the API fails, I get 500")


# ---- duplicate ------------------------------------------------------------------------------------

def test_publishing_without_an_answer_for_duplicates():
    raw = CLEAR_ORDER.split("\nWhen the same")[0]
    qs = questions(raw, "duplicate")
    assert len(qs) == 1 and qs[0]["quote"].startswith("Then OrderCreated is published")
    assert not questions(raw + "\n- The consumer is idempotent on eventId", "duplicate")
    assert not questions(raw + "\nWhen the message is redelivered\nThen it is ignored", "duplicate")
    # a duplicate without a result doesn't answer it
    assert questions(raw + "\nWhen the message is redelivered\nThen the order is saved", "duplicate")


# ---- ordering -------------------------------------------------------------------------------------

def test_several_events_for_the_same_key_without_an_ordering_rule():
    raw = CLEAR_CANCEL.replace("And events are processed in the order they were published, since they share a partition\n", "")
    raw = raw.replace(", keyed by orderId", "")
    qs = questions(raw, "ordering")
    assert len(qs) == 1 and qs[0]["quote"] == "OrderCreated, OrderCancelled"
    assert "OrderCancelled arrives before OrderCreated" in qs[0]["question"]
    assert not questions(raw + "\n- The order of events doesn't matter", "ordering")


def test_events_for_different_entities_are_not_an_ordering_question():
    assert "ordering" not in kinds(CLEAR_ORDER)                 # OrderCreated and StockReserved


# ---- batch ----------------------------------------------------------------------------------------

def test_a_batch_job_without_a_trigger_or_row_counts():
    raw = ("As an operator, I want daily totals.\nGiven 3 orders exist\nWhen the nightly batch runs\n"
           "Then the totals are updated and an error is logged for bad rows")
    qs = questions(raw, "batch")
    assert len(qs) == 1 and qs[0]["quote"] == "When the nightly batch runs"
    assert "how it is started" in qs[0]["question"] and "how many rows" in qs[0]["question"]
    q = questions(raw.replace("the totals are updated", "1 row of totals is written"), "batch")[0]["question"]
    assert "how it is started" in q and "how many rows" not in q
    assert not questions(raw.replace("When the nightly batch runs", "When the nightly batch is run with the command")
                         .replace("the totals are updated", "1 row of totals is written"), "batch")


# ---- contract-mismatch ----------------------------------------------------------------------------

def test_topics_events_and_fields_not_in_the_contract():
    raw = CLEAR_ORDER + "\n- OrderShipped is published on orders.audit with `$.customerEmail` and trackingCode"
    qs = questions(raw, "contract-mismatch", CONTRACT)
    assert [q["quote"] for q in qs] == ["orders.audit", "OrderShipped", "customerEmail", "trackingCode"]
    assert not questions(raw, "contract-mismatch")              # no contract, no contract questions


def test_the_demo_contract_does_not_document_the_dead_letter_topic():
    qs = questions(CLEAR_ORDER, "contract-mismatch", DEMO_CONTRACT)
    assert [q["quote"] for q in qs] == ["orders.commands", "orders.dlq"]


def test_contract_names_reads_asyncapi_2_and_3():
    v3 = contract_names(DEMO_CONTRACT)
    assert {"orders.events", "orderevents"} <= v3["topics"]
    assert {"ordercreated", "stockreserved"} <= v3["messages"]
    assert {"orderid", "qty", "eventid"} <= v3["fields"]
    v2 = contract_names({"asyncapi": "2.6.0", "channels": {"user.signedup": {"subscribe": {"message": {
        "oneOf": [{"$ref": "#/components/messages/UserSignedUp"}]}}}},
        "components": {"messages": {"UserSignedUp": {"payload": {"type": "object", "properties": {
            "user": {"type": "object", "properties": {"displayName": {"type": "string"}}}}}}}}})
    assert v2 == {"topics": {"user.signedup"}, "messages": {"usersignedup"}, "fields": {"user", "displayname"}}


# ---- the whole review -----------------------------------------------------------------------------

def test_integration_rules_only_add_questions():
    raw = CASES[0]["story"]
    story = parse_story(raw)
    assert review_flow_plan(raw)["questions"] == review_story(story, raw)["questions"] + review_integration(story, raw)


def test_every_question_says_why_and_is_deterministic():
    raw = ("As a customer, I want my order to reserve stock.\nGiven SKU \"A-1\" has 10 in stock\n"
           "When I place an order for 3\nThen OrderCreated is published\nAnd the stock is eventually reserved\n"
           "When OrderCancelled follows for the same order\nThen the reservation is released\n"
           "When a malformed message arrives on orders.retry\nThen it is rejected\n"
           "- The nightly totals batch updates the report")
    a, b = review_flow_plan(raw, None, DEMO_CONTRACT), review_flow_plan(raw, None, DEMO_CONTRACT)
    assert a == b
    assert {"time-limit", "dead-letter", "duplicate", "ordering", "batch", "contract-mismatch"} <= set(kinds(raw, DEMO_CONTRACT))
    assert all(len(q["why"]) > 20 and q["question"] for q in a["questions"])
    assert not a["ready"] and any("longer limit" in x for x in a["assumptions"])
