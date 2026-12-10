from conftest import run_at_once

from gateway.audit import AuditLog


def make_log(n=5):
    log = AuditLog()
    for i in range(n):
        log.append({"agent_id": "a1", "tool": "search", "outcome": "ok", "i": i})
    return log


def test_records_are_chained():
    log = make_log(3)
    r = log.records
    assert [x["seq"] for x in r] == [1, 2, 3]
    assert r[0]["prev_hash"] == ""
    assert r[1]["prev_hash"] == r[0]["hash"]
    assert r[2]["prev_hash"] == r[1]["hash"]


def test_intact_chain_verifies():
    assert make_log().verify() is None


def test_edited_entry_is_caught():
    log = make_log()
    log.records[2]["entry"]["outcome"] = "failed"
    assert log.verify() == 3


def test_deleted_record_is_caught():
    log = make_log()
    del log.records[2]  # removes seq 3
    assert log.verify() == 4


def test_concurrent_appends_do_not_fork_the_chain():
    log = AuditLog()
    run_at_once(50, lambda i: log.append({"i": i}))
    assert len(log.records) == 50
    assert len({r["prev_hash"] for r in log.records}) == 50
    assert log.verify() is None
