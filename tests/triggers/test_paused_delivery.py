import json
from pathlib import Path

import pytest

from nanobot.triggers.local_runner import _run_delivery
from nanobot.triggers.local_store import LocalTriggerStore


@pytest.mark.asyncio
@pytest.mark.parametrize("had_success", [False, True])
async def test_delivery_skipped_by_pause_is_not_a_failure(tmp_path: Path, had_success: bool) -> None:
    store = LocalTriggerStore(tmp_path)
    trigger = store.create(name="B", channel="websocket", chat_id="c", session_key="websocket:c")
    if had_success:
        store.record_delivery(trigger.id, status="ok", run_at_ms=1)
    store.enqueue(trigger.id, "hello")
    store.enable(trigger.id, enabled=False)
    [delivery] = store.claim_deliveries()

    async def submit_turn(_msg):
        raise AssertionError("paused trigger must not start a turn")

    await _run_delivery(store, delivery, submit_turn=submit_turn, is_channel_enabled=lambda _c: True)

    after = store.get(trigger.id)
    assert after.enabled is False
    assert after.last_status == ("ok" if had_success else None)
    assert after.last_error is None
    assert not [r for r in after.run_history if r.status == "error"]
    assert store.claim_deliveries() == []
    [record] = [json.loads(p.read_text()) for p in store.runs_dir.glob("*.json")]
    assert record["status"] == "skipped"
