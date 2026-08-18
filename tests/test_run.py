"""Unit tests for PowerBISinkBlockV1.run - cooldown, disable, async, error mapping."""

from concurrent.futures import ThreadPoolExecutor

import responses
import supervision as sv
from conftest import make_detections

from sahil_powerbi_sink.power_bi_sink import PowerBISinkBlockV1

PUSH_URL = "https://api.powerbi.com/beta/abc/datasets/def/rows?key=tok"


def _block(background_tasks=None, thread_pool_executor=None) -> PowerBISinkBlockV1:
    return PowerBISinkBlockV1(
        background_tasks=background_tasks,
        thread_pool_executor=thread_pool_executor,
    )


def _run(block, predictions=None, **overrides):
    params = dict(
        predictions=predictions if predictions is not None else make_detections(),
        push_url=PUSH_URL,
        mode="per_detection",
        image_id=None,
        request_timeout=2,
        fire_and_forget=False,
        disable_sink=False,
        cooldown_seconds=5,
    )
    params.update(overrides)
    return block.run(**params)


@responses.activate
def test_sync_success_reports_no_error():
    responses.add(responses.POST, PUSH_URL, status=200)

    result = _run(_block(), fire_and_forget=False)

    assert result["error_status"] is False
    assert result["throttling_status"] is False
    assert len(responses.calls) == 1


@responses.activate
def test_sync_non_2xx_reports_error():
    responses.add(responses.POST, PUSH_URL, status=500)

    result = _run(_block(), fire_and_forget=False)

    assert result["error_status"] is True
    assert "500" in result["message"]


def test_disable_sink_short_circuits():
    result = _run(_block(), disable_sink=True)

    assert result["error_status"] is False
    assert result["throttling_status"] is False
    assert "disable" in result["message"].lower()


def test_empty_predictions_sends_nothing():
    with responses.RequestsMock(assert_all_requests_are_fired=False) as rsps:
        rsps.add(responses.POST, PUSH_URL, status=200)
        result = _run(_block(), predictions=sv.Detections.empty())
        assert len(rsps.calls) == 0
    assert result["error_status"] is False
    assert result["throttling_status"] is False
    assert "no detection" in result["message"].lower()


@responses.activate
def test_cooldown_throttles_second_call():
    responses.add(responses.POST, PUSH_URL, status=200)
    block = _block()

    first = _run(block, cooldown_seconds=60)
    second = _run(block, cooldown_seconds=60)

    assert first["throttling_status"] is False
    assert second["throttling_status"] is True
    assert second["error_status"] is False
    # only the first call actually pushed
    assert len(responses.calls) == 1


@responses.activate
def test_cooldown_zero_allows_consecutive_calls():
    responses.add(responses.POST, PUSH_URL, status=200)
    block = _block()

    _run(block, cooldown_seconds=0)
    second = _run(block, cooldown_seconds=0)

    assert second["throttling_status"] is False
    assert len(responses.calls) == 2


@responses.activate
def test_fire_and_forget_uses_thread_pool_and_posts():
    responses.add(responses.POST, PUSH_URL, status=200)
    executor = ThreadPoolExecutor(max_workers=1)
    try:
        result = _run(
            _block(thread_pool_executor=executor), fire_and_forget=True
        )
        assert result["error_status"] is False
        assert "background" in result["message"].lower()
    finally:
        executor.shutdown(wait=True)

    assert len(responses.calls) == 1


def test_fire_and_forget_never_leaks_push_url_in_message():
    result = _run(_block(), fire_and_forget=False, predictions=sv.Detections.empty())
    assert PUSH_URL not in result["message"]
