"""Unit tests for manifest validation and metadata."""

import pytest
from pydantic import ValidationError

from sahil_powerbi_sink.power_bi_sink import BlockManifest


def _manifest(**overrides):
    params = dict(
        type="sahil_bi/power_bi_sink@v1",
        name="power_bi_step",
        predictions="$steps.model.predictions",
        push_url="$inputs.power_bi_push_url",
    )
    params.update(overrides)
    return BlockManifest.model_validate(params)


def test_minimal_manifest_parses_with_expected_defaults():
    manifest = _manifest()

    assert manifest.type == "sahil_bi/power_bi_sink@v1"
    assert manifest.mode == "per_detection"
    assert manifest.cooldown_seconds == 5
    assert manifest.fire_and_forget is True
    assert manifest.disable_sink is False
    assert manifest.image_id is None
    assert manifest.request_timeout == 2


def test_selector_push_url_is_accepted():
    manifest = _manifest(push_url="$inputs.secret_url")
    assert manifest.push_url == "$inputs.secret_url"


def test_literal_https_push_url_is_accepted():
    url = "https://api.powerbi.com/beta/x/datasets/y/rows?key=z"
    manifest = _manifest(push_url=url)
    assert manifest.push_url == url


def test_malformed_literal_push_url_is_rejected():
    with pytest.raises(ValidationError):
        _manifest(push_url="not-a-url")


def test_invalid_mode_is_rejected():
    with pytest.raises(ValidationError):
        _manifest(mode="hourly")


def test_wrong_type_literal_is_rejected():
    with pytest.raises(ValidationError):
        _manifest(type="sahil_bi/power_bi_sink@v2")


def test_describe_outputs_matches_sink_contract():
    output_names = {output.name for output in BlockManifest.describe_outputs()}
    assert output_names == {"error_status", "throttling_status", "message"}


def test_block_is_marked_as_internet_requiring():
    availability = BlockManifest.get_air_gapped_availability()
    assert availability.available is False
