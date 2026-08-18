"""Unit tests for the pure detection -> Power BI row transformation."""

import supervision as sv
from conftest import make_detections

from sahil_powerbi_sink.power_bi_sink import detections_to_rows

TS = "2026-08-18T00:00:00+00:00"


def test_per_detection_rows_shape_and_geometry():
    detections = make_detections(
        boxes=((10.0, 20.0, 30.0, 60.0),),
        class_names=("person",),
        class_ids=(1,),
        confidences=(0.9,),
    )

    rows = detections_to_rows(
        predictions=detections, mode="per_detection", image_id="cam-1", timestamp=TS
    )

    assert rows == [
        {
            "timestamp": TS,
            "image_id": "cam-1",
            "class_name": "person",
            "class_id": 1,
            "confidence": 0.9,
            # xyxy (10,20,30,60) -> center (20,40), size (20,40)
            "x": 20.0,
            "y": 40.0,
            "width": 20.0,
            "height": 40.0,
        }
    ]


def test_per_detection_emits_one_row_per_object():
    detections = make_detections(
        boxes=((0.0, 0.0, 10.0, 10.0), (5.0, 5.0, 25.0, 25.0)),
        class_names=("cat", "dog"),
        class_ids=(0, 1),
        confidences=(0.5, 0.75),
    )

    rows = detections_to_rows(
        predictions=detections, mode="per_detection", image_id=None, timestamp=TS
    )

    assert len(rows) == 2
    assert [r["class_name"] for r in rows] == ["cat", "dog"]
    assert rows[0]["image_id"] is None


def test_aggregate_rows_count_per_class():
    detections = make_detections(
        boxes=((0, 0, 1, 1), (0, 0, 1, 1), (0, 0, 1, 1)),
        class_names=("car", "car", "truck"),
        class_ids=(0, 0, 1),
        confidences=(0.9, 0.8, 0.7),
    )

    rows = detections_to_rows(
        predictions=detections, mode="aggregate", image_id="road", timestamp=TS
    )

    by_class = {r["class_name"]: r for r in rows}
    assert by_class["car"]["count"] == 2
    assert by_class["truck"]["count"] == 1
    # aggregate rows carry a stable, fixed column set for the push dataset schema
    assert set(by_class["car"]) == {"timestamp", "image_id", "class_name", "count"}
    assert by_class["car"]["timestamp"] == TS
    assert by_class["car"]["image_id"] == "road"


def test_empty_predictions_returns_no_rows():
    assert (
        detections_to_rows(
            predictions=sv.Detections.empty(),
            mode="per_detection",
            image_id="x",
            timestamp=TS,
        )
        == []
    )


def test_none_predictions_returns_no_rows():
    assert (
        detections_to_rows(
            predictions=None, mode="aggregate", image_id="x", timestamp=TS
        )
        == []
    )
