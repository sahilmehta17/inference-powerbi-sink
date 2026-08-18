"""Power BI streaming/push sink block for Roboflow Workflows.

This block transforms a Workflow's detection predictions into flat JSON rows and
POSTs them to a Power BI *streaming / push dataset* URL. Power BI hands out one
push URL per dataset and accepts an array of row objects over plain HTTPS with no
OAuth flow, which makes it the clean, honest analog to the existing HTTP/webhook
sinks in ``inference``.

The block deliberately mirrors the contract of
``roboflow_core/webhook_sink@v1`` (``fire_and_forget``, ``cooldown_seconds``,
``disable_sink`` and the ``error_status`` / ``throttling_status`` / ``message``
outputs) so it composes in the Workflows UI exactly like the other sinks.

Security note: the push URL is a secret (anyone holding it can write rows to the
dataset). It is accepted as a ``SECRET_KIND`` selector, marked ``private``, and is
never logged nor echoed into any output message -- including error messages,
where a naive ``str(exception)`` would otherwise leak the full URL that
``requests`` embeds in connection errors.
"""

import logging
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from functools import partial
from typing import Any, Dict, List, Literal, Optional, Tuple, Type, Union

import requests
import supervision as sv
from fastapi import BackgroundTasks
from pydantic import ConfigDict, Field, field_validator

from inference.core.workflows.execution_engine.entities.base import OutputDefinition
from inference.core.workflows.execution_engine.entities.types import (
    BOOLEAN_KIND,
    INSTANCE_SEGMENTATION_PREDICTION_KIND,
    INTEGER_KIND,
    KEYPOINT_DETECTION_PREDICTION_KIND,
    OBJECT_DETECTION_PREDICTION_KIND,
    SECRET_KIND,
    STRING_KIND,
    Selector,
)
from inference.core.workflows.prototypes.block import (
    COOLDOWN_HTTP_SOFT_RESTRICTION,
    AirGappedAvailability,
    BlockResult,
    RuntimeRestriction,
    WorkflowBlock,
    WorkflowBlockManifest,
)

LONG_DESCRIPTION = """
The **Power BI Sink** block streams detection results from a Workflow straight into
a Power BI **streaming / push dataset**, so you can build live dashboards on top of
computer-vision output without any OAuth or service-principal setup.

## How this block works

Power BI gives every push dataset its own **push URL**. This block:

1. Transforms the `predictions` you connect (object detection, instance segmentation,
   or keypoint detection) into a flat list of JSON rows.
2. `POST`s that list of rows to your Power BI push URL over HTTPS.

Because a push dataset has a **fixed schema** (you define its columns once in Power BI),
the block emits a stable set of columns.

### Row modes

* **`per_detection`** (default) - one row per detected object, with columns:
  `timestamp`, `image_id`, `class_name`, `class_id`, `confidence`, `x`, `y`,
  `width`, `height`. Bounding-box coordinates are the box **center** plus width/height,
  matching the Roboflow inference response convention.
* **`aggregate`** - one row per distinct class present in the frame, with columns:
  `timestamp`, `image_id`, `class_name`, `count`. Ideal for "how many of each class
  over time" dashboards, and far cheaper on the push endpoint for high-volume video.

### Getting a push URL

In Power BI: *Workspace -> New -> Streaming dataset -> API -> define your fields ->
Create*. Copy the **Push URL**. Provide it to this block via a workflow input /
secret rather than pasting it into the workflow definition.

### Cooldown

`cooldown_seconds` (default `5`) throttles how often rows are pushed, so a video
workflow running at 30 FPS does not hammer the push endpoint. During cooldown the
block sets `throttling_status=True` and sends nothing. Set `0` to disable.

!!! warning "Cooldown limitations"

    Cooldown state is per-block-instance and only meaningful for video processing.
    A Workflow run behind an HTTP service creates a fresh block per request, so the
    cooldown has no effect there.

### Async execution

Set `fire_and_forget=True` (default) to push rows in a background task and let the
Workflow proceed immediately. In that mode `error_status` is always `False` (there
is nothing to wait on), so set `fire_and_forget=False` when you want to see delivery
errors surfaced for debugging.

### Empty predictions

When there are no detections in a frame the block sends nothing and returns a clear
`message` with `error_status=False` -- an empty frame is not an error.

## Outputs

* `error_status` - `True` if a synchronous push failed.
* `throttling_status` - `True` if the send was suppressed by the cooldown.
* `message` - human-readable status (never contains the push URL).
"""

TIMESTAMP_COLUMN = "timestamp"
IMAGE_ID_COLUMN = "image_id"
CLASS_NAME_COLUMN = "class_name"
CLASS_ID_COLUMN = "class_id"
CONFIDENCE_COLUMN = "confidence"
X_COLUMN = "x"
Y_COLUMN = "y"
WIDTH_COLUMN = "width"
HEIGHT_COLUMN = "height"
COUNT_COLUMN = "count"

CLASS_NAME_DATA_FIELD = "class_name"


class BlockManifest(WorkflowBlockManifest):
    model_config = ConfigDict(
        json_schema_extra={
            "name": "Power BI Sink",
            "version": "v1",
            "short_description": "Stream detection results into a Power BI push dataset.",
            "long_description": LONG_DESCRIPTION,
            "license": "Apache-2.0",
            "block_type": "sink",
            "ui_manifest": {
                "section": "data_storage",
                "icon": "fal fa-chart-line",
                "blockPriority": 5,
            },
        }
    )
    type: Literal["sahil_bi/power_bi_sink@v1"]
    predictions: Selector(
        kind=[
            OBJECT_DETECTION_PREDICTION_KIND,
            INSTANCE_SEGMENTATION_PREDICTION_KIND,
            KEYPOINT_DETECTION_PREDICTION_KIND,
        ]
    ) = Field(
        description="Detection predictions to stream into Power BI.",
        examples=["$steps.model.predictions"],
    )
    push_url: Union[Selector(kind=[STRING_KIND, SECRET_KIND]), str] = Field(
        description="Power BI streaming/push dataset URL. This is a secret -- provide it "
        "via a workflow input or secret, never hard-code it. It is never logged.",
        private=True,
        examples=["$inputs.power_bi_push_url"],
    )
    mode: Literal["per_detection", "aggregate"] = Field(
        default="per_detection",
        description="`per_detection` emits one row per object; `aggregate` emits one row "
        "per class with a count.",
        examples=["per_detection", "aggregate"],
    )
    image_id: Optional[Union[Selector(kind=[STRING_KIND]), str]] = Field(
        default=None,
        description="Optional identifier attached to every row (e.g. camera name, frame id).",
        examples=["$inputs.camera_id", "front-door-cam"],
    )
    request_timeout: Union[int, Selector(kind=[INTEGER_KIND])] = Field(
        default=2,
        description="Number of seconds to wait for the Power BI push endpoint to respond.",
        examples=["$inputs.request_timeout", 10],
    )
    fire_and_forget: Union[bool, Selector(kind=[BOOLEAN_KIND])] = Field(
        default=True,
        description="Run the push asynchronously (True) for faster workflows, or "
        "synchronously (False) to surface delivery errors for debugging.",
        examples=["$inputs.fire_and_forget", True],
    )
    disable_sink: Union[bool, Selector(kind=[BOOLEAN_KIND])] = Field(
        default=False,
        description="Boolean flag to disable block execution.",
        examples=[False, "$inputs.disable_power_bi_sink"],
    )
    cooldown_seconds: Union[int, Selector(kind=[INTEGER_KIND])] = Field(
        default=5,
        description="Minimum number of seconds between pushes. Set 0 to disable throttling.",
        json_schema_extra={
            "always_visible": True,
        },
        examples=["$inputs.cooldown_seconds", 10],
    )

    @field_validator("push_url")
    @classmethod
    def validate_push_url(cls, value: Any) -> Any:
        # Only validate concrete literals. Selector references (e.g. "$inputs.url")
        # are resolved by the execution engine at runtime and must pass through.
        if isinstance(value, str) and not value.startswith("$"):
            if not (value.startswith("https://") or value.startswith("http://")):
                raise ValueError(
                    "push_url must be an http(s) URL or a workflow selector reference."
                )
        return value

    @classmethod
    def describe_outputs(cls) -> List[OutputDefinition]:
        return [
            OutputDefinition(name="error_status", kind=[BOOLEAN_KIND]),
            OutputDefinition(name="throttling_status", kind=[BOOLEAN_KIND]),
            OutputDefinition(name="message", kind=[STRING_KIND]),
        ]

    @classmethod
    def get_execution_engine_compatibility(cls) -> Optional[str]:
        return ">=1.3.0,<2.0.0"

    @classmethod
    def get_air_gapped_availability(cls) -> AirGappedAvailability:
        return AirGappedAvailability(available=False, reason="requires_internet")

    @classmethod
    def get_restrictions(cls) -> List[RuntimeRestriction]:
        return [COOLDOWN_HTTP_SOFT_RESTRICTION]


def current_timestamp() -> str:
    """UTC ISO-8601 timestamp. Isolated so tests can patch/verify it."""
    return datetime.now(timezone.utc).isoformat()


def detections_to_rows(
    predictions: sv.Detections,
    mode: str,
    image_id: Optional[str],
    timestamp: str,
) -> List[Dict[str, Any]]:
    """Transform an ``sv.Detections`` object into a list of Power BI rows.

    Returns an empty list for empty/``None`` predictions so callers can treat
    "nothing to send" without raising.
    """
    if predictions is None or len(predictions) == 0:
        return []
    if mode == "aggregate":
        return _aggregate_rows(
            predictions=predictions, image_id=image_id, timestamp=timestamp
        )
    return _per_detection_rows(
        predictions=predictions, image_id=image_id, timestamp=timestamp
    )


def _per_detection_rows(
    predictions: sv.Detections,
    image_id: Optional[str],
    timestamp: str,
) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    for xyxy, _, confidence, class_id, _, data in predictions:
        x1, y1, x2, y2 = (float(coordinate) for coordinate in xyxy)
        width = abs(x2 - x1)
        height = abs(y2 - y1)
        rows.append(
            {
                TIMESTAMP_COLUMN: timestamp,
                IMAGE_ID_COLUMN: image_id,
                CLASS_NAME_COLUMN: _class_name(data),
                CLASS_ID_COLUMN: int(class_id) if class_id is not None else None,
                CONFIDENCE_COLUMN: (
                    round(float(confidence), 6) if confidence is not None else None
                ),
                X_COLUMN: x1 + width / 2,
                Y_COLUMN: y1 + height / 2,
                WIDTH_COLUMN: width,
                HEIGHT_COLUMN: height,
            }
        )
    return rows


def _aggregate_rows(
    predictions: sv.Detections,
    image_id: Optional[str],
    timestamp: str,
) -> List[Dict[str, Any]]:
    counts: "defaultdict[str, int]" = defaultdict(int)
    for _, _, _, _, _, data in predictions:
        counts[_class_name(data)] += 1
    return [
        {
            TIMESTAMP_COLUMN: timestamp,
            IMAGE_ID_COLUMN: image_id,
            CLASS_NAME_COLUMN: class_name,
            COUNT_COLUMN: count,
        }
        for class_name, count in counts.items()
    ]


def _class_name(data: Dict[str, Any]) -> str:
    value = data.get(CLASS_NAME_DATA_FIELD) if data is not None else None
    return str(value) if value is not None else ""


def send_rows_to_power_bi(
    push_url: str,
    rows: List[Dict[str, Any]],
    timeout: int,
) -> Tuple[bool, str]:
    """POST ``rows`` to the Power BI push URL.

    Returns ``(error_status, message)``. The ``push_url`` is treated as a secret and
    is NEVER included in the returned message -- notably, connection errors from
    ``requests`` embed the target URL in their string form, so we deliberately report
    only the exception *type* rather than ``str(error)``.
    """
    try:
        response = requests.post(push_url, json=rows, timeout=timeout)
    except requests.exceptions.RequestException as error:
        return (
            True,
            f"Failed to reach Power BI push endpoint ({type(error).__name__}).",
        )
    if not response.ok:
        return (
            True,
            f"Power BI push endpoint returned HTTP {response.status_code}.",
        )
    return False, f"Pushed {len(rows)} row(s) to Power BI."


class PowerBISinkBlockV1(WorkflowBlock):
    def __init__(
        self,
        background_tasks: Optional[BackgroundTasks],
        thread_pool_executor: Optional[ThreadPoolExecutor],
    ):
        self._background_tasks = background_tasks
        self._thread_pool_executor = thread_pool_executor
        self._last_notification_fired: Optional[datetime] = None

    @classmethod
    def get_init_parameters(cls) -> List[str]:
        return ["background_tasks", "thread_pool_executor"]

    @classmethod
    def get_manifest(cls) -> Type[WorkflowBlockManifest]:
        return BlockManifest

    def run(
        self,
        predictions: sv.Detections,
        push_url: str,
        mode: str,
        image_id: Optional[str],
        request_timeout: int,
        fire_and_forget: bool,
        disable_sink: bool,
        cooldown_seconds: int,
    ) -> BlockResult:
        if disable_sink:
            return {
                "error_status": False,
                "throttling_status": False,
                "message": "Sink was disabled by parameter `disable_sink`",
            }
        seconds_since_last_notification = cooldown_seconds
        if self._last_notification_fired is not None:
            seconds_since_last_notification = (
                datetime.now() - self._last_notification_fired
            ).total_seconds()
        if seconds_since_last_notification < cooldown_seconds:
            logging.info("Activated `sahil_bi/power_bi_sink@v1` cooldown.")
            return {
                "error_status": False,
                "throttling_status": True,
                "message": "Sink cooldown applies",
            }
        rows = detections_to_rows(
            predictions=predictions,
            mode=mode,
            image_id=image_id,
            timestamp=current_timestamp(),
        )
        if not rows:
            return {
                "error_status": False,
                "throttling_status": False,
                "message": "No detections to send to Power BI",
            }
        request_handler = partial(
            send_rows_to_power_bi,
            push_url=push_url,
            rows=rows,
            timeout=request_timeout,
        )
        self._last_notification_fired = datetime.now()
        if fire_and_forget and self._background_tasks:
            self._background_tasks.add_task(request_handler)
            return {
                "error_status": False,
                "throttling_status": False,
                "message": "Push to Power BI scheduled in the background task",
            }
        if fire_and_forget and self._thread_pool_executor:
            self._thread_pool_executor.submit(request_handler)
            return {
                "error_status": False,
                "throttling_status": False,
                "message": "Push to Power BI scheduled in the background task",
            }
        error_status, message = request_handler()
        return {
            "error_status": error_status,
            "throttling_status": False,
            "message": message,
        }
