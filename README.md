# inference-powerbi-sink

A [Roboflow Workflows](https://docs.roboflow.com/workflows) sink block that streams
detection results straight to a Power BI push dataset. Install it, point it at a push
URL, and every workflow run posts its detections to your Power BI dashboard in real time.

It ships as an external Workflows plugin, so it drops into any inference server through
the `WORKFLOWS_PLUGINS` env var with no fork or core change required.

## What it does

- Takes a `predictions` input and POSTs it to a Power BI streaming/push dataset
- Two modes: one row per detection (class, confidence, box, center) or aggregate class counts
- Push URL is handled as a secret, marked private in the UI, and never logged, including in error messages
- Mirrors Roboflow's own `webhook_sink` contract: `fire_and_forget`, `cooldown_seconds`, and `error_status` / `throttling_status` / `message` outputs

## Status

Working and tested. 24 unit tests covering manifest validation, both transform modes,
empty-prediction and HTTP-error handling, cooldown throttling, and secret safety.
Verified to load through the inference engine's plugin path as `sahil_bi/power_bi_sink@v1`.

## Why a push dataset (and not the Power BI REST API)?

Power BI gives every [streaming/push dataset](https://learn.microsoft.com/power-bi/connect-data/service-real-time-streaming)
its own **push URL**. You `POST` an array of JSON rows to it over HTTPS — no OAuth,
no service principal, no SDK. That makes it the clean analog of the existing
`roboflow_core/webhook_sink@v1` block, and this block deliberately mirrors that
block's contract (`fire_and_forget`, `cooldown_seconds`, `disable_sink`, and the
`error_status` / `throttling_status` / `message` outputs) so it composes in the
Workflows UI exactly like the other sinks.

> Tableau has no equivalent zero-auth push endpoint (it needs the Hyper API or
> Server REST publishing), so Power BI push is the right v1. Tableau is a documented
> follow-up, not part of this block.

---

## Install

```bash
pip install inference           # the Workflows runtime (or use the inference Docker image)
pip install sahil-powerbi-sink  # this plugin
```

Then tell the `inference` server to load the plugin:

```bash
export WORKFLOWS_PLUGINS=sahil_powerbi_sink
```

With the Docker image:

```bash
docker run -it --rm -p 9001:9001 \
  -e WORKFLOWS_PLUGINS=sahil_powerbi_sink \
  roboflow/roboflow-inference-server-cpu:latest
```

Once loaded, **Power BI Sink** appears in the Workflows block picker under the
*Data Storage* section.

---

## Get a Power BI push URL

1. In Power BI: **Workspace → New → Streaming dataset → API**.
2. Define the fields to match your chosen [row mode](#row-modes) (see schemas below).
3. **Create**, then copy the **Push URL**.

Treat that URL as a secret — anyone holding it can write rows to your dataset.
Provide it to the block through a workflow input / secret, never hard-coded into the
workflow definition. The block marks the field `private` and **never logs it or
includes it in any output message** (including error messages).

---

## Inputs

| Input | Type | Default | Description |
|---|---|---|---|
| `predictions` | detection predictions | — | Object detection, instance segmentation, or keypoint detection output to stream. |
| `push_url` | string / secret | — | Power BI push dataset URL. Secret; never logged. |
| `mode` | `per_detection` \| `aggregate` | `per_detection` | Row shaping (see below). |
| `image_id` | string | `None` | Optional identifier attached to every row (camera name, frame id, …). |
| `request_timeout` | int | `2` | Seconds to wait for the push endpoint. |
| `fire_and_forget` | bool | `True` | Push in the background (fast) vs. synchronously (surfaces errors). |
| `disable_sink` | bool | `False` | Disable the block at runtime via an input. |
| `cooldown_seconds` | int | `5` | Minimum seconds between pushes (video throttle). `0` disables. |

## Outputs

| Output | Type | Description |
|---|---|---|
| `error_status` | bool | `True` if a synchronous push failed. Always `False` in `fire_and_forget` mode. |
| `throttling_status` | bool | `True` if the send was suppressed by the cooldown. |
| `message` | string | Human-readable status. Never contains the push URL. |

---

## Row modes

Power BI push datasets have a **fixed schema** — you define the columns once — so the
block emits a stable column set per mode. Define your dataset's fields to match.

### `per_detection` (default) — one row per object

| Column | Type | Notes |
|---|---|---|
| `timestamp` | DateTime | UTC ISO-8601, one value per run |
| `image_id` | Text | from the `image_id` input (nullable) |
| `class_name` | Text | |
| `class_id` | Number | |
| `confidence` | Number | 0–1 |
| `x`, `y` | Number | bounding-box **center** (Roboflow convention) |
| `width`, `height` | Number | bounding-box size |

### `aggregate` — one row per class, with a count

| Column | Type | Notes |
|---|---|---|
| `timestamp` | DateTime | UTC ISO-8601 |
| `image_id` | Text | nullable |
| `class_name` | Text | |
| `count` | Number | number of detections of that class in the frame |

`aggregate` is ideal for "how many of each class over time" dashboards and is far
cheaper on the push endpoint for high-FPS video.

---

## Example workflow

A minimal workflow: a model step feeding the Power BI sink. See
[`demo/example_workflow.json`](demo/example_workflow.json).

```json
{
  "version": "1.0",
  "inputs": [
    { "type": "WorkflowImage", "name": "image" },
    { "type": "WorkflowParameter", "name": "power_bi_push_url" }
  ],
  "steps": [
    {
      "type": "roboflow_core/roboflow_object_detection_model@v2",
      "name": "model",
      "images": "$inputs.image",
      "model_id": "yolov8n-640"
    },
    {
      "type": "sahil_bi/power_bi_sink@v1",
      "name": "power_bi",
      "predictions": "$steps.model.predictions",
      "push_url": "$inputs.power_bi_push_url",
      "mode": "per_detection",
      "fire_and_forget": false
    }
  ],
  "outputs": [
    { "type": "JsonField", "name": "status", "selector": "$steps.power_bi.message" }
  ]
}
```

---

## Local demo (no Power BI account needed)

[`demo/demo_push.py`](demo/demo_push.py) spins up a tiny local HTTP server that stands
in for the Power BI push endpoint, runs the block against sample detections, and prints
the exact rows that were delivered — end-to-end, in both modes.

```bash
python demo/demo_push.py
```

---

## Development & tests

```bash
pip install -e ".[test]"
pytest
```

The suite (24 tests) covers manifest validation, the detection→row transformation
(both modes), the empty-predictions path, HTTP error→`error_status` mapping, the
cooldown/throttle logic, `fire_and_forget` scheduling, and **secret-safety** (the
push URL never appears in any output, including connection-error messages). All HTTP
is mocked — the tests never contact a real Power BI endpoint.

---

## Relationship to `roboflow/inference` core

This plugin is intentionally standalone and un-blockable. A proposal to add an
equivalent block to core `roboflow_core` is tracked separately; if maintainers prefer
it as a plugin or example, this repo stands on its own.

## License

Apache-2.0.
