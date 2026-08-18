"""End-to-end local demo of the Power BI sink block — no Power BI account needed.

Spins up a tiny local HTTP server that stands in for a Power BI push endpoint,
runs `PowerBISinkBlockV1` against sample detections in both row modes, and prints
the exact JSON rows that were delivered.

Run:  python demo/demo_push.py
"""

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import numpy as np
import supervision as sv

from sahil_powerbi_sink.power_bi_sink import PowerBISinkBlockV1

RECEIVED = []


class _PushHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length)
        RECEIVED.append(json.loads(body))
        # Power BI's push endpoint answers 200 with an empty body on success.
        self.send_response(200)
        self.end_headers()

    def log_message(self, *args):  # silence per-request logging
        pass


def _sample_detections() -> sv.Detections:
    return sv.Detections(
        xyxy=np.array(
            [[10, 20, 30, 60], [100, 100, 140, 180], [5, 5, 25, 25]], dtype=float
        ),
        confidence=np.array([0.91, 0.88, 0.55]),
        class_id=np.array([0, 0, 1]),
        data={"class_name": np.array(["person", "person", "dog"])},
    )


def _run_mode(push_url: str, mode: str) -> None:
    RECEIVED.clear()
    block = PowerBISinkBlockV1(background_tasks=None, thread_pool_executor=None)
    result = block.run(
        predictions=_sample_detections(),
        push_url=push_url,
        mode=mode,
        image_id="front-door-cam",
        request_timeout=5,
        fire_and_forget=False,  # synchronous so we can print the delivery result
        disable_sink=False,
        cooldown_seconds=0,
    )
    print(f"\n=== mode = {mode} ===")
    print("block result :", result)
    print("rows delivered to the (mock) Power BI push endpoint:")
    print(json.dumps(RECEIVED[0], indent=2))


def main() -> None:
    server = HTTPServer(("127.0.0.1", 0), _PushHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    host, port = server.server_address
    push_url = f"http://{host}:{port}/beta/mock/datasets/demo/rows?key=demo-token"

    print(f"Mock Power BI push endpoint listening at {host}:{port}")
    _run_mode(push_url, "per_detection")
    _run_mode(push_url, "aggregate")
    server.shutdown()
    print("\nDemo complete — rows were delivered end-to-end through the block.")


if __name__ == "__main__":
    main()
