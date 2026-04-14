"""
frame_bridge.py — gvapython extension for the video_analytics pipeline.

Receives every decoded video frame from GStreamer, extracts object detections
produced by gvadetect/gvatrack, persists pipeline artifacts to postgres-writer,
and POSTs the frame payload to the reasoning-service.
"""

import json
import os
import sys
from datetime import datetime, timezone
from typing import Any

import requests


PIPELINE_STAGE_MANIFEST = [
    {"name": "decodebin", "kind": "decode"},
    {"name": "videoconvert", "kind": "transform"},
    {"name": "gvadetect", "kind": "perception"},
    {"name": "gvatrack", "kind": "perception"},
    {"name": "gvapython", "kind": "bridge"},
    {"name": "fakesink", "kind": "sink"},
]


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class FrameBridge:
    """gvapython callback class — one instance per pipeline element."""

    def __init__(
        self,
        task_id: str = "",
        source_video: str = "",
        video_id: str = "",
        tenant_id: str = "tenant-a",
        principal_name: str = "writer",
        requested_categories: list[str] | None = None,
        pipeline_name: str = "",
        pipeline_version: str = "",
        **kwargs,
    ):
        self._task_id = task_id.strip()
        self._source_video = source_video.strip()
        self._video_id = video_id.strip()
        self._tenant_id = tenant_id.strip() or "tenant-a"
        self._principal_name = principal_name.strip() or "writer"
        self._requested_categories = requested_categories or []
        self._pipeline_name = pipeline_name or "user_defined_pipelines"
        self._pipeline_version = pipeline_version or "video_analytics"
        self._reasoning_url = os.environ.get(
            "REASONING_SERVICE_URL", "http://reasoning-service:8081"
        ).rstrip("/")
        self._writer_url = os.environ.get(
            "POSTGRES_WRITER_URL", "http://postgres-writer:8082"
        ).rstrip("/")
        self._reasoning_endpoint = f"{self._reasoning_url}/detections"
        self._writer_endpoint = f"{self._writer_url}/pipeline-data"
        self._session = requests.Session()
        self._session.headers.update({"Content-Type": "application/json"})
        self._frame_counter = 0
        print(
            (
                "[FrameBridge] init "
                f"task_id={self._task_id!r} source_video={self._source_video!r} "
                f"reasoning={self._reasoning_endpoint} writer={self._writer_endpoint}"
            ),
            file=sys.stderr,
        )
        self._persist_artifacts(
            [
                self._artifact(
                    "pipeline.initialized",
                    "pipeline_context",
                    {
                        "task_id": self._task_id,
                        "source_video": self._source_video,
                        "video_id": self._video_id,
                        "tenant_id": self._tenant_id,
                        "principal_name": self._principal_name,
                        "requested_categories": self._requested_categories,
                        "pipeline_name": self._pipeline_name,
                        "pipeline_version": self._pipeline_version,
                    },
                ),
                self._artifact(
                    "pipeline.stage_manifest",
                    "stage_manifest",
                    {
                        "stages": PIPELINE_STAGE_MANIFEST,
                    },
                ),
            ]
        )

    def _artifact(
        self,
        stage_name: str,
        artifact_type: str,
        payload: dict[str, Any],
        *,
        frame_number: int | None = None,
    ) -> dict[str, Any]:
        artifact = {
            "producer_service": "pipeline-server",
            "stage_name": stage_name,
            "artifact_type": artifact_type,
            "payload": payload,
            "occurred_at": _now_iso(),
        }
        if frame_number is not None:
            artifact["frame_number"] = frame_number
        return artifact

    def _persist_artifacts(self, artifacts: list[dict[str, Any]]) -> None:
        if not self._task_id or not self._source_video:
            print("[FrameBridge] missing task context; skipping artifact persist", file=sys.stderr)
            return

        body = {
            "tenant_id": self._tenant_id,
            "principal_name": self._principal_name,
            "task": {
                "task_id": self._task_id,
                "source_video": self._source_video,
            },
            "artifacts": artifacts,
        }
        try:
            resp = self._session.post(
                self._writer_endpoint,
                data=json.dumps(body),
                timeout=3.0,
            )
            if not resp.ok:
                print(
                    f"[FrameBridge] artifact persist failed {resp.status_code}: {resp.text[:200]}",
                    file=sys.stderr,
                )
        except requests.exceptions.ConnectionError as exc:
            print(f"[FrameBridge] writer connection error: {exc}", file=sys.stderr)
        except requests.exceptions.Timeout:
            print("[FrameBridge] timeout persisting artifacts", file=sys.stderr)
        except Exception as exc:  # noqa: BLE001
            print(f"[FrameBridge] unexpected artifact error: {exc}", file=sys.stderr)

    def _next_frame_number(self, frame) -> int:
        for attribute_name in ("pts", "frame_num", "frame_number", "timestamp"):
            try:
                attribute = getattr(frame, attribute_name)
                value = attribute() if callable(attribute) else attribute
                if value not in (None, ""):
                    return int(value)
            except Exception:
                continue

        frame_number = self._frame_counter
        self._frame_counter += 1
        return frame_number

    def process_frame(self, frame) -> bool:
        try:
            task_id = self._task_id or os.environ.get("PIPELINE_TASK_ID", "")
            detections, tracked_objects = self._extract_detections(frame)
            frame_number = self._next_frame_number(frame)
            reasoning_payload = {
                "task_id": task_id,
                "video_id": self._video_id,
                "source_video": self._source_video,
                "frame_number": frame_number,
                "detections": detections,
            }

            self._persist_artifacts(
                [
                    self._artifact(
                        "gvadetect.output",
                        "frame_detections",
                        {
                            "video_id": self._video_id,
                            "frame_number": frame_number,
                            "detection_count": len(detections),
                            "detections": detections,
                        },
                        frame_number=frame_number,
                    ),
                    self._artifact(
                        "gvatrack.output",
                        "tracked_objects",
                        {
                            "video_id": self._video_id,
                            "frame_number": frame_number,
                            "tracked_object_count": len(tracked_objects),
                            "tracked_objects": tracked_objects,
                        },
                        frame_number=frame_number,
                    ),
                    self._artifact(
                        "gvapython.forward_to_reasoning",
                        "http_request",
                        {
                            "endpoint": self._reasoning_endpoint,
                            "video_id": self._video_id,
                            "body": reasoning_payload,
                        },
                        frame_number=frame_number,
                    ),
                ]
            )

            self._post(reasoning_payload)
        except Exception as exc:  # noqa: BLE001
            print(f"[FrameBridge] error on frame: {exc}", file=sys.stderr)
        return True

    @staticmethod
    def _extract_tracking_metadata(region) -> dict[str, Any]:
        metadata: dict[str, Any] = {}
        for attribute_name in ("object_id", "track_id", "tracking_id", "id"):
            try:
                attribute = getattr(region, attribute_name)
                value = attribute() if callable(attribute) else attribute
                if value not in (None, "", []):
                    metadata[attribute_name] = value
            except Exception:
                continue
        return metadata

    def _extract_detections(self, frame) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        detections: list[dict[str, Any]] = []
        tracked_objects: list[dict[str, Any]] = []
        for region in frame.regions():
            try:
                rect = region.normalized_rect()
                detection = {
                    "label": region.label(),
                    "confidence": float(region.confidence()),
                    "bbox": {
                        "x": float(rect.x),
                        "y": float(rect.y),
                        "w": float(rect.w),
                        "h": float(rect.h),
                    },
                }
                detections.append(detection)
                tracked_objects.append(
                    {
                        **detection,
                        **self._extract_tracking_metadata(region),
                    }
                )
            except Exception as exc:  # noqa: BLE001
                print(f"[FrameBridge] skipping region: {exc}", file=sys.stderr)
        return detections, tracked_objects

    def _post(self, payload: dict[str, Any]) -> None:
        try:
            resp = self._session.post(
                self._reasoning_endpoint,
                data=json.dumps(payload),
                timeout=2.0,
            )
            if not resp.ok:
                print(
                    f"[FrameBridge] POST {self._reasoning_endpoint} -> {resp.status_code}: {resp.text[:200]}",
                    file=sys.stderr,
                )
        except requests.exceptions.ConnectionError as exc:
            print(f"[FrameBridge] connection error: {exc}", file=sys.stderr)
        except requests.exceptions.Timeout:
            print("[FrameBridge] timeout posting detections", file=sys.stderr)
        except Exception as exc:  # noqa: BLE001
            print(f"[FrameBridge] unexpected error: {exc}", file=sys.stderr)


_default_bridge: FrameBridge | None = None


def __init__():  # noqa: N807
    global _default_bridge
    _default_bridge = FrameBridge()


def process_frame(frame) -> bool:
    if _default_bridge is None:
        __init__()
    return _default_bridge.process_frame(frame)
