import asyncio
import os
import re
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Optional

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

load_dotenv()

POSTGRES_WRITER_URL = os.getenv("POSTGRES_WRITER_URL", "http://postgres-writer:8082").rstrip("/")
CONFIDENCE_THRESHOLD = float(os.getenv("CONFIDENCE_THRESHOLD", "0.5"))
DEFAULT_TENANT_ID = os.getenv("DEFAULT_TENANT_ID", "tenant-a")
DEFAULT_PRINCIPAL_NAME = os.getenv("DEFAULT_PRINCIPAL_NAME", "writer")

_CATEGORY_ALIASES: dict[str, str] = {
    "person": "person",
    "persons": "person",
    "people": "person",
    "pedestrian": "person",
    "pedestrians": "person",
    "human": "person",
    "humans": "person",
    "worker": "person",
    "workers": "person",
    "shopper": "person",
    "shoppers": "person",
    "customer": "person",
    "customers": "person",
    "man": "person",
    "men": "person",
    "woman": "person",
    "women": "person",
    "child": "person",
    "children": "person",
    "kid": "person",
    "kids": "person",
    "adult": "person",
    "adults": "person",
    "employee": "person",
    "employees": "person",
    "staff": "person",
    "visitor": "person",
    "visitors": "person",
    "vehicle": "vehicle",
    "vehicles": "vehicle",
    "car": "vehicle",
    "cars": "vehicle",
    "automobile": "vehicle",
    "automobiles": "vehicle",
    "auto": "vehicle",
    "autos": "vehicle",
    "truck": "vehicle",
    "trucks": "vehicle",
    "bus": "vehicle",
    "buses": "vehicle",
    "van": "vehicle",
    "vans": "vehicle",
    "suv": "vehicle",
    "suvs": "vehicle",
    "taxi": "vehicle",
    "taxis": "vehicle",
    "cab": "vehicle",
    "cabs": "vehicle",
    "pickup": "vehicle",
    "pickups": "vehicle",
    "pickup truck": "vehicle",
    "pickup trucks": "vehicle",
    "lorry": "vehicle",
    "lorries": "vehicle",
    "minivan": "vehicle",
    "minivans": "vehicle",
    "minibus": "vehicle",
    "minibuses": "vehicle",
    "semi": "vehicle",
    "semis": "vehicle",
    "bike": "bike",
    "bikes": "bike",
    "bicycle": "bike",
    "bicycles": "bike",
    "cycle": "bike",
    "cycles": "bike",
    "cyclist": "bike",
    "cyclists": "bike",
    "motorbike": "bike",
    "motorbikes": "bike",
    "motor bike": "bike",
    "motor bikes": "bike",
    "motorcycle": "bike",
    "motorcycles": "bike",
    "bicyclist": "bike",
    "bicyclists": "bike",
    "biker": "bike",
    "bikers": "bike",
    "moped": "bike",
    "mopeds": "bike",
    "scooter": "bike",
    "scooters": "bike",
    "motor scooter": "bike",
    "motor scooters": "bike",
    "ebike": "bike",
    "ebikes": "bike",
    "e bike": "bike",
    "e bikes": "bike",
}

_store: dict[str, dict[str, Any]] = {}
_locks: dict[str, asyncio.Lock] = defaultdict(asyncio.Lock)

app = FastAPI(title="Reasoning Service")


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _artifact(stage_name: str, artifact_type: str, payload: dict[str, Any], *, frame_number: int | None = None) -> dict[str, Any]:
    artifact = {
        "producer_service": "reasoning-service",
        "stage_name": stage_name,
        "artifact_type": artifact_type,
        "payload": payload,
        "occurred_at": _now_iso(),
    }
    if frame_number is not None:
        artifact["frame_number"] = frame_number
    return artifact


async def _persist_pipeline_data(
    *,
    tenant_id: str,
    principal_name: str,
    task_id: str,
    source_video: str,
    requested_categories: list[str] | None = None,
    artifacts: list[dict[str, Any]] | None = None,
    reports: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    task: dict[str, Any] = {
        "task_id": task_id,
        "source_video": source_video,
    }
    if requested_categories is not None:
        task["requested_categories"] = requested_categories

    body = {
        "tenant_id": tenant_id,
        "principal_name": principal_name,
        "task": task,
        "artifacts": artifacts or [],
        "reports": reports or [],
    }
    async with httpx.AsyncClient() as client:
        response = await client.post(
            f"{POSTGRES_WRITER_URL}/pipeline-data",
            json=body,
            timeout=30.0,
        )
        response.raise_for_status()
        return response.json()


class TaskRegistration(BaseModel):
    video: str
    video_id: str
    categories: list[str]
    tenant_id: Optional[str] = None
    principal_name: Optional[str] = None


class BBox(BaseModel):
    x: float
    y: float
    w: float
    h: float


class Detection(BaseModel):
    label: str
    confidence: float
    bbox: BBox


class DetectionPayload(BaseModel):
    task_id: str
    video_id: str
    source_video: str
    frame_number: int
    detections: list[Detection]
    categories: Optional[list[str]] = None


class ObjectReportRow(BaseModel):
    frame_number: int = Field(ge=0)
    object_class: str = Field(min_length=1)
    confidence: float = Field(ge=0.0, le=1.0)
    bbox: BBox
    summary_text: str = Field(min_length=1)


def _normalize_token(value: str) -> str:
    collapsed = re.sub(r"[\s_-]+", " ", value.strip().lower())
    return collapsed.strip()


def _normalize_category(category: str) -> str:
    normalized = _normalize_token(category)
    return _CATEGORY_ALIASES.get(normalized, normalized)


def _normalize_categories(categories: list[str]) -> list[str]:
    seen: set[str] = set()
    normalized_categories: list[str] = []
    for category in categories:
        if not category.strip():
            continue
        normalized = _normalize_category(category)
        if normalized in seen:
            continue
        seen.add(normalized)
        normalized_categories.append(normalized)
    return normalized_categories


def _summarize_detection(label: str, frame_number: int, video: str) -> str:
    if video:
        return f"{label} detected in frame {frame_number} of {video}"
    return f"{label} detected in frame {frame_number}"


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.post("/register/{task_id}", status_code=201)
async def register_task(task_id: str, body: TaskRegistration):
    tenant_id = body.tenant_id or DEFAULT_TENANT_ID
    principal_name = body.principal_name or DEFAULT_PRINCIPAL_NAME
    categories = _normalize_categories(body.categories)
    store_key = f"{task_id}:{body.video_id}"

    artifacts = [
        _artifact(
            "register.received",
            "task_registration",
            {**body.model_dump(mode="json"), "video_id": body.video_id},
        ),
        _artifact(
            "register.normalized",
            "category_normalization",
            {
                "video_id": body.video_id,
                "requested_categories": body.categories,
                "normalized_categories": categories,
            },
        ),
    ]

    try:
        await _persist_pipeline_data(
            tenant_id=tenant_id,
            principal_name=principal_name,
            task_id=task_id,
            source_video=body.video,
            # NOTE: no requested_categories — task_runs already registered by tasking-api
            artifacts=artifacts,
        )
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"postgres-writer artifact persist failed: {exc}")

    async with _locks[store_key]:
        _store[store_key] = {
            "video_id": body.video_id,
            "video": body.video,
            "categories": categories,
            "frames": [],
            "tenant_id": tenant_id,
            "principal_name": principal_name,
        }
    return {"task_id": task_id, "video_id": body.video_id, "status": "registered"}


@app.post("/detections")
async def receive_detections(payload: DetectionPayload):
    task_id = payload.task_id
    video_id = payload.video_id
    store_key = f"{task_id}:{video_id}"

    async with _locks[store_key]:
        task_info = _store.get(store_key)
        if task_info is None:
            raise HTTPException(status_code=409, detail=f"Task '{task_id}' video '{video_id}' is not registered")
        if payload.source_video != task_info["video"]:
            raise HTTPException(
                status_code=409,
                detail=f"Video '{payload.source_video}' does not match registered source '{task_info['video']}'",
            )

        categories = task_info["categories"]
        if payload.categories is not None:
            categories = _normalize_categories(payload.categories)

        kept: list[dict[str, Any]] = []
        rejected: list[dict[str, Any]] = []
        for detection in payload.detections:
            normalized_label = _normalize_category(detection.label)
            detection_data = {
                "label": normalized_label,
                "confidence": detection.confidence,
                "bbox": detection.bbox.model_dump(mode="json"),
            }
            if normalized_label not in categories:
                rejected.append({**detection_data, "reason": "category_filtered"})
                continue
            if detection.confidence < CONFIDENCE_THRESHOLD:
                rejected.append({**detection_data, "reason": "below_confidence_threshold"})
                continue
            kept.append(detection_data)

        frame_entry = {
            "frame_number": payload.frame_number,
            "detections": kept,
        }
        if kept:
            task_info["frames"].append(frame_entry)

        tenant_id = task_info["tenant_id"]
        principal_name = task_info["principal_name"]
        source_video = task_info["video"]

    artifacts = [
        _artifact(
            "detections.received",
            "frame_input",
            payload.model_dump(mode="json"),
            frame_number=payload.frame_number,
        ),
        _artifact(
            "detections.filtered",
            "filter_result",
            {
                "video_id": video_id,
                "normalized_categories": categories,
                "confidence_threshold": CONFIDENCE_THRESHOLD,
                "accepted_count": len(kept),
                "rejected_count": len(rejected),
                "accepted_detections": kept,
                "rejected_detections": rejected,
            },
            frame_number=payload.frame_number,
        ),
    ]
    if kept:
        artifacts.append(
            _artifact(
                "detections.buffered",
                "buffer_state",
                {**frame_entry, "video_id": video_id},
                frame_number=payload.frame_number,
            )
        )

    try:
        await _persist_pipeline_data(
            tenant_id=tenant_id,
            principal_name=principal_name,
            task_id=task_id,
            source_video=source_video,
            artifacts=artifacts,
        )
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"postgres-writer artifact persist failed: {exc}")

    return {"accepted": len(kept)}


@app.post("/flush/{task_id}/{video_id}")
async def flush_task_video(task_id: str, video_id: str):
    store_key = f"{task_id}:{video_id}"

    async with _locks[store_key]:
        task_info = _store.pop(store_key, None)

    if task_info is None:
        raise HTTPException(status_code=404, detail=f"No data for task '{task_id}' video '{video_id}'")

    report_rows: list[ObjectReportRow] = []
    for frame in task_info["frames"]:
        for detection in frame["detections"]:
            report_rows.append(
                ObjectReportRow(
                    frame_number=frame["frame_number"],
                    object_class=detection["label"],
                    confidence=detection["confidence"],
                    bbox=BBox(**detection["bbox"]),
                    summary_text=_summarize_detection(
                        detection["label"],
                        frame["frame_number"],
                        task_info["video"],
                    ),
                )
            )

    artifacts = [
        _artifact(
            "flush.started",
            "flush_request",
            {
                "video_id": video_id,
                "buffered_frames": len(task_info["frames"]),
                "buffered_detections": sum(len(f["detections"]) for f in task_info["frames"]),
            },
        ),
        _artifact(
            "flush.report_rows_built",
            "report_rows",
            {
                "video_id": video_id,
                "report_row_count": len(report_rows),
                "rows": [row.model_dump(mode="json") for row in report_rows],
            },
        ),
        _artifact(
            "flush.persist.request",
            "writer_request",
            {
                "video_id": video_id,
                "report_row_count": len(report_rows),
            },
        ),
    ]

    try:
        writer_response = await _persist_pipeline_data(
            tenant_id=task_info["tenant_id"],
            principal_name=task_info["principal_name"],
            task_id=task_id,
            source_video=task_info["video"],
            artifacts=artifacts,
            reports=[row.model_dump(mode="json") for row in report_rows],
        )
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"postgres-writer error: {exc}")

    _locks.pop(store_key, None)
    return {"status": "flushed", "task_id": task_id, "video_id": video_id, **writer_response}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("app:app", host="0.0.0.0", port=8081, reload=False)
