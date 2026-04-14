import asyncio
import json
import os
import re
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field, model_validator

load_dotenv()

PIPELINE_SERVER_URL = os.getenv("PIPELINE_SERVER_URL", "http://pipeline-server:8080").rstrip("/")
REASONING_SERVICE_URL = os.getenv("REASONING_SERVICE_URL", "http://reasoning-service:8081").rstrip("/")
POSTGRES_WRITER_URL = os.getenv("POSTGRES_WRITER_URL", "http://postgres-writer:8082").rstrip("/")
PIPELINE_NAME = "user_defined_pipelines"
PIPELINE_VERSION = "video_analytics"
POLL_INTERVAL = float(os.getenv("POLL_INTERVAL_SECONDS", "3"))
DEFAULT_TENANT_ID = os.getenv("DEFAULT_TENANT_ID", "tenant-a")
DEFAULT_PRINCIPAL_NAME = os.getenv("DEFAULT_PRINCIPAL_NAME", "writer")

task_store: Dict[str, Dict[str, Any]] = {}

_CATEGORY_ALIASES: Dict[str, str] = {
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


def _normalize_token(value: str) -> str:
    collapsed = re.sub(r"[\s_-]+", " ", value.strip().lower())
    return collapsed.strip()


def _normalize_category(category: str) -> str:
    normalized = _normalize_token(category)
    return _CATEGORY_ALIASES.get(normalized, normalized)


def _normalize_categories(categories: List[str]) -> List[str]:
    seen: set[str] = set()
    normalized_categories: List[str] = []
    for category in categories:
        if not category.strip():
            continue
        normalized = _normalize_category(category)
        if normalized in seen:
            continue
        seen.add(normalized)
        normalized_categories.append(normalized)
    return normalized_categories


def _normalize_videos(videos: List[str]) -> List[str]:
    seen: set[str] = set()
    normalized_videos: List[str] = []
    for video in videos:
        stripped = video.strip()
        if not stripped or stripped in seen:
            continue
        seen.add(stripped)
        normalized_videos.append(stripped)
    return normalized_videos


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _artifact(stage_name: str, artifact_type: str, payload: dict[str, Any]) -> dict[str, Any]:
    return {
        "producer_service": "tasking-api",
        "stage_name": stage_name,
        "artifact_type": artifact_type,
        "payload": payload,
        "occurred_at": _now_iso(),
    }


async def _persist_pipeline_data(
    *,
    tenant_id: str,
    principal_name: str,
    task_id: str,
    source_video: str,
    artifacts: list[dict[str, Any]],
) -> dict[str, Any]:
    body = {
        "tenant_id": tenant_id,
        "principal_name": principal_name,
        "task": {
            "task_id": task_id,
            "source_video": source_video,
        },
        "artifacts": artifacts,
    }
    async with httpx.AsyncClient() as client:
        response = await client.post(
            f"{POSTGRES_WRITER_URL}/pipeline-data",
            json=body,
            timeout=15.0,
        )
        response.raise_for_status()
        return response.json()


async def _update_task_run_status(task_id: str, status: str, tenant_id: str, principal_name: str) -> None:
    async with httpx.AsyncClient() as client:
        await client.patch(
            f"{POSTGRES_WRITER_URL}/task-runs/{task_id}/status",
            params={"tenant_id": tenant_id, "principal_name": principal_name},
            json={"status": status},
            timeout=10.0,
        )


async def _update_task_video_status(video_id: str, status: str, tenant_id: str, principal_name: str) -> None:
    async with httpx.AsyncClient() as client:
        await client.patch(
            f"{POSTGRES_WRITER_URL}/task-videos/{video_id}/status",
            params={"tenant_id": tenant_id, "principal_name": principal_name},
            json={"status": status},
            timeout=10.0,
        )


async def _register_and_start_video(
    client: httpx.AsyncClient,
    *,
    task_id: str,
    task_info: dict[str, Any],
    entry: dict[str, Any],
) -> None:
    tenant_id = task_info["tenant_id"]
    principal_name = task_info["principal_name"]
    categories = task_info["categories"]
    source_video = entry["source_video"]
    video_id = entry["video_id"]

    registration_payload = {
        "video": source_video,
        "video_id": video_id,
        "categories": categories,
        "tenant_id": tenant_id,
        "principal_name": principal_name,
    }
    pipeline_body = {
        "source": {"uri": f"file:///videos/{source_video}", "type": "uri"},
        "parameters": {
            "task_context_param": json.dumps(
                {
                    "task_id": task_id,
                    "source_video": source_video,
                    "video_id": video_id,
                    "tenant_id": tenant_id,
                    "principal_name": principal_name,
                    "requested_categories": categories,
                    "pipeline_name": PIPELINE_NAME,
                    "pipeline_version": PIPELINE_VERSION,
                }
            ),
        },
    }

    artifacts = [
        _artifact(
            "reasoning.register.request",
            "http_request",
            {
                "video_id": video_id,
                "source_video": source_video,
                "url": f"{REASONING_SERVICE_URL}/register/{task_id}",
                "body": registration_payload,
            },
        )
    ]

    try:
        registration_response = await client.post(
            f"{REASONING_SERVICE_URL}/register/{task_id}",
            json=registration_payload,
            timeout=10.0,
        )
        registration_response.raise_for_status()
        artifacts.append(
            _artifact(
                "reasoning.register.response",
                "http_response",
                {
                    "video_id": video_id,
                    "source_video": source_video,
                    "status_code": registration_response.status_code,
                    "body": registration_response.json(),
                },
            )
        )
    except Exception as exc:
        artifacts.append(
            _artifact(
                "reasoning.register.error",
                "http_error",
                {
                    "video_id": video_id,
                    "source_video": source_video,
                    "error": str(exc),
                },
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
        except Exception:
            pass
        raise

    artifacts.append(
        _artifact(
            "pipeline.start.request",
            "http_request",
            {
                "video_id": video_id,
                "source_video": source_video,
                "url": f"{PIPELINE_SERVER_URL}/pipelines/{PIPELINE_NAME}/{PIPELINE_VERSION}",
                "body": pipeline_body,
            },
        )
    )

    try:
        response = await client.post(
            f"{PIPELINE_SERVER_URL}/pipelines/{PIPELINE_NAME}/{PIPELINE_VERSION}",
            json=pipeline_body,
            timeout=10.0,
        )
        response.raise_for_status()
    except httpx.HTTPStatusError as exc:
        artifacts.append(
            _artifact(
                "pipeline.start.error",
                "http_error",
                {
                    "video_id": video_id,
                    "source_video": source_video,
                    "status_code": exc.response.status_code,
                    "body": exc.response.text,
                },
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
        except Exception:
            pass
        raise
    except httpx.RequestError as exc:
        artifacts.append(
            _artifact(
                "pipeline.start.error",
                "http_error",
                {
                    "video_id": video_id,
                    "source_video": source_video,
                    "error": str(exc),
                },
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
        except Exception:
            pass
        raise

    instance_id = response.text.strip().strip('"')
    entry["instance_id"] = instance_id
    entry["state"] = "RUNNING"
    artifacts.append(
        _artifact(
            "pipeline.start.response",
            "http_response",
            {
                "video_id": video_id,
                "source_video": source_video,
                "status_code": response.status_code,
                "instance_id": instance_id,
                "pipeline_name": PIPELINE_NAME,
                "pipeline_version": PIPELINE_VERSION,
            },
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
        entry["persistence_error"] = str(exc)

    await _update_task_video_status(video_id, "running", tenant_id, principal_name)


def _resolve_task_state(task_info: dict[str, Any]) -> tuple[str, str]:
    states = [entry["state"] for entry in task_info["videos"]]
    if states and all(state == "COMPLETED" for state in states):
        return "COMPLETED", "completed"
    if any(state == "COMPLETED" for state in states):
        return "PARTIAL", "partial"
    return "ERROR", "failed"


async def _monitor_task(task_id: str) -> None:
    status_url = f"{PIPELINE_SERVER_URL}/pipelines/status"
    terminal_states = {"COMPLETED", "ERROR", "ABORTED"}

    async with httpx.AsyncClient() as client:
        while True:
            task_info = task_store.get(task_id)
            if task_info is None:
                return

            current_index = task_info["current_video_index"]
            if current_index >= len(task_info["videos"]):
                overall_state, db_status = _resolve_task_state(task_info)
                task_info["state"] = overall_state
                task_info["report"] = {
                    "videos": [
                        {
                            "video_index": entry["video_index"],
                            "video_id": entry["video_id"],
                            "source_video": entry["source_video"],
                            "state": entry["state"],
                        }
                        for entry in task_info["videos"]
                    ]
                }
                try:
                    await _update_task_run_status(
                        task_id,
                        db_status,
                        task_info["tenant_id"],
                        task_info["principal_name"],
                    )
                except Exception as exc:
                    task_info["task_status_error"] = str(exc)
                return

            entry = task_info["videos"][current_index]
            if entry["state"] == "PENDING":
                try:
                    await _register_and_start_video(
                        client,
                        task_id=task_id,
                        task_info=task_info,
                        entry=entry,
                    )
                except Exception as exc:
                    entry["state"] = "FAILED"
                    entry["start_error"] = str(exc)
                    try:
                        await _update_task_video_status(
                            entry["video_id"],
                            "failed",
                            task_info["tenant_id"],
                            task_info["principal_name"],
                        )
                    except Exception as status_exc:
                        entry["video_status_error"] = str(status_exc)
                    task_info["current_video_index"] += 1
                    continue

            source_video = entry["source_video"]
            video_id = entry["video_id"]
            instance_id = entry.get("instance_id")
            if not instance_id:
                task_info["current_video_index"] += 1
                continue

            while True:
                await asyncio.sleep(POLL_INTERVAL)
                try:
                    response = await client.get(status_url, timeout=10.0)
                    response.raise_for_status()
                    instances = response.json()
                    match = next((item for item in instances if item.get("id") == instance_id), None)
                    if match is None:
                        print(f"[monitor:{task_id}/{video_id}] instance {instance_id} not found yet")
                        continue
                    pipeline_state = (match.get("state", "") or "").upper()
                except Exception as exc:
                    print(f"[monitor:{task_id}/{video_id}] poll error: {exc}")
                    continue

                if pipeline_state not in terminal_states:
                    continue

                artifacts = [
                    _artifact(
                        "pipeline.monitor.terminal",
                        "pipeline_status",
                        {
                            "video_index": entry["video_index"],
                            "video_id": video_id,
                            "source_video": source_video,
                            "instance_id": instance_id,
                            "state": pipeline_state,
                            "status_snapshot": match,
                        },
                    ),
                    _artifact(
                        "reasoning.flush.request",
                        "http_request",
                        {
                            "video_index": entry["video_index"],
                            "video_id": video_id,
                            "source_video": source_video,
                            "url": f"{REASONING_SERVICE_URL}/flush/{task_id}/{video_id}",
                        },
                    ),
                ]

                flush_ok = True
                try:
                    flush_response = await client.post(
                        f"{REASONING_SERVICE_URL}/flush/{task_id}/{video_id}",
                        timeout=30.0,
                    )
                    flush_response.raise_for_status()
                    flush_body = flush_response.json()
                    entry["report"] = flush_body
                    artifacts.append(
                        _artifact(
                            "reasoning.flush.response",
                            "http_response",
                            {
                                "video_index": entry["video_index"],
                                "video_id": video_id,
                                "source_video": source_video,
                                "status_code": flush_response.status_code,
                                "body": flush_body,
                            },
                        )
                    )
                except Exception as exc:
                    flush_ok = False
                    entry["flush_error"] = str(exc)
                    artifacts.append(
                        _artifact(
                            "reasoning.flush.error",
                            "http_error",
                            {
                                "video_index": entry["video_index"],
                                "video_id": video_id,
                                "source_video": source_video,
                                "error": str(exc),
                            },
                        )
                    )

                try:
                    await _persist_pipeline_data(
                        tenant_id=task_info["tenant_id"],
                        principal_name=task_info["principal_name"],
                        task_id=task_id,
                        source_video=source_video,
                        artifacts=artifacts,
                    )
                except Exception as exc:
                    entry["persistence_error"] = str(exc)

                video_status = "COMPLETED" if pipeline_state == "COMPLETED" and flush_ok else "FAILED"
                entry["state"] = video_status
                try:
                    await _update_task_video_status(
                        video_id,
                        "completed" if video_status == "COMPLETED" else "failed",
                        task_info["tenant_id"],
                        task_info["principal_name"],
                    )
                except Exception as exc:
                    entry["video_status_error"] = str(exc)
                break

            task_info["current_video_index"] += 1


@asynccontextmanager
async def lifespan(application):
    yield
    for info in task_store.values():
        monitor_task: Optional[asyncio.Task] = info.get("_monitor_task")
        if monitor_task and not monitor_task.done():
            monitor_task.cancel()


app = FastAPI(title="Tasking API", lifespan=lifespan)


class TaskRequest(BaseModel):
    videos: List[str] = Field(min_length=1)
    categories: List[str] = Field(min_length=1)
    tenant_id: Optional[str] = None
    principal_name: Optional[str] = None

    @model_validator(mode="before")
    @classmethod
    def coerce_video_to_videos(cls, data):
        if isinstance(data, dict) and "video" in data and "videos" not in data:
            data = dict(data)
            data["videos"] = [data.pop("video")]
        return data


class TaskResponse(BaseModel):
    task_id: str
    status: str


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.post("/tasks", response_model=TaskResponse, status_code=202)
async def create_task(request: TaskRequest):
    task_id = str(uuid.uuid4())
    tenant_id = request.tenant_id or DEFAULT_TENANT_ID
    principal_name = request.principal_name or DEFAULT_PRINCIPAL_NAME
    normalized_categories = _normalize_categories(request.categories)
    normalized_videos = _normalize_videos(request.videos)

    if not normalized_categories:
        raise HTTPException(status_code=422, detail="categories cannot be empty")
    if not normalized_videos:
        raise HTTPException(status_code=422, detail="videos cannot be empty")

    video_entries = [
        {
            "video_index": index,
            "video_id": str(uuid.uuid4()),
            "source_video": source_video,
            "instance_id": None,
            "state": "PENDING",
        }
        for index, source_video in enumerate(normalized_videos)
    ]

    task_info = {
        "videos": video_entries,
        "current_video_index": 0,
        "state": "RUNNING",
        "categories": normalized_categories,
        "tenant_id": tenant_id,
        "principal_name": principal_name,
    }

    task_run_payload = {
        "tenant_id": tenant_id,
        "principal_name": principal_name,
        "task_id": task_id,
        "source_videos": normalized_videos,
        "requested_categories": normalized_categories,
    }
    task_videos_payload = {
        "tenant_id": tenant_id,
        "principal_name": principal_name,
        "videos": [
            {
                "task_id": task_id,
                "video_id": entry["video_id"],
                "video_index": entry["video_index"],
                "source_video": entry["source_video"],
            }
            for entry in video_entries
        ],
    }

    async with httpx.AsyncClient() as client:
        try:
            task_run_response = await client.post(
                f"{POSTGRES_WRITER_URL}/task-runs",
                json=task_run_payload,
                timeout=10.0,
            )
            task_run_response.raise_for_status()
            task_videos_response = await client.post(
                f"{POSTGRES_WRITER_URL}/task-videos",
                json=task_videos_payload,
                timeout=10.0,
            )
            task_videos_response.raise_for_status()
        except Exception as exc:
            raise HTTPException(status_code=502, detail=f"Could not register task metadata: {exc}")

    creation_artifacts = [
        _artifact(
            "task.create.received",
            "task_request",
            {
                "videos": normalized_videos,
                "categories": normalized_categories,
                "tenant_id": tenant_id,
                "principal_name": principal_name,
            },
        )
    ]
    try:
        await _persist_pipeline_data(
            tenant_id=tenant_id,
            principal_name=principal_name,
            task_id=task_id,
            source_video=video_entries[0]["source_video"],
            artifacts=creation_artifacts,
        )
    except Exception as exc:
        task_info["creation_persistence_error"] = str(exc)

    task_store[task_id] = task_info

    async with httpx.AsyncClient() as client:
        try:
            await _register_and_start_video(
                client,
                task_id=task_id,
                task_info=task_info,
                entry=video_entries[0],
            )
        except Exception as exc:
            video_entries[0]["state"] = "FAILED"
            video_entries[0]["start_error"] = str(exc)
            try:
                await _update_task_video_status(
                    video_entries[0]["video_id"],
                    "failed",
                    tenant_id,
                    principal_name,
                )
                await _update_task_run_status(task_id, "failed", tenant_id, principal_name)
            except Exception:
                pass
            task_store.pop(task_id, None)
            raise HTTPException(status_code=502, detail=f"Could not start first video pipeline: {exc}")

    monitor_task = asyncio.create_task(_monitor_task(task_id))
    task_store[task_id]["_monitor_task"] = monitor_task
    return TaskResponse(task_id=task_id, status="started")


@app.get("/tasks/{task_id}/status")
async def get_task_status(task_id: str):
    info = task_store.get(task_id)
    if info is None:
        raise HTTPException(status_code=404, detail=f"Task '{task_id}' not found")

    instances: list[dict[str, Any]] = []
    async with httpx.AsyncClient() as client:
        try:
            response = await client.get(f"{PIPELINE_SERVER_URL}/pipelines/status", timeout=10.0)
            response.raise_for_status()
            instances = response.json()
        except Exception:
            instances = []

    video_statuses = []
    for entry in info["videos"]:
        match = next((item for item in instances if item.get("id") == entry["instance_id"]), None)
        live_state = (match.get("state", "") or "").upper() if match else entry["state"]
        video_statuses.append(
            {
                "video_index": entry["video_index"],
                "video_id": entry["video_id"],
                "source_video": entry["source_video"],
                "instance_id": entry["instance_id"],
                "state": live_state,
            }
        )

    current_index = info.get("current_video_index", 0)
    current_video = None
    if 0 <= current_index < len(info["videos"]):
        current_video = info["videos"][current_index]["source_video"]

    result: dict[str, Any] = {
        "task_id": task_id,
        "state": info["state"],
        "current_video_index": current_index,
        "current_video": current_video,
        "videos": video_statuses,
    }
    if "report" in info:
        result["report"] = info["report"]
    if "task_status_error" in info:
        result["task_status_error"] = info["task_status_error"]
    if "creation_persistence_error" in info:
        result["creation_persistence_error"] = info["creation_persistence_error"]
    return result


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("app:app", host="0.0.0.0", port=8080, reload=False)
