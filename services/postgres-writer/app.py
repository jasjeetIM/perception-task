import json
import os
import re
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any, Literal, Optional
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import asyncpg
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query
from fastapi.encoders import jsonable_encoder
from pydantic import BaseModel, Field, model_validator

load_dotenv()

POSTGRES_DSN = os.environ["POSTGRES_DSN"]
POSTGRES_SSL_CERT = os.getenv("POSTGRES_SSL_CERT", "/certs/client.crt")
POSTGRES_SSL_KEY = os.getenv("POSTGRES_SSL_KEY", "/certs/client.key")
POSTGRES_SSL_ROOT_CERT = os.getenv("POSTGRES_SSL_ROOT_CERT", "/certs/ca.crt")
DEFAULT_TENANT_ID = os.getenv("WRITER_DEFAULT_TENANT_ID", "tenant-a")
DEFAULT_PRINCIPAL_NAME = os.getenv("WRITER_DEFAULT_PRINCIPAL_NAME", "writer")
DEFAULT_ENCRYPTION_KEY = os.getenv("REPORT_ENCRYPTION_KEY", "dev-only-change-me")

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


def _now_utc() -> datetime:
    return datetime.now(timezone.utc)


def _build_dsn(base_dsn: str) -> str:
    """Ensure asyncpg always connects with TLS and certificate validation."""
    parsed = urlsplit(base_dsn)
    query_items = dict(parse_qsl(parsed.query, keep_blank_values=True))
    query_items.update(
        {
            "sslmode": "verify-full",
            "sslcert": POSTGRES_SSL_CERT,
            "sslkey": POSTGRES_SSL_KEY,
            "sslrootcert": POSTGRES_SSL_ROOT_CERT,
        }
    )
    return urlunsplit(parsed._replace(query=urlencode(query_items)))


@asynccontextmanager
async def lifespan(app: FastAPI):
    pool = await asyncpg.create_pool(
        dsn=_build_dsn(POSTGRES_DSN),
        min_size=1,
        max_size=10,
    )
    app.state.pool = pool
    yield
    await pool.close()


app = FastAPI(title="postgres-writer", version="3.0.0", lifespan=lifespan)


class BBox(BaseModel):
    x: float
    y: float
    w: float
    h: float


class TaskRunRegistration(BaseModel):
    tenant_id: str = Field(min_length=1)
    principal_name: str = Field(min_length=1)
    task_id: str = Field(min_length=1)
    source_videos: list[str] = Field(min_length=1)
    requested_categories: list[str] = Field(min_length=1)


class TaskContext(BaseModel):
    task_id: str = Field(min_length=1)
    source_video: str = Field(min_length=1)
    requested_categories: list[str] | None = None


class PipelineArtifactIn(BaseModel):
    producer_service: str = Field(min_length=1)
    stage_name: str = Field(min_length=1)
    artifact_type: str = Field(min_length=1)
    payload: dict[str, Any] = Field(default_factory=dict)
    frame_number: int | None = Field(default=None, ge=0)
    occurred_at: datetime = Field(default_factory=_now_utc)


class ObjectReportIn(BaseModel):
    frame_number: int = Field(ge=0)
    object_class: str = Field(min_length=1)
    confidence: float = Field(ge=0.0, le=1.0)
    bbox: BBox
    summary_text: str = Field(min_length=1)


class PersistPipelineDataRequest(BaseModel):
    tenant_id: str = Field(min_length=1)
    principal_name: str = Field(min_length=1)
    task: TaskContext
    artifacts: list[PipelineArtifactIn] = Field(default_factory=list)
    reports: list[ObjectReportIn] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_non_empty_batch(self) -> "PersistPipelineDataRequest":
        if self.task.requested_categories is None and not self.artifacts and not self.reports:
            raise ValueError("request must include requested_categories, artifacts, or reports")
        return self


class ObjectReportWriteRequest(BaseModel):
    tenant_id: str = Field(min_length=1)
    principal_name: str = Field(min_length=1)
    task_id: str = Field(min_length=1)
    source_video: str = Field(min_length=1)
    reports: list[ObjectReportIn] = Field(min_length=1)


class ObjectReportOut(BaseModel):
    id: str
    tenant_id: str
    task_id: str
    source_video: str
    frame_number: int
    object_class: str
    confidence: float
    bbox: dict[str, Any]
    summary_text_encrypted: str
    created_by: str
    created_at: str


class PipelineArtifactOut(BaseModel):
    id: str
    tenant_id: str
    task_id: str
    source_video: str
    producer_service: str
    stage_name: str
    artifact_type: str
    frame_number: int | None
    payload: dict[str, Any]
    occurred_at: str
    created_by: str
    created_at: str


class TaskVideoUpsert(BaseModel):
    task_id: str = Field(min_length=1)
    video_id: str = Field(min_length=1)
    video_index: int = Field(ge=0)
    source_video: str = Field(min_length=1)


class TaskVideoStatusUpdate(BaseModel):
    status: Literal["pending", "running", "completed", "failed", "partial"]
    frames_processed: Optional[int] = None


class TaskRunStatusUpdate(BaseModel):
    status: Literal["running", "completed", "failed", "partial"]


class TaskVideosRequest(BaseModel):
    tenant_id: str = Field(min_length=1)
    principal_name: str = Field(min_length=1)
    videos: list[TaskVideoUpsert] = Field(min_length=1)


def _decode_jsonb(value: Any) -> Any:
    if isinstance(value, str):
        return json.loads(value)
    return value


def _encode_json(value: Any) -> str:
    return json.dumps(jsonable_encoder(value), separators=(",", ":"))


def _normalize_token(value: str) -> str:
    collapsed = re.sub(r"[\s_-]+", " ", value.strip().lower())
    return collapsed.strip()


def _normalize_category(category: str) -> str:
    normalized = _normalize_token(category)
    return _CATEGORY_ALIASES.get(normalized, normalized)


async def _set_session_context(
    conn: asyncpg.Connection,
    *,
    tenant_id: str,
    principal_name: str,
    encryption_key: str,
) -> None:
    await conn.execute("SELECT set_config('app.tenant_id', $1, true)", tenant_id)
    await conn.execute("SELECT set_config('app.principal_name', $1, true)", principal_name)
    await conn.execute("SELECT set_config('app.encryption_key', $1, true)", encryption_key)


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


def _normalize_source_videos(source_videos: list[str]) -> list[str]:
    seen: set[str] = set()
    normalized_videos: list[str] = []
    for source_video in source_videos:
        stripped = source_video.strip()
        if not stripped or stripped in seen:
            continue
        seen.add(stripped)
        normalized_videos.append(stripped)
    return normalized_videos


async def _validate_principal_for_task_run(
    conn: asyncpg.Connection,
    *,
    tenant_id: str,
    principal_name: str,
    source_videos: list[str],
    requested_categories: list[str],
) -> None:
    principal = await conn.fetchrow(
        """
        SELECT tenant_id, allowed_categories, allowed_sources, may_write
        FROM auth_principals
        WHERE principal_name = $1
        """,
        principal_name,
    )
    if principal is None:
        raise HTTPException(status_code=403, detail=f"Unknown principal '{principal_name}'")
    allowed_categories = _decode_jsonb(principal["allowed_categories"])
    allowed_sources = _decode_jsonb(principal["allowed_sources"])
    if not principal["may_write"]:
        raise HTTPException(status_code=403, detail=f"Principal '{principal_name}' may not write")
    if principal["tenant_id"] != tenant_id:
        raise HTTPException(status_code=403, detail="Principal tenant mismatch")
    for source_video in source_videos:
        if source_video not in allowed_sources:
            raise HTTPException(status_code=403, detail=f"Source '{source_video}' is not allowed")
    disallowed = [category for category in requested_categories if category not in allowed_categories]
    if disallowed:
        raise HTTPException(
            status_code=403,
            detail=f"Requested categories are not allowed for principal '{principal_name}': {', '.join(disallowed)}",
        )


async def _upsert_task_run(conn: asyncpg.Connection, payload: TaskRunRegistration) -> None:
    source_videos = _normalize_source_videos(payload.source_videos)
    if not source_videos:
        raise HTTPException(status_code=422, detail="source_videos cannot be empty")
    requested_categories = _normalize_categories(payload.requested_categories)
    if not requested_categories:
        raise HTTPException(status_code=422, detail="requested_categories cannot be empty")

    await _validate_principal_for_task_run(
        conn,
        tenant_id=payload.tenant_id,
        principal_name=payload.principal_name,
        source_videos=source_videos,
        requested_categories=requested_categories,
    )

    requested_categories_json = _encode_json(requested_categories)
    source_videos_json = _encode_json(source_videos)
    await conn.execute(
        """
        INSERT INTO task_runs (task_id, tenant_id, source_videos, requested_categories)
        VALUES ($1, current_setting('app.tenant_id', false), $2::jsonb, $3::jsonb)
        ON CONFLICT (task_id) DO NOTHING
        """,
        payload.task_id,
        source_videos_json,
        requested_categories_json,
    )

    task_run = await conn.fetchrow(
        """
        SELECT tenant_id, source_videos, requested_categories
        FROM task_runs
        WHERE task_id = $1
        """,
        payload.task_id,
    )
    if task_run is None:
        raise HTTPException(status_code=500, detail="task run registration failed unexpectedly")
    persisted_source_videos = _decode_jsonb(task_run["source_videos"])
    persisted_categories = sorted(_decode_jsonb(task_run["requested_categories"]))
    requested_categories_sorted = sorted(requested_categories)
    if task_run["tenant_id"] != payload.tenant_id:
        raise HTTPException(status_code=409, detail="task run already exists with different tenant")
    if persisted_source_videos != source_videos:
        raise HTTPException(status_code=409, detail="task run already exists with different source_videos")
    if persisted_categories != requested_categories_sorted:
        raise HTTPException(status_code=409, detail="task run already exists with different requested categories")


async def _insert_pipeline_artifacts(
    conn: asyncpg.Connection,
    *,
    task_id: str,
    source_video: str,
    artifacts: list[PipelineArtifactIn],
) -> list[str]:
    if not artifacts:
        return []

    inserted = await conn.fetch(
        """
        INSERT INTO pipeline_artifacts (
            tenant_id,
            task_id,
            source_video,
            producer_service,
            stage_name,
            artifact_type,
            frame_number,
            payload,
            occurred_at,
            created_by
        )
        SELECT
            current_setting('app.tenant_id', false),
            $1,
            $2,
            row_data.producer_service,
            row_data.stage_name,
            row_data.artifact_type,
            row_data.frame_number,
            row_data.payload::jsonb,
            row_data.occurred_at,
            current_setting('app.principal_name', false)
        FROM UNNEST($3::text[], $4::text[], $5::text[], $6::bigint[], $7::text[], $8::timestamptz[])
          AS row_data(producer_service, stage_name, artifact_type, frame_number, payload, occurred_at)
        RETURNING id
        """,
        task_id,
        source_video,
        [artifact.producer_service for artifact in artifacts],
        [artifact.stage_name for artifact in artifacts],
        [artifact.artifact_type for artifact in artifacts],
        [artifact.frame_number for artifact in artifacts],
        [_encode_json(artifact.payload) for artifact in artifacts],
        [artifact.occurred_at for artifact in artifacts],
    )
    return [str(row["id"]) for row in inserted]


async def _insert_object_reports(
    conn: asyncpg.Connection,
    *,
    task_id: str,
    source_video: str,
    reports: list[ObjectReportIn],
) -> list[str]:
    if not reports:
        return []

    rows = []
    for report in reports:
        rows.append(
            (
                task_id,
                source_video,
                report.frame_number,
                _normalize_category(report.object_class),
                report.confidence,
                _encode_json(report.bbox.model_dump()),
                report.summary_text,
            )
        )

    inserted = await conn.fetch(
        """
        INSERT INTO object_reports (
            tenant_id,
            task_id,
            source_video,
            frame_number,
            object_class,
            confidence,
            bbox,
            summary_text_encrypted,
            created_by
        )
        SELECT
            current_setting('app.tenant_id', false),
            $1,
            $2,
            row_data.frame_number,
            row_data.object_class,
            row_data.confidence,
            row_data.bbox::jsonb,
            pgp_sym_encrypt(row_data.summary_text, current_setting('app.encryption_key', false)),
            current_setting('app.principal_name', false)
        FROM UNNEST($3::bigint[], $4::text[], $5::double precision[], $6::text[], $7::text[])
          AS row_data(frame_number, object_class, confidence, bbox, summary_text)
        RETURNING id
        """,
        task_id,
        source_video,
        [row[2] for row in rows],
        [row[3] for row in rows],
        [row[4] for row in rows],
        [row[5] for row in rows],
        [row[6] for row in rows],
    )
    return [str(row["id"]) for row in inserted]


async def _persist_pipeline_data(conn: asyncpg.Connection, payload: PersistPipelineDataRequest) -> dict[str, Any]:
    task_registered = False
    if payload.task.requested_categories is not None:
        await _upsert_task_run(
            conn,
            TaskRunRegistration(
                tenant_id=payload.tenant_id,
                principal_name=payload.principal_name,
                task_id=payload.task.task_id,
                source_videos=[payload.task.source_video],
                requested_categories=payload.task.requested_categories,
            ),
        )
        task_registered = True

    artifact_ids = await _insert_pipeline_artifacts(
        conn,
        task_id=payload.task.task_id,
        source_video=payload.task.source_video,
        artifacts=payload.artifacts,
    )
    report_ids = await _insert_object_reports(
        conn,
        task_id=payload.task.task_id,
        source_video=payload.task.source_video,
        reports=payload.reports,
    )

    return {
        "task_registered": task_registered,
        "artifacts_written": len(artifact_ids),
        "artifact_ids": artifact_ids,
        "rows_written": len(report_ids),
        "object_report_ids": report_ids,
    }


async def _run_persist_request(payload: PersistPipelineDataRequest) -> dict[str, Any]:
    pool: asyncpg.Pool = app.state.pool
    try:
        async with pool.acquire() as conn:
            async with conn.transaction():
                await _set_session_context(
                    conn,
                    tenant_id=payload.tenant_id,
                    principal_name=payload.principal_name,
                    encryption_key=DEFAULT_ENCRYPTION_KEY,
                )
                return await _persist_pipeline_data(conn, payload)
    except HTTPException:
        raise
    except asyncpg.PostgresError as exc:
        raise HTTPException(status_code=400, detail=f"pipeline data persist failed: {exc}") from exc


@app.get("/health")
async def health():
    pool: asyncpg.Pool = app.state.pool
    async with pool.acquire() as conn:
        await conn.fetchval("SELECT 1")
    return {"status": "ok"}


@app.post("/pipeline-data", status_code=201)
async def persist_pipeline_data(payload: PersistPipelineDataRequest):
    result = await _run_persist_request(payload)
    return {
        "status": "persisted",
        "task_id": payload.task.task_id,
        "tenant_id": payload.tenant_id,
        "principal_name": payload.principal_name,
        **result,
    }


@app.post("/task-runs", status_code=201)
async def register_task_run(payload: TaskRunRegistration):
    pool: asyncpg.Pool = app.state.pool
    try:
        async with pool.acquire() as conn:
            async with conn.transaction():
                await _set_session_context(
                    conn,
                    tenant_id=payload.tenant_id,
                    principal_name=payload.principal_name,
                    encryption_key=DEFAULT_ENCRYPTION_KEY,
                )
                await _upsert_task_run(conn, payload)
    except HTTPException:
        raise
    except asyncpg.PostgresError as exc:
        raise HTTPException(status_code=400, detail=f"task run registration failed: {exc}") from exc
    return {
        "status": "registered",
        "task_id": payload.task_id,
        "tenant_id": payload.tenant_id,
        "principal_name": payload.principal_name,
        "task_registered": True,
    }


@app.post("/task-videos", status_code=201)
async def upsert_task_videos(payload: TaskVideosRequest):
    pool: asyncpg.Pool = app.state.pool
    async with pool.acquire() as conn:
        async with conn.transaction():
            await _set_session_context(
                conn,
                tenant_id=payload.tenant_id,
                principal_name=payload.principal_name,
                encryption_key=DEFAULT_ENCRYPTION_KEY,
            )
            normalized_by_task: dict[str, list[str]] = {}
            for v in payload.videos:
                if v.task_id not in normalized_by_task:
                    task_row = await conn.fetchrow(
                        """
                        SELECT source_videos
                        FROM task_runs
                        WHERE task_id = $1
                        """,
                        v.task_id,
                    )
                    if task_row is None:
                        raise HTTPException(status_code=404, detail=f"Task '{v.task_id}' not found")
                    normalized_by_task[v.task_id] = _decode_jsonb(task_row["source_videos"])
                if v.source_video not in normalized_by_task[v.task_id]:
                    raise HTTPException(
                        status_code=409,
                        detail=f"Task '{v.task_id}' does not include source_video '{v.source_video}'",
                    )
                await conn.execute(
                    """
                    INSERT INTO task_videos (video_id, task_id, video_index, source_video)
                    VALUES ($1::uuid, $2, $3, $4)
                    ON CONFLICT (task_id, source_video) DO UPDATE
                    SET video_index = EXCLUDED.video_index
                    """,
                    v.video_id,
                    v.task_id,
                    v.video_index,
                    v.source_video,
                )
    return {"status": "ok", "video_count": len(payload.videos)}


@app.patch("/task-runs/{task_id}/status", status_code=200)
async def update_task_run_status(
    task_id: str,
    payload: TaskRunStatusUpdate,
    tenant_id: str = Query(default=DEFAULT_TENANT_ID),
    principal_name: str = Query(default=DEFAULT_PRINCIPAL_NAME),
):
    pool: asyncpg.Pool = app.state.pool
    async with pool.acquire() as conn:
        async with conn.transaction():
            await _set_session_context(
                conn,
                tenant_id=tenant_id,
                principal_name=principal_name,
                encryption_key=DEFAULT_ENCRYPTION_KEY,
            )
            now = _now_utc()
            await conn.execute(
                """
                UPDATE task_runs
                SET status = $2,
                    completed_at = CASE WHEN $2 IN ('completed','failed','partial') THEN $3 ELSE completed_at END
                WHERE task_id = $1
                """,
                task_id,
                payload.status,
                now,
            )
    return {"status": "ok", "task_id": task_id}


@app.patch("/task-videos/{video_id}/status", status_code=200)
async def update_task_video_status(
    video_id: str,
    payload: TaskVideoStatusUpdate,
    tenant_id: str = Query(default=DEFAULT_TENANT_ID),
    principal_name: str = Query(default=DEFAULT_PRINCIPAL_NAME),
):
    pool: asyncpg.Pool = app.state.pool
    async with pool.acquire() as conn:
        async with conn.transaction():
            await _set_session_context(
                conn,
                tenant_id=tenant_id,
                principal_name=principal_name,
                encryption_key=DEFAULT_ENCRYPTION_KEY,
            )
            now = _now_utc()
            await conn.execute(
                """
                UPDATE task_videos
                SET status = $2,
                    started_at = CASE WHEN $2 = 'running' AND started_at IS NULL THEN $3 ELSE started_at END,
                    completed_at = CASE WHEN $2 IN ('completed','failed','partial') THEN $3 ELSE completed_at END,
                    frames_processed = COALESCE($4, frames_processed)
                WHERE video_id = $1::uuid
                """,
                video_id,
                payload.status,
                now,
                payload.frames_processed,
            )
    return {"status": "ok", "video_id": video_id}


@app.post("/reports", status_code=201)
async def create_reports(payload: ObjectReportWriteRequest):
    result = await _run_persist_request(
        PersistPipelineDataRequest(
            tenant_id=payload.tenant_id,
            principal_name=payload.principal_name,
            task=TaskContext(
                task_id=payload.task_id,
                source_video=payload.source_video,
            ),
            reports=payload.reports,
        )
    )
    return {
        "task_id": payload.task_id,
        "tenant_id": payload.tenant_id,
        "principal_name": payload.principal_name,
        "rows_written": result["rows_written"],
        "object_report_ids": result["object_report_ids"],
    }


@app.get("/reports/{task_id}")
async def get_reports(
    task_id: str,
    tenant_id: str = Query(default=DEFAULT_TENANT_ID),
    principal_name: str = Query(default=DEFAULT_PRINCIPAL_NAME),
):
    pool: asyncpg.Pool = app.state.pool
    async with pool.acquire() as conn:
        async with conn.transaction():
            await _set_session_context(
                conn,
                tenant_id=tenant_id,
                principal_name=principal_name,
                encryption_key=DEFAULT_ENCRYPTION_KEY,
            )
            rows = await conn.fetch(
                """
                SELECT
                    id,
                    tenant_id,
                    task_id,
                    source_video,
                    frame_number,
                    object_class,
                    confidence,
                    bbox,
                    encode(summary_text_encrypted, 'base64') AS summary_text_encrypted,
                    created_by,
                    created_at
                FROM object_reports
                WHERE task_id = $1
                ORDER BY created_at ASC, frame_number ASC, id ASC
                """,
                task_id,
            )
    if not rows:
        raise HTTPException(status_code=404, detail=f"No reports found for task_id '{task_id}'")

    return {
        "task_id": task_id,
        "tenant_id": tenant_id,
        "principal_name": principal_name,
        "rows": [
            ObjectReportOut(
                id=str(row["id"]),
                tenant_id=row["tenant_id"],
                task_id=row["task_id"],
                source_video=row["source_video"],
                frame_number=row["frame_number"],
                object_class=row["object_class"],
                confidence=row["confidence"],
                bbox=_decode_jsonb(row["bbox"]),
                summary_text_encrypted=row["summary_text_encrypted"],
                created_by=row["created_by"],
                created_at=row["created_at"].isoformat(),
            ).model_dump()
            for row in rows
        ],
    }


@app.get("/artifacts/{task_id}")
async def get_artifacts(
    task_id: str,
    tenant_id: str = Query(default=DEFAULT_TENANT_ID),
    principal_name: str = Query(default=DEFAULT_PRINCIPAL_NAME),
    producer_service: str | None = Query(default=None),
    stage_name: str | None = Query(default=None),
):
    pool: asyncpg.Pool = app.state.pool
    async with pool.acquire() as conn:
        async with conn.transaction():
            await _set_session_context(
                conn,
                tenant_id=tenant_id,
                principal_name=principal_name,
                encryption_key=DEFAULT_ENCRYPTION_KEY,
            )
            rows = await conn.fetch(
                """
                SELECT
                    id,
                    tenant_id,
                    task_id,
                    source_video,
                    producer_service,
                    stage_name,
                    artifact_type,
                    frame_number,
                    payload,
                    occurred_at,
                    created_by,
                    created_at
                FROM pipeline_artifacts
                WHERE task_id = $1
                  AND ($2::text IS NULL OR producer_service = $2)
                  AND ($3::text IS NULL OR stage_name = $3)
                ORDER BY occurred_at ASC, created_at ASC, id ASC
                """,
                task_id,
                producer_service,
                stage_name,
            )
    if not rows:
        raise HTTPException(status_code=404, detail=f"No artifacts found for task_id '{task_id}'")

    return {
        "task_id": task_id,
        "tenant_id": tenant_id,
        "principal_name": principal_name,
        "rows": [
            PipelineArtifactOut(
                id=str(row["id"]),
                tenant_id=row["tenant_id"],
                task_id=row["task_id"],
                source_video=row["source_video"],
                producer_service=row["producer_service"],
                stage_name=row["stage_name"],
                artifact_type=row["artifact_type"],
                frame_number=row["frame_number"],
                payload=_decode_jsonb(row["payload"]),
                occurred_at=row["occurred_at"].isoformat(),
                created_by=row["created_by"],
                created_at=row["created_at"].isoformat(),
            ).model_dump()
            for row in rows
        ],
    }


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("app:app", host="0.0.0.0", port=8082, reload=False)
