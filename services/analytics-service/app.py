"""
analytics-service — polls for completed tasks and computes CV/operational metrics.

Connects directly to PostgreSQL as the `analytics` role (password auth over TLS,
no client cert). Persists results to task_analytics + video_analytics tables and
writes JSON artifacts to ANALYTICS_OUTPUT_DIR.
"""

import asyncio
import json
import os
import ssl
import sys
from collections import defaultdict
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import asyncpg
import uvicorn
from dotenv import load_dotenv
from fastapi import FastAPI

load_dotenv()

ANALYTICS_POSTGRES_DSN = os.environ["ANALYTICS_POSTGRES_DSN"]
ANALYTICS_SSL_ROOT_CERT = os.getenv("ANALYTICS_SSL_ROOT_CERT", "/certs/ca.crt")
ANALYTICS_POLL_INTERVAL = float(os.getenv("ANALYTICS_POLL_INTERVAL_SECONDS", "30"))
ANALYTICS_OUTPUT_DIR = Path(os.getenv("ANALYTICS_OUTPUT_DIR", "/analytics"))


def _build_ssl_context() -> ssl.SSLContext | bool:
    """Build an SSL context that verifies the server CA cert but requires no client cert."""
    ca_file = ANALYTICS_SSL_ROOT_CERT
    if not os.path.exists(ca_file):
        print(f"[analytics] WARNING: CA cert not found at {ca_file}, using ssl=True (no verification)", file=sys.stderr)
        return True  # asyncpg accepts True to enable SSL without explicit verification
    ctx = ssl.create_default_context(cafile=ca_file)
    ctx.check_hostname = False  # internal Docker network — hostname may differ from cert CN
    ctx.verify_mode = ssl.CERT_REQUIRED
    return ctx


@asynccontextmanager
async def lifespan(app: FastAPI):
    ssl_ctx = _build_ssl_context()
    pool = await asyncpg.create_pool(
        dsn=ANALYTICS_POSTGRES_DSN,
        ssl=ssl_ctx,
        min_size=1,
        max_size=5,
    )
    app.state.pool = pool
    poll_task = asyncio.create_task(_poll_loop(pool))
    yield
    poll_task.cancel()
    try:
        await poll_task
    except asyncio.CancelledError:
        pass
    await pool.close()


app = FastAPI(title="analytics-service", lifespan=lifespan)


@app.get("/health")
async def health():
    pool: asyncpg.Pool = app.state.pool
    async with pool.acquire() as conn:
        await conn.fetchval("SELECT 1")
    return {"status": "ok"}


# ---------------------------------------------------------------------------
# Poll loop
# ---------------------------------------------------------------------------

async def _poll_loop(pool: asyncpg.Pool) -> None:
    while True:
        try:
            await _process_pending_tasks(pool)
        except Exception as exc:
            print(f"[analytics] poll error: {exc}", file=sys.stderr)
        await asyncio.sleep(ANALYTICS_POLL_INTERVAL)


async def _process_pending_tasks(pool: asyncpg.Pool) -> None:
    async with pool.acquire() as conn:
        tasks = await conn.fetch(
            """
            SELECT tr.task_id, tr.source_videos, tr.status,
                   tr.created_at, tr.completed_at, tr.tenant_id
            FROM task_runs tr
            LEFT JOIN task_analytics ta ON ta.task_id = tr.task_id
            WHERE tr.status IN ('completed', 'failed', 'partial')
              AND ta.task_id IS NULL
            ORDER BY tr.created_at ASC
            """
        )
    for task_row in tasks:
        try:
            await _analyze_task(pool, dict(task_row))
        except Exception as exc:
            print(f"[analytics] error analyzing task {task_row['task_id']}: {exc}", file=sys.stderr)


# ---------------------------------------------------------------------------
# Per-task analysis
# ---------------------------------------------------------------------------

async def _analyze_task(pool: asyncpg.Pool, task_row: dict) -> None:
    task_id = task_row["task_id"]
    print(f"[analytics] analyzing task {task_id}", file=sys.stderr)

    async with pool.acquire() as conn:
        video_rows = await conn.fetch(
            """
            SELECT video_id, source_video, status, started_at, completed_at, frames_processed
            FROM task_videos
            WHERE task_id = $1
            ORDER BY started_at ASC
            """,
            task_id,
        )
        report_rows = await conn.fetch(
            """
            SELECT source_video, frame_number, object_class, confidence
            FROM object_reports
            WHERE task_id = $1
            """,
            task_id,
        )
        detect_artifacts = await conn.fetch(
            """
            SELECT source_video, frame_number
            FROM pipeline_artifacts
            WHERE task_id = $1 AND stage_name = 'gvadetect.output'
            """,
            task_id,
        )
        track_artifacts = await conn.fetch(
            """
            SELECT source_video, payload
            FROM pipeline_artifacts
            WHERE task_id = $1 AND stage_name = 'gvatrack.output'
            """,
            task_id,
        )

    # Parse source_videos list
    raw_svs = task_row["source_videos"]
    source_videos: list[str] = (
        json.loads(raw_svs) if isinstance(raw_svs, str) else list(raw_svs)
    )

    # Build per-video lookup structures
    reports_by_video: dict[str, list] = defaultdict(list)
    for r in report_rows:
        reports_by_video[r["source_video"]].append(r)

    detect_frames_by_video: dict[str, set] = defaultdict(set)
    for r in detect_artifacts:
        if r["frame_number"] is not None:
            detect_frames_by_video[r["source_video"]].add(r["frame_number"])

    track_payloads_by_video: dict[str, list] = defaultdict(list)
    for r in track_artifacts:
        payload = r["payload"]
        if isinstance(payload, str):
            payload = json.loads(payload)
        track_payloads_by_video[r["source_video"]].append(payload)

    # Compute per-video metrics
    computed_at = datetime.now(timezone.utc)
    video_analytics_list: list[dict[str, Any]] = []

    for video_row in video_rows:
        video_id = str(video_row["video_id"])
        source_video = video_row["source_video"]
        video_status = video_row["status"]

        metrics = _compute_video_metrics(
            source_video=source_video,
            reports=reports_by_video.get(source_video, []),
            total_frames_set=detect_frames_by_video.get(source_video, set()),
            track_payloads=track_payloads_by_video.get(source_video, []),
        )

        video_analytics_list.append(
            {
                "video_id": video_id,
                "source_video": source_video,
                "status": video_status,
                "metrics": metrics,
            }
        )

    # Compute per-task operational metrics
    wall_clock_seconds: float | None = None
    if task_row["created_at"] and task_row["completed_at"]:
        wall_clock_seconds = (task_row["completed_at"] - task_row["created_at"]).total_seconds()
    elif task_row["created_at"]:
        ca = task_row["created_at"]
        if ca.tzinfo is None:
            ca = ca.replace(tzinfo=timezone.utc)
        wall_clock_seconds = (computed_at - ca).total_seconds()

    total_frames = sum(len(detect_frames_by_video.get(sv, set())) for sv in source_videos)
    videos_discovered = len(source_videos)
    videos_successfully_processed = sum(1 for v in video_rows if v["status"] == "completed")
    videos_failed = sum(1 for v in video_rows if v["status"] == "failed")
    videos_partial = sum(1 for v in video_rows if v["status"] == "partial")
    persisted_detection_count = sum(len(reports_by_video.get(sv, [])) for sv in source_videos)

    avg_fps: float | None = None
    throughput_vpm: float | None = None
    if wall_clock_seconds and wall_clock_seconds > 0:
        avg_fps = total_frames / wall_clock_seconds
        throughput_vpm = videos_successfully_processed / (wall_clock_seconds / 60)

    operational_metrics: dict[str, Any] = {
        "videos_discovered": videos_discovered,
        "videos_successfully_processed": videos_successfully_processed,
        "videos_failed": videos_failed,
        "videos_partial": videos_partial,
        "total_frames_processed": total_frames,
        "wall_clock_runtime_seconds": wall_clock_seconds,
        "average_processing_fps": avg_fps,
        "throughput_videos_per_minute": throughput_vpm,
        "persisted_detection_record_count": persisted_detection_count,
    }

    content_rollups = _compute_task_content_rollups(video_analytics_list, total_frames)
    analytics_status = task_row["status"]

    # Persist to DB
    async with pool.acquire() as conn:
        for va in video_analytics_list:
            await conn.execute(
                """
                INSERT INTO video_analytics (video_id, task_id, source_video, status, metrics, computed_at)
                VALUES ($1::uuid, $2, $3, $4, $5::jsonb, $6)
                ON CONFLICT (video_id) DO UPDATE
                  SET status = EXCLUDED.status,
                      metrics = EXCLUDED.metrics,
                      computed_at = EXCLUDED.computed_at
                """,
                va["video_id"],
                task_id,
                va["source_video"],
                va["status"],
                json.dumps(va["metrics"]),
                computed_at,
            )

        artifact_path = str(ANALYTICS_OUTPUT_DIR / f"{task_id}.json")
        await conn.execute(
            """
            INSERT INTO task_analytics
              (task_id, schema_version, status, operational_metrics, content_rollups, artifact_path, computed_at)
            VALUES ($1, '1.0', $2, $3::jsonb, $4::jsonb, $5, $6)
            ON CONFLICT (task_id) DO UPDATE
              SET status = EXCLUDED.status,
                  operational_metrics = EXCLUDED.operational_metrics,
                  content_rollups = EXCLUDED.content_rollups,
                  artifact_path = EXCLUDED.artifact_path,
                  computed_at = EXCLUDED.computed_at
            """,
            task_id,
            analytics_status,
            json.dumps(operational_metrics),
            json.dumps(content_rollups),
            artifact_path,
            computed_at,
        )

    _write_json_artifact(
        task_id=task_id,
        analytics_status=analytics_status,
        operational_metrics=operational_metrics,
        content_rollups=content_rollups,
        video_analytics_list=video_analytics_list,
        computed_at=computed_at,
        artifact_path=artifact_path,
    )
    print(f"[analytics] task {task_id} analyzed → {artifact_path}", file=sys.stderr)


# ---------------------------------------------------------------------------
# Metric computation
# ---------------------------------------------------------------------------

def _compute_video_metrics(
    source_video: str,
    reports: list,
    total_frames_set: set,
    track_payloads: list,
) -> dict[str, Any]:
    """Compute per-video CV/content metrics from persisted detections and track artifacts."""
    object_counts: dict[str, int] = defaultdict(int)
    frames_with_detections_set: set[int] = set()
    frames_by_class: dict[str, set] = defaultdict(set)
    objects_per_frame_per_class: dict[str, dict[int, int]] = defaultdict(lambda: defaultdict(int))

    for r in reports:
        cls = r["object_class"]
        fn = r["frame_number"]
        object_counts[cls] += 1
        frames_with_detections_set.add(fn)
        frames_by_class[cls].add(fn)
        objects_per_frame_per_class[cls][fn] += 1

    frames_with_detections = len(frames_with_detections_set)
    frames_with_detections_by_class = {cls: len(fns) for cls, fns in frames_by_class.items()}
    max_objects_in_frame_by_class = {
        cls: max(counts.values()) if counts else 0
        for cls, counts in objects_per_frame_per_class.items()
    }

    # unique_track_counts_by_class from gvatrack payloads
    track_ids_by_class: dict[str, set] = defaultdict(set)
    for payload in track_payloads:
        tracked_objects = payload.get("tracked_objects", [])
        for obj in tracked_objects:
            label = obj.get("label", "")
            track_id = (
                obj.get("track_id")
                or obj.get("object_id")
                or obj.get("tracking_id")
            )
            if label and track_id is not None:
                track_ids_by_class[label].add(str(track_id))
    unique_track_counts_by_class = {cls: len(ids) for cls, ids in track_ids_by_class.items()}

    total_frames = len(total_frames_set)
    detection_density = frames_with_detections / total_frames if total_frames > 0 else 0.0
    has_valid_events = len(reports) > 0
    # event_counts_by_class: accepted detections are the events in this system
    event_counts_by_class = dict(object_counts)

    return {
        "object_counts_by_class": dict(object_counts),
        "event_counts_by_class": event_counts_by_class,
        "unique_track_counts_by_class": unique_track_counts_by_class,
        "frames_with_detections": frames_with_detections,
        "frames_with_detections_by_class": frames_with_detections_by_class,
        "max_objects_in_frame_by_class": max_objects_in_frame_by_class,
        "has_valid_events": has_valid_events,
        "detection_density": detection_density,
        "total_frames_in_video": total_frames,
    }


def _compute_task_content_rollups(
    video_analytics_list: list[dict[str, Any]],
    total_frames_processed: int,
) -> dict[str, Any]:
    """Aggregate per-video content metrics across all videos in the task."""
    object_counts: dict[str, int] = defaultdict(int)
    event_counts: dict[str, int] = defaultdict(int)
    unique_track_sums: dict[str, int] = defaultdict(int)
    total_frames_with_detections = 0
    frames_with_detections_by_class: dict[str, int] = defaultdict(int)
    videos_with_valid_events = 0

    for va in video_analytics_list:
        m = va["metrics"]
        for cls, cnt in m.get("object_counts_by_class", {}).items():
            object_counts[cls] += cnt
        for cls, cnt in m.get("event_counts_by_class", {}).items():
            event_counts[cls] += cnt
        for cls, cnt in m.get("unique_track_counts_by_class", {}).items():
            # Track IDs are local to each video; sum the per-video unique counts
            unique_track_sums[cls] += cnt
        total_frames_with_detections += m.get("frames_with_detections", 0)
        for cls, cnt in m.get("frames_with_detections_by_class", {}).items():
            frames_with_detections_by_class[cls] += cnt
        if m.get("has_valid_events", False):
            videos_with_valid_events += 1

    detection_density = (
        total_frames_with_detections / total_frames_processed
        if total_frames_processed > 0
        else 0.0
    )

    return {
        "object_counts_by_class": dict(object_counts),
        "event_counts_by_class": dict(event_counts),
        "unique_track_counts_by_class": dict(unique_track_sums),
        "frames_with_detections": total_frames_with_detections,
        "frames_with_detections_by_class": dict(frames_with_detections_by_class),
        "videos_with_valid_events": videos_with_valid_events,
        "detection_density": detection_density,
    }


# ---------------------------------------------------------------------------
# JSON artifact output
# ---------------------------------------------------------------------------

def _write_json_artifact(
    task_id: str,
    analytics_status: str,
    operational_metrics: dict[str, Any],
    content_rollups: dict[str, Any],
    video_analytics_list: list[dict[str, Any]],
    computed_at: datetime,
    artifact_path: str,
) -> None:
    ANALYTICS_OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    output = {
        "schema_version": "1.0",
        "task_id": task_id,
        "status": analytics_status,
        "operational_metrics": operational_metrics,
        "content_rollups": content_rollups,
        "videos": [
            {
                "video_id": va["video_id"],
                "source_video": va["source_video"],
                "status": va["status"],
                "metrics": va["metrics"],
            }
            for va in video_analytics_list
        ],
        "computed_at": computed_at.isoformat(),
    }
    with open(artifact_path, "w", encoding="utf-8") as f:
        json.dump(output, f, indent=2, default=str)


if __name__ == "__main__":
    uvicorn.run("app:app", host="0.0.0.0", port=8083, reload=False)
