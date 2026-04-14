CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS pgcrypto;

DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'report_writer') THEN
    CREATE ROLE report_writer NOLOGIN;
  END IF;
END
$$;

DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'writer') THEN
    CREATE ROLE writer LOGIN;
  END IF;
END
$$;

DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'analytics') THEN
    CREATE ROLE analytics LOGIN PASSWORD 'analytics_dev_password';
  END IF;
END
$$;

ALTER ROLE writer NOSUPERUSER NOCREATEDB NOCREATEROLE INHERIT NOREPLICATION;
GRANT report_writer TO writer;

REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO report_writer;
GRANT USAGE ON SCHEMA public TO analytics;

DROP TABLE IF EXISTS video_analytics CASCADE;
DROP TABLE IF EXISTS task_analytics CASCADE;
DROP TABLE IF EXISTS pipeline_artifacts CASCADE;
DROP TABLE IF EXISTS object_reports CASCADE;
DROP TABLE IF EXISTS auth_principals CASCADE;
DROP TABLE IF EXISTS task_videos CASCADE;
DROP TABLE IF EXISTS task_runs CASCADE;

CREATE TABLE task_runs (
  task_id TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  source_videos JSONB NOT NULL DEFAULT '[]'::jsonb,
  requested_categories JSONB NOT NULL DEFAULT '[]'::jsonb,
  status TEXT NOT NULL DEFAULT 'running',
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  completed_at TIMESTAMPTZ,
  CONSTRAINT task_runs_source_videos_is_array
    CHECK (jsonb_typeof(source_videos) = 'array'),
  CONSTRAINT task_runs_requested_categories_is_array
    CHECK (jsonb_typeof(requested_categories) = 'array'),
  CONSTRAINT task_runs_status_valid
    CHECK (status IN ('running', 'completed', 'failed', 'partial'))
);

CREATE TABLE task_videos (
  video_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
  task_id TEXT NOT NULL REFERENCES task_runs(task_id) ON DELETE RESTRICT,
  video_index INTEGER NOT NULL CHECK (video_index >= 0),
  source_video TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending',
  started_at TIMESTAMPTZ,
  completed_at TIMESTAMPTZ,
  frames_processed INTEGER,
  UNIQUE (task_id, source_video),
  UNIQUE (task_id, video_index),
  CONSTRAINT task_videos_status_valid
    CHECK (status IN ('pending', 'running', 'completed', 'failed', 'partial'))
);

CREATE TABLE auth_principals (
  principal_name TEXT PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  allowed_categories JSONB NOT NULL DEFAULT '[]'::jsonb,
  allowed_sources JSONB NOT NULL DEFAULT '[]'::jsonb,
  may_write BOOLEAN NOT NULL DEFAULT FALSE,
  encrypt_summary BOOLEAN NOT NULL DEFAULT TRUE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  CONSTRAINT auth_principals_allowed_categories_is_array
    CHECK (jsonb_typeof(allowed_categories) = 'array'),
  CONSTRAINT auth_principals_allowed_sources_is_array
    CHECK (jsonb_typeof(allowed_sources) = 'array')
);

CREATE TABLE object_reports (
  id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
  tenant_id TEXT NOT NULL,
  task_id TEXT NOT NULL REFERENCES task_runs(task_id) ON DELETE RESTRICT,
  source_video TEXT NOT NULL,
  frame_number BIGINT NOT NULL CHECK (frame_number >= 0),
  object_class TEXT NOT NULL,
  confidence DOUBLE PRECISION NOT NULL CHECK (confidence >= 0.0 AND confidence <= 1.0),
  bbox JSONB NOT NULL,
  summary_text_encrypted BYTEA,
  created_by TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  CONSTRAINT object_reports_bbox_is_object CHECK (jsonb_typeof(bbox) = 'object')
);

CREATE TABLE pipeline_artifacts (
  id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
  tenant_id TEXT NOT NULL,
  task_id TEXT NOT NULL REFERENCES task_runs(task_id) ON DELETE RESTRICT,
  source_video TEXT NOT NULL,
  producer_service TEXT NOT NULL,
  stage_name TEXT NOT NULL,
  artifact_type TEXT NOT NULL,
  frame_number BIGINT CHECK (frame_number IS NULL OR frame_number >= 0),
  payload JSONB NOT NULL,
  occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  created_by TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  CONSTRAINT pipeline_artifacts_payload_is_object CHECK (jsonb_typeof(payload) = 'object')
);

CREATE TABLE task_analytics (
  task_id TEXT PRIMARY KEY REFERENCES task_runs(task_id) ON DELETE RESTRICT,
  schema_version TEXT NOT NULL DEFAULT '1.0',
  status TEXT NOT NULL,
  operational_metrics JSONB NOT NULL DEFAULT '{}'::jsonb,
  content_rollups JSONB NOT NULL DEFAULT '{}'::jsonb,
  artifact_path TEXT,
  computed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE video_analytics (
  video_id UUID PRIMARY KEY REFERENCES task_videos(video_id) ON DELETE RESTRICT,
  task_id TEXT NOT NULL REFERENCES task_runs(task_id) ON DELETE RESTRICT,
  source_video TEXT NOT NULL,
  status TEXT NOT NULL,
  metrics JSONB NOT NULL DEFAULT '{}'::jsonb,
  computed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX object_reports_task_id_created_at_idx ON object_reports(task_id, created_at DESC);
CREATE INDEX object_reports_tenant_created_by_idx ON object_reports(tenant_id, created_by);
CREATE INDEX object_reports_object_class_idx ON object_reports(object_class);
CREATE INDEX object_reports_task_source_frame_idx ON object_reports(task_id, source_video, frame_number);
CREATE INDEX pipeline_artifacts_task_id_occurred_at_idx ON pipeline_artifacts(task_id, occurred_at ASC, id ASC);
CREATE INDEX pipeline_artifacts_service_stage_idx ON pipeline_artifacts(producer_service, stage_name, occurred_at DESC);
CREATE INDEX pipeline_artifacts_tenant_created_by_idx ON pipeline_artifacts(tenant_id, created_by);
CREATE INDEX pipeline_artifacts_task_source_stage_idx ON pipeline_artifacts(task_id, source_video, stage_name);
CREATE INDEX task_videos_task_id_idx ON task_videos(task_id);
CREATE INDEX task_videos_task_id_video_index_idx ON task_videos(task_id, video_index);
CREATE INDEX task_runs_status_idx ON task_runs(status, created_at);

CREATE OR REPLACE FUNCTION validate_object_report()
RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = public, pg_catalog
AS $$
DECLARE
  principal auth_principals%ROWTYPE;
  task task_runs%ROWTYPE;
  session_tenant TEXT;
  session_principal TEXT;
BEGIN
  session_tenant := current_setting('app.tenant_id', true);
  session_principal := current_setting('app.principal_name', true);

  IF session_tenant IS NULL OR session_principal IS NULL THEN
    RAISE EXCEPTION 'trusted application session context is missing';
  END IF;

  SELECT *
    INTO principal
    FROM auth_principals
   WHERE principal_name = session_principal;

  IF NOT FOUND THEN
    RAISE EXCEPTION 'principal "%" is not registered', session_principal;
  END IF;

  IF NOT principal.may_write THEN
    RAISE EXCEPTION 'principal "%" is not allowed to write', session_principal;
  END IF;

  IF NEW.created_by <> session_principal THEN
    RAISE EXCEPTION 'created_by must match session principal';
  END IF;

  IF NEW.tenant_id <> session_tenant THEN
    RAISE EXCEPTION 'tenant_id must match session tenant';
  END IF;

  IF principal.tenant_id <> NEW.tenant_id THEN
    RAISE EXCEPTION 'principal tenant mismatch for "%" and "%"', principal.tenant_id, NEW.tenant_id;
  END IF;

  IF NOT (principal.allowed_categories ? NEW.object_class) THEN
    RAISE EXCEPTION 'object_class "%" is not permitted for principal "%"', NEW.object_class, session_principal;
  END IF;

  IF NOT (principal.allowed_sources ? NEW.source_video) THEN
    RAISE EXCEPTION 'source_video "%" is not permitted for principal "%"', NEW.source_video, session_principal;
  END IF;

  IF principal.encrypt_summary AND NEW.summary_text_encrypted IS NULL THEN
    RAISE EXCEPTION 'principal "%" requires encrypted summaries', session_principal;
  END IF;

  SELECT *
    INTO task
    FROM task_runs
   WHERE task_id = NEW.task_id;

  IF NOT FOUND THEN
    RAISE EXCEPTION 'task "%" does not exist', NEW.task_id;
  END IF;

  IF task.tenant_id <> NEW.tenant_id THEN
    RAISE EXCEPTION 'task tenant mismatch for task "%" and tenant "%"', NEW.task_id, NEW.tenant_id;
  END IF;

  IF NOT (task.source_videos ? NEW.source_video) THEN
    RAISE EXCEPTION 'task "%" does not include source_video "%"', NEW.task_id, NEW.source_video;
  END IF;

  IF NOT (task.requested_categories ? NEW.object_class) THEN
    RAISE EXCEPTION 'task "%" does not authorize object_class "%"', NEW.task_id, NEW.object_class;
  END IF;

  RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS object_reports_validate_insert ON object_reports;
CREATE TRIGGER object_reports_validate_insert
BEFORE INSERT ON object_reports
FOR EACH ROW
EXECUTE FUNCTION validate_object_report();

CREATE OR REPLACE FUNCTION validate_pipeline_artifact()
RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = public, pg_catalog
AS $$
DECLARE
  principal auth_principals%ROWTYPE;
  task task_runs%ROWTYPE;
  session_tenant TEXT;
  session_principal TEXT;
BEGIN
  session_tenant := current_setting('app.tenant_id', true);
  session_principal := current_setting('app.principal_name', true);

  IF session_tenant IS NULL OR session_principal IS NULL THEN
    RAISE EXCEPTION 'trusted application session context is missing';
  END IF;

  SELECT *
    INTO principal
    FROM auth_principals
   WHERE principal_name = session_principal;

  IF NOT FOUND THEN
    RAISE EXCEPTION 'principal "%" is not registered', session_principal;
  END IF;

  IF NOT principal.may_write THEN
    RAISE EXCEPTION 'principal "%" is not allowed to write', session_principal;
  END IF;

  IF NEW.created_by <> session_principal THEN
    RAISE EXCEPTION 'created_by must match session principal';
  END IF;

  IF NEW.tenant_id <> session_tenant THEN
    RAISE EXCEPTION 'tenant_id must match session tenant';
  END IF;

  IF principal.tenant_id <> NEW.tenant_id THEN
    RAISE EXCEPTION 'principal tenant mismatch for "%" and "%"', principal.tenant_id, NEW.tenant_id;
  END IF;

  IF NOT (principal.allowed_sources ? NEW.source_video) THEN
    RAISE EXCEPTION 'source_video "%" is not permitted for principal "%"', NEW.source_video, session_principal;
  END IF;

  SELECT *
    INTO task
    FROM task_runs
   WHERE task_id = NEW.task_id;

  IF NOT FOUND THEN
    RAISE EXCEPTION 'task "%" does not exist', NEW.task_id;
  END IF;

  IF task.tenant_id <> NEW.tenant_id THEN
    RAISE EXCEPTION 'task tenant mismatch for task "%" and tenant "%"', NEW.task_id, NEW.tenant_id;
  END IF;

  IF NOT (task.source_videos ? NEW.source_video) THEN
    RAISE EXCEPTION 'task "%" does not include source_video "%"', NEW.task_id, NEW.source_video;
  END IF;

  RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS pipeline_artifacts_validate_insert ON pipeline_artifacts;
CREATE TRIGGER pipeline_artifacts_validate_insert
BEFORE INSERT ON pipeline_artifacts
FOR EACH ROW
EXECUTE FUNCTION validate_pipeline_artifact();

ALTER TABLE object_reports ENABLE ROW LEVEL SECURITY;
ALTER TABLE object_reports FORCE ROW LEVEL SECURITY;
ALTER TABLE pipeline_artifacts ENABLE ROW LEVEL SECURITY;
ALTER TABLE pipeline_artifacts FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS object_reports_select_policy ON object_reports;
CREATE POLICY object_reports_select_policy
ON object_reports
FOR SELECT
USING (
  tenant_id = current_setting('app.tenant_id', true)
  AND created_by = current_setting('app.principal_name', true)
);

DROP POLICY IF EXISTS object_reports_insert_policy ON object_reports;
CREATE POLICY object_reports_insert_policy
ON object_reports
FOR INSERT
WITH CHECK (
  tenant_id = current_setting('app.tenant_id', true)
  AND created_by = current_setting('app.principal_name', true)
);

DROP POLICY IF EXISTS pipeline_artifacts_select_policy ON pipeline_artifacts;
CREATE POLICY pipeline_artifacts_select_policy
ON pipeline_artifacts
FOR SELECT
USING (
  tenant_id = current_setting('app.tenant_id', true)
  AND created_by = current_setting('app.principal_name', true)
);

DROP POLICY IF EXISTS pipeline_artifacts_insert_policy ON pipeline_artifacts;
CREATE POLICY pipeline_artifacts_insert_policy
ON pipeline_artifacts
FOR INSERT
WITH CHECK (
  tenant_id = current_setting('app.tenant_id', true)
  AND created_by = current_setting('app.principal_name', true)
);

REVOKE ALL ON task_runs FROM PUBLIC;
REVOKE ALL ON task_videos FROM PUBLIC;
REVOKE ALL ON auth_principals FROM PUBLIC;
REVOKE ALL ON object_reports FROM PUBLIC;
REVOKE ALL ON pipeline_artifacts FROM PUBLIC;
REVOKE ALL ON task_analytics FROM PUBLIC;
REVOKE ALL ON video_analytics FROM PUBLIC;

GRANT SELECT, INSERT, UPDATE ON task_runs TO report_writer;
GRANT SELECT, INSERT, UPDATE ON task_videos TO report_writer;
GRANT SELECT ON auth_principals TO report_writer;
GRANT SELECT, INSERT ON object_reports TO report_writer;
GRANT SELECT, INSERT ON pipeline_artifacts TO report_writer;

GRANT SELECT ON task_runs TO analytics;
GRANT SELECT ON task_videos TO analytics;
GRANT SELECT ON auth_principals TO analytics;
GRANT SELECT ON object_reports TO analytics;
GRANT SELECT ON pipeline_artifacts TO analytics;
GRANT SELECT, INSERT, UPDATE ON task_analytics TO analytics;
GRANT SELECT, INSERT, UPDATE ON video_analytics TO analytics;

INSERT INTO auth_principals (
  principal_name,
  tenant_id,
  allowed_categories,
  allowed_sources,
  may_write,
  encrypt_summary
)
VALUES (
  'writer',
  'tenant-a',
  '["person", "vehicle", "bike"]'::jsonb,
  '[
    "car-detection.mp4",
    "classroom.mp4",
    "driver-action-recognition.mp4",
    "face-demographics-walking-and-pause.mp4",
    "face-demographics-walking.mp4",
    "head-pose-face-detection-female-and-male.mp4",
    "head-pose-face-detection-female.mp4",
    "head-pose-face-detection-male.mp4",
    "one-by-one-person-detection.mp4",
    "people-detection.mp4",
    "person-bicycle-car-detection.mp4",
    "store-aisle-detection.mp4",
    "worker-zone-detection.mp4"
  ]'::jsonb,
  TRUE,
  TRUE
)
ON CONFLICT (principal_name) DO UPDATE
SET tenant_id = EXCLUDED.tenant_id,
    allowed_categories = EXCLUDED.allowed_categories,
    allowed_sources = EXCLUDED.allowed_sources,
    may_write = EXCLUDED.may_write,
    encrypt_summary = EXCLUDED.encrypt_summary;

INSERT INTO task_runs (
  task_id,
  tenant_id,
  source_videos,
  requested_categories,
  status
)
VALUES (
  'task-fixture-001',
  'tenant-a',
  '["person-bicycle-car-detection.mp4"]'::jsonb,
  '["person", "vehicle", "bike"]'::jsonb,
  'completed'
)
ON CONFLICT (task_id) DO UPDATE
SET tenant_id = EXCLUDED.tenant_id,
    source_videos = EXCLUDED.source_videos,
    requested_categories = EXCLUDED.requested_categories,
    status = EXCLUDED.status;

INSERT INTO task_videos (task_id, video_index, source_video, status, started_at, completed_at)
VALUES ('task-fixture-001', 0, 'person-bicycle-car-detection.mp4', 'completed', NOW(), NOW())
ON CONFLICT (task_id, source_video) DO UPDATE
SET video_index = EXCLUDED.video_index,
    status = EXCLUDED.status,
    started_at = EXCLUDED.started_at,
    completed_at = EXCLUDED.completed_at;
