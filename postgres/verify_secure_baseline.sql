\echo 'TLS and certificate identity for the current session'
SELECT ssl, version, client_dn, client_serial
FROM pg_stat_ssl
WHERE pid = pg_backend_pid();

\echo 'Seeded authorization baseline'
SELECT principal_name, tenant_id, allowed_categories, allowed_sources, may_write, encrypt_summary
FROM auth_principals
WHERE principal_name = 'writer';

\echo 'Seeded task baseline'
SELECT task_id, tenant_id, source_videos, requested_categories, status
FROM task_runs
WHERE task_id = 'task-fixture-001';

\echo 'Seeded task video baseline'
SELECT task_id, video_index, source_video, status
FROM task_videos
WHERE task_id = 'task-fixture-001'
ORDER BY video_index ASC;

\echo 'Pipeline artifact storage is available'
SELECT to_regclass('public.pipeline_artifacts') AS pipeline_artifacts_table;

\echo 'Recent pipeline artifacts'
SELECT
  producer_service,
  stage_name,
  artifact_type,
  frame_number,
  occurred_at
FROM pipeline_artifacts
ORDER BY occurred_at DESC
LIMIT 20;

\echo 'Encrypted summaries should be opaque bytea and never plaintext'
SELECT
  id,
  encode(summary_text_encrypted, 'base64') AS summary_text_encrypted_base64,
  octet_length(summary_text_encrypted) AS ciphertext_bytes
FROM object_reports
LIMIT 5;
