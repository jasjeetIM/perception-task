# Secure PostgreSQL Baseline

This directory now defines the secure reporting baseline used by the containerized writer service.

## What it enforces

- TLS-only writer access through `postgresql.conf` and `pg_hba.conf`
- Certificate-authenticated connections for the `writer` database user
- Unified writer-side persistence for task metadata, pipeline artifacts, and final report rows
- Server-side validation of tenant, task, source, and category constraints
- `pgcrypto` encryption for `summary_text_encrypted`
- Row-level security on `pipeline_artifacts` and `object_reports` using trusted session context from `app.tenant_id` and `app.principal_name`

## Baseline data

`init.sql` seeds one principal, one single-video task fixture, and one child `task_videos` row:

- `task-fixture-001`
- `tenant-a`
- `person-bicycle-car-detection.mp4`
- `writer`

These values match the existing working fixture flow and allow the writer to insert valid rows immediately after boot.

## Verification

Run the SQL script over the writer connection after the database is up:

```bash
psql "host=postgres dbname=reports user=writer sslmode=verify-full sslcert=/certs/client.crt sslkey=/certs/client.key sslrootcert=/certs/ca.crt" \
  -f postgres/verify_secure_baseline.sql
```

The script checks TLS, inserts one encrypted report row, and verifies that the stored summary decrypts correctly with the session encryption key.
It also confirms that the new `pipeline_artifacts` table is present and queryable through the writer role.

## Mounting note

These files are already mounted by the repo's `docker-compose.yml`. If you reuse the SQL or config elsewhere, make sure `postgresql.conf`, `pg_hba.conf`, and the cert directory are mounted into the PostgreSQL container too.
