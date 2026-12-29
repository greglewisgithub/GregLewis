#!/usr/bin/env bash
# PostgreSQL reference deployment. Run in an empty disposable demo database.
# Both baseline and mutation checks execute within the same transaction.
set -euo pipefail
: "${DATABASE_URL:?Set DATABASE_URL to an isolated demo database}"
cd "$(dirname "${BASH_SOURCE[0]}")/.."
command -v psql >/dev/null
{
  echo 'BEGIN;'
  for file in sql/00_setup/01_schemas.sql sql/00_setup/02_synthetic_sources.sql \
    sql/01_staging/stg_enrollment.sql sql/01_staging/stg_encounters.sql \
    sql/01_staging/stg_clinical.sql sql/01_staging/stg_claim_lines.sql \
    sql/02_marts/dim_member_month.sql sql/02_marts/fct_member_utilization.sql \
    sql/02_marts/fct_readmissions.sql sql/02_marts/fct_diabetes_monitoring.sql sql/02_marts/fct_claim_lines.sql \
    sql/03_semantic/utilization.sql sql/03_semantic/readmissions.sql sql/03_semantic/quality.sql \
    sql/03_semantic/claims.sql sql/03_semantic/metric_registry.sql; do
    cat "$file"; printf '\n'
  done
  printf 'CREATE TEMP VIEW check_quality AS\n'; cat tests/data_quality.sql
  printf '\nCREATE TEMP VIEW check_metrics AS\n'; cat tests/metric_reconciliation.sql
  printf '\nTABLE check_quality;\nTABLE check_metrics;\n'
  cat <<'SQL'
DO $$ BEGIN
 IF EXISTS (SELECT 1 FROM check_quality) OR EXISTS (SELECT 1 FROM check_metrics)
 THEN RAISE EXCEPTION 'Baseline healthcare SQL validation failed'; END IF;
END $$;
SQL
  cat tests/adversarial.sql
  printf '\nCOMMIT;\n'
} | psql "$DATABASE_URL" -X -v ON_ERROR_STOP=1
echo 'Healthcare model, acceptance and rollback mutation tests passed.'
