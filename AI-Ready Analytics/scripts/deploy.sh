#!/usr/bin/env bash
# PostgreSQL reference deployment. All seed/model updates and mutation tests
# run transactionally; an error or quality violation rolls back the publication.
set -euo pipefail
: "${DATABASE_URL:?Set DATABASE_URL to an isolated demo database}"
cd "$(dirname "${BASH_SOURCE[0]}")/.."
command -v psql >/dev/null
{
  echo 'BEGIN;'
  for file in sql/00_setup/01_schemas.sql sql/00_setup/02_synthetic_sources.sql \
    sql/01_staging/stg_customers.sql sql/01_staging/stg_order_lines.sql \
    sql/01_staging/stg_targets.sql sql/01_staging/stg_opportunities.sql \
    sql/02_marts/dim_customer.sql sql/02_marts/dim_month.sql \
    sql/02_marts/fct_order_line.sql sql/02_marts/fct_sales_target.sql sql/02_marts/fct_opportunity.sql \
    sql/03_semantic/revenue.sql sql/03_semantic/target_attainment.sql \
    sql/03_semantic/pipeline.sql sql/03_semantic/metric_registry.sql; do
    cat "$file"; printf '\n'
  done
  printf 'CREATE TEMP VIEW check_quality AS\n'; cat tests/data_quality.sql
  printf '\nCREATE TEMP VIEW check_metrics AS\n'; cat tests/metric_reconciliation.sql
  printf '\nTABLE check_quality;\nTABLE check_metrics;\n'
  cat <<'SQL'
DO $$ BEGIN
 IF EXISTS (SELECT 1 FROM check_quality) OR EXISTS (SELECT 1 FROM check_metrics)
 THEN RAISE EXCEPTION 'Baseline AI readiness validation failed'; END IF;
END $$;
SQL
  cat tests/adversarial.sql
  printf '\nCOMMIT;\n'
} | psql "$DATABASE_URL" -X -v ON_ERROR_STOP=1
echo 'Deployment, acceptance and rollback mutation checks passed.'
