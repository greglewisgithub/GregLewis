#!/usr/bin/env bash
# PostgreSQL reference deployment. Requires a disposable demo DB and psql.
# SQL transaction rolls back all fixture/model changes on any error or failed test.
set -euo pipefail
: "${DATABASE_URL:?Set DATABASE_URL to an isolated demo database}"
cd "$(dirname "${BASH_SOURCE[0]}")/.."
command -v psql >/dev/null
# All paths controlled by this script. Stream SQL in dependency order.
{
  echo 'BEGIN;'
  for file in sql/00_setup/01_schemas.sql sql/00_setup/02_synthetic_sources.sql \
    sql/01_staging/stg_customers.sql sql/01_staging/stg_order_lines.sql \
    sql/01_staging/stg_targets.sql sql/01_staging/stg_opportunities.sql \
    sql/02_marts/dim_customer.sql sql/02_marts/dim_month.sql \
    sql/02_marts/fct_order_line.sql sql/02_marts/fct_sales_target.sql sql/02_marts/fct_opportunity.sql \
    sql/03_semantic/revenue.sql sql/03_semantic/target_attainment.sql \
    sql/03_semantic/pipeline.sql sql/03_semantic/metric_registry.sql; do
    cat "$file"
    printf '\n'
  done
  # Use a temporary result view per file and raise an exception inside the transaction.
  for check in tests/data_quality.sql tests/metric_reconciliation.sql; do
    printf '\nCREATE TEMP VIEW check_result AS\n'
    cat "$check"
    printf '\nTABLE check_result;\n'
    cat <<'SQL'
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM check_result) THEN
    RAISE EXCEPTION 'SQL acceptance check failed; deployment rolled back';
  END IF;
END $$;
DROP VIEW check_result;
SQL
  done
  echo 'COMMIT;'
} | psql "$DATABASE_URL" -X -v ON_ERROR_STOP=1
echo 'Deployment and SQL acceptance checks passed.'
