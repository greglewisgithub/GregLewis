-- OPTIONAL administrator-run hardening for this isolated demo database ONLY.
-- Existing app identities are provisioned separately; do not grant both roles to
-- a restricted identity. Legacy ai_demo_reader becomes aggregate-only.
BEGIN;
DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='ai_demo_reader') THEN
  CREATE ROLE ai_demo_reader NOLOGIN;
 END IF;
 IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='ai_east_reader') THEN
  CREATE ROLE ai_east_reader NOLOGIN;
 END IF;
 IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname IN ('ai_demo_reader','ai_east_reader')
            AND (rolsuper OR rolcreaterole OR rolcreatedb OR rolbypassrls OR rolcanlogin))
 THEN RAISE EXCEPTION 'Demo group roles must be non-login and non-privileged'; END IF;
END $$;

-- Remove PUBLIC rights and any prior direct grants (including the old revenue_east
-- detail view if present from a previous demo). Never grant SELECT ON ALL TABLES.
REVOKE ALL ON SCHEMA ai_bronze,ai_silver,ai_gold,ai_semantic,ai_governance FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA ai_bronze,ai_silver,ai_gold,ai_semantic,ai_governance FROM PUBLIC;
REVOKE ALL ON SCHEMA ai_bronze,ai_silver,ai_gold,ai_semantic,ai_governance FROM ai_demo_reader,ai_east_reader;
REVOKE ALL ON ALL TABLES IN SCHEMA ai_bronze,ai_silver,ai_gold,ai_semantic,ai_governance
 FROM ai_demo_reader,ai_east_reader;

ALTER VIEW ai_semantic.revenue_monthly_east SET (security_barrier=true);
ALTER VIEW ai_semantic.revenue_product_east SET (security_barrier=true);
ALTER VIEW ai_semantic.target_attainment_east SET (security_barrier=true);
ALTER VIEW ai_semantic.pipeline_summary_east SET (security_barrier=true);

GRANT USAGE ON SCHEMA ai_semantic,ai_governance TO ai_demo_reader,ai_east_reader;
GRANT SELECT ON ai_semantic.revenue_monthly,ai_semantic.revenue_product,ai_semantic.target_attainment,
 ai_semantic.pipeline_summary,ai_governance.metric_registry,ai_governance.subject_contract TO ai_demo_reader;
GRANT SELECT ON ai_semantic.revenue_monthly_east,ai_semantic.revenue_product_east,
 ai_semantic.target_attainment_east,ai_semantic.pipeline_summary_east,
 ai_governance.regional_subject_contract TO ai_east_reader;

-- Check effective rights, not only direct grants. CI additionally impersonates
-- both roles, queries approved views and verifies denied raw/cross-region/write access.
DO $$ BEGIN
 IF pg_has_role('ai_east_reader','ai_demo_reader','MEMBER')
 OR pg_has_role('ai_demo_reader','ai_east_reader','MEMBER')
 OR has_schema_privilege('ai_demo_reader','ai_bronze','USAGE')
 OR has_schema_privilege('ai_east_reader','ai_gold','USAGE')
 OR has_table_privilege('ai_demo_reader','ai_semantic.revenue','SELECT')
 OR has_table_privilege('ai_demo_reader','ai_semantic.pipeline','SELECT')
 OR has_table_privilege('ai_east_reader','ai_semantic.revenue_monthly','SELECT')
 OR has_table_privilege('ai_east_reader','ai_semantic.target_attainment','SELECT')
 OR has_table_privilege('ai_east_reader','ai_semantic.pipeline_summary','SELECT')
 OR has_table_privilege('ai_east_reader','ai_governance.subject_contract','SELECT')
 OR NOT has_table_privilege('ai_demo_reader','ai_semantic.revenue_monthly','SELECT')
 OR NOT has_table_privilege('ai_east_reader','ai_semantic.revenue_monthly_east','SELECT')
 OR NOT has_table_privilege('ai_east_reader','ai_governance.regional_subject_contract','SELECT')
 OR has_table_privilege('ai_demo_reader','ai_governance.metric_registry','UPDATE')
 OR has_table_privilege('ai_east_reader','ai_semantic.revenue_monthly_east','INSERT')
 THEN RAISE EXCEPTION 'AI audience permission assertion failed'; END IF;

 IF EXISTS (
  SELECT 1 FROM information_schema.columns WHERE table_schema='ai_semantic'
   AND table_name IN ('revenue_monthly','revenue_product','pipeline_summary','revenue_monthly_east',
                     'revenue_product_east','pipeline_summary_east')
   AND column_name IN ('customer_id','customer_name','order_id','line_id','opportunity_id')
 ) THEN RAISE EXCEPTION 'Identifying field exposed in an approved aggregate'; END IF;
END $$;
COMMIT;

-- Views are owner-executed PostgreSQL views with narrow output and grants. These are
-- not a general anonymization guarantee; small commercial cells can be inferential.
-- Production: dedicated owners, identity-aware policies, group inheritance review,
-- least privilege, per-login read-only/query budgets, audit and export controls.
-- Native AI prompts and BI hiding are not access-control boundaries.
