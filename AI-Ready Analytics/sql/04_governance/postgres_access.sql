-- OPTIONAL administrator-run pattern. Run only in the isolated demo database.
-- Existing application identities should be provisioned by IAM, not in source control.
-- Grant membership in ai_demo_reader to an approved test identity separately.
-- No privileges on Bronze or Silver; no direct access to customer names.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ai_demo_reader') THEN
        CREATE ROLE ai_demo_reader NOLOGIN;
    END IF;
END $$;
REVOKE ALL ON SCHEMA ai_bronze, ai_silver, ai_gold FROM ai_demo_reader;
REVOKE ALL ON ALL TABLES IN SCHEMA ai_bronze, ai_silver, ai_gold FROM ai_demo_reader;
GRANT USAGE ON SCHEMA ai_semantic, ai_governance TO ai_demo_reader;
GRANT SELECT ON ai_semantic.revenue, ai_semantic.target_attainment, ai_semantic.pipeline,
               ai_governance.metric_registry TO ai_demo_reader;
-- This role is enterprise-wide, not region-restricted. To provide a restricted regional
-- role, grant only an approved region-filtered security-barrier view and remove access
-- to the enterprise views. Review inherited grants and PUBLIC privileges first.
-- Example restricted view, not granted by this script:
CREATE OR REPLACE VIEW ai_semantic.revenue_east WITH (security_barrier=true) AS
SELECT order_id,line_id,order_date,month_start,region,segment,product_family,
       gross_revenue,discounts,returns,net_revenue
FROM ai_semantic.revenue WHERE region='EAST';
-- Production: use identity-aware RLS/masking, test using real least-privilege identities,
-- and audit warehouse query history. Prompt instructions alone cannot enforce security.
