-- Optional PostgreSQL administrator setup. Isolated demo DB only.
-- Scope role membership via approved IAM; test inherited role and PUBLIC rights.
-- Two distinct audiences: internal aggregate reader vs fixed-region-cell reader.
-- Never grant both to the restricted identity.
DO $$
BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='hc_ai_aggregate_reader') THEN
  CREATE ROLE hc_ai_aggregate_reader NOLOGIN;
 END IF;
 IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='hc_ai_restricted_reader') THEN
  CREATE ROLE hc_ai_restricted_reader NOLOGIN;
 END IF;
END $$;
REVOKE ALL ON SCHEMA hc_bronze,hc_silver,hc_gold,hc_semantic,hc_governance FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA hc_bronze,hc_silver,hc_gold,hc_semantic,hc_governance FROM PUBLIC;
REVOKE ALL ON SCHEMA hc_bronze,hc_silver,hc_gold FROM hc_ai_aggregate_reader,hc_ai_restricted_reader;
REVOKE ALL ON ALL TABLES IN SCHEMA hc_bronze,hc_silver,hc_gold,hc_semantic,hc_governance
 FROM hc_ai_aggregate_reader,hc_ai_restricted_reader;
GRANT USAGE ON SCHEMA hc_semantic,hc_governance TO hc_ai_aggregate_reader;
GRANT SELECT ON hc_semantic.utilization,hc_semantic.readmissions,hc_semantic.diabetes_monitoring,
 hc_semantic.claims,hc_governance.metric_registry TO hc_ai_aggregate_reader;
GRANT USAGE ON SCHEMA hc_semantic TO hc_ai_restricted_reader;
GRANT SELECT ON hc_semantic.released_utilization TO hc_ai_restricted_reader;

-- Actual privilege assertions (owner/superuser executes). Direct access denied;
-- production also test impersonated users, grants via groups and BI extracts.
DO $$
BEGIN
 IF has_schema_privilege('hc_ai_restricted_reader','hc_gold','USAGE')
    OR has_table_privilege('hc_ai_restricted_reader','hc_semantic.utilization','SELECT')
    OR has_table_privilege('hc_ai_restricted_reader','hc_semantic.claims','SELECT')
    OR NOT has_table_privilege('hc_ai_restricted_reader','hc_semantic.released_utilization','SELECT')
    OR has_schema_privilege('hc_ai_aggregate_reader','hc_bronze','USAGE')
    OR has_table_privilege('hc_ai_aggregate_reader','hc_bronze.laboratory','SELECT')
    OR NOT has_table_privilege('hc_ai_aggregate_reader','hc_semantic.diabetes_monitoring','SELECT')
 THEN RAISE EXCEPTION 'Healthcare AI access policy assertion failed'; END IF;
END $$;
-- Role grants alone do not constitute HIPAA compliance. Minimum necessary scope,
-- appropriate agreements, access review, auditing, approved data use and privacy
-- disclosure review remain required. No clinical details in an agent prompt or log.
