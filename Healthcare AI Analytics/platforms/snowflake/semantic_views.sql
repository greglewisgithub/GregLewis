-- Snowflake native semantic DDL: isolated database, shared core deployed first.
-- Models target the internal aggregate audience only. Do not grant them to the
-- restricted role; use released_utilization alone for that audience.
-- The verified SQL suite contains canonical references; register examples in
-- Cortex Analyst only after the destination results are confirmed.

CREATE OR REPLACE SEMANTIC VIEW hc_semantic.utilization_model
 TABLES (u AS hc_semantic.utilization PRIMARY KEY (month_start,payer_type,region,attributed_provider))
 DIMENSIONS (
   u.month_start AS u.month_start,
   u.payer AS u.payer_type,
   u.region_name AS u.region,
   u.assigned_provider AS u.attributed_provider
 )
 METRICS (
   u.member_months AS SUM(u.eligible_member_months) WITH SYNONYMS ('member months'),
   u.ed_visit_count AS SUM(u.ed_visits) WITH SYNONYMS ('ER visits'),
   u.ed_rate AS 1000.0*SUM(u.ed_visits)/NULLIF(SUM(u.eligible_member_months),0) WITH SYNONYMS ('ER rate'),
   u.ip_admissions AS SUM(u.inpatient_admissions) WITH SYNONYMS ('hospital admissions')
 )
 COMMENT='Arrival-month utilization for eligible member-months, assigned provider. No individual records.'
 AI_SQL_GENERATION 'Use arrival month. Recompute ED rate from summed visits and member-months; this is not annualized or distinct members. No treating-provider attribution.'
 AI_QUESTION_CATEGORIZATION 'Reject person-level requests, requests for other subject areas, unsupported grain and requests for medical advice. Do not claim certified measures.';
SELECT * FROM SEMANTIC_VIEW(hc_semantic.utilization_model
 DIMENSIONS u.month_start METRICS u.ed_rate, u.ed_visit_count);

CREATE OR REPLACE SEMANTIC VIEW hc_semantic.readmissions_model
 TABLES (r AS hc_semantic.readmissions PRIMARY KEY (month_start,payer_type,region,attributed_provider,observed_through))
 DIMENSIONS (
   r.discharge_month AS r.month_start,
   r.payer AS r.payer_type,
   r.region_name AS r.region,
   r.assigned_provider AS r.attributed_provider,
   r.data_cutoff AS r.observed_through
 )
 METRICS (
   r.index_count AS SUM(r.index_discharges) WITH SYNONYMS ('index discharge count'),
   r.mature_count AS SUM(r.mature_discharges) WITH SYNONYMS ('eligible index discharges'),
   r.immature_count AS SUM(r.immature_discharges) WITH SYNONYMS ('censored discharges'),
   r.readmit_count AS SUM(r.readmitted_discharges) WITH SYNONYMS ('readmission count'),
   r.readmission_rate AS 1.0*SUM(r.readmitted_discharges)/NULLIF(SUM(r.mature_discharges),0) WITH SYNONYMS ('30 day return rate')
 )
 COMMENT='Illustrative 30-day unplanned readmission proxy, not a CMS quality measure.'
 AI_SQL_GENERATION 'Use discharge month; disclose cutoff and immature count. Divide readmitted by mature discharges. Never interpret null as zero or present this as an official CMS metric.'
 AI_QUESTION_CATEGORIZATION 'Reject person-level requests, requests for other subject areas, unsupported grain and requests for medical advice. Do not claim certified measures.';
SELECT * FROM SEMANTIC_VIEW(hc_semantic.readmissions_model
 DIMENSIONS r.discharge_month METRICS r.mature_count, r.readmission_rate);

CREATE OR REPLACE SEMANTIC VIEW hc_semantic.monitoring_model
 TABLES (q AS hc_semantic.diabetes_monitoring PRIMARY KEY (month_start,payer_type,region,attributed_provider))
 DIMENSIONS (
   q.report_month AS q.month_start,
   q.payer AS q.payer_type,
   q.region_name AS q.region,
   q.assigned_provider AS q.attributed_provider
 )
 METRICS (
   q.cohort_size AS SUM(q.diabetes_members) WITH SYNONYMS ('diabetes members'),
   q.tested_size AS SUM(q.tested_members) WITH SYNONYMS ('A1c tested'),
   q.a1c_coverage AS 1.0*SUM(q.tested_members)/NULLIF(SUM(q.diabetes_members),0) WITH SYNONYMS ('A1c testing rate')
 )
 COMMENT='Monthly eligible diagnosis cohort; accepted A1c laboratory evidence only, not control.'
 AI_SQL_GENERATION 'Require a single month or group by month. Summing months counts patient-months, not unique patients. Do not infer disease control, clinical advice or certified measure results.'
 AI_QUESTION_CATEGORIZATION 'Reject person-level requests, requests for other subject areas, unsupported grain and requests for medical advice. Do not claim certified measures.';
SELECT * FROM SEMANTIC_VIEW(hc_semantic.monitoring_model
 DIMENSIONS q.report_month METRICS q.cohort_size, q.a1c_coverage);

CREATE OR REPLACE SEMANTIC VIEW hc_semantic.claims_model
 TABLES (c AS hc_semantic.claims PRIMARY KEY (month_start,payer_type,region,billing_provider))
 DIMENSIONS (
   c.service_month AS c.month_start,
   c.payer AS c.payer_type,
   c.region_name AS c.region,
   c.billed_provider AS c.billing_provider
 )
 METRICS (
   c.current_line_count AS SUM(c.claim_lines) WITH SYNONYMS ('line volume'),
   c.adjudicated_count AS SUM(c.adjudicated_lines) WITH SYNONYMS ('decided lines'),
   c.denied_count AS SUM(c.denied_lines) WITH SYNONYMS ('denied claim lines'),
   c.pending_count AS SUM(c.pending_lines) WITH SYNONYMS ('pending claim lines'),
   c.denial_rate AS 1.0*SUM(c.denied_lines)/NULLIF(SUM(c.adjudicated_lines),0) WITH SYNONYMS ('denied line rate'),
   c.total_allowed AS SUM(c.allowed_amount) WITH SYNONYMS ('allowed dollars'),
   c.total_paid AS SUM(c.paid_amount) WITH SYNONYMS ('paid dollars')
 )
 COMMENT='Current claim line adjudication, service month, billing provider, USD.'
 AI_SQL_GENERATION 'Exclude pending from denial-rate denominator. Claim lines are not unique claims. Paid amounts are not cash receipts. Do not join to cohort or encounter facts.'
 AI_QUESTION_CATEGORIZATION 'Reject person-level requests, requests for other subject areas, unsupported grain and requests for medical advice. Do not claim certified measures.';
SELECT * FROM SEMANTIC_VIEW(hc_semantic.claims_model
 DIMENSIONS c.service_month METRICS c.denial_rate, c.total_paid);

-- Account administrator: constrain Cortex Analyst to selected semantic views, not Bronze/Gold.
-- See https://docs.snowflake.com/en/sql-reference/sql/create-semantic-view
