# Power BI semantic model and Copilot

Connect to Snowflake, Databricks SQL or the PostgreSQL demo. Load four separate aggregate subject tables named Utilization, Readmissions, Monitoring and Claims. Use certified subject-specific report pages; no fact-to-fact joins. If a shared calendar is introduced, use single-direction one-to-many relationships and validate filter propagation. Billing provider and attributed provider are different roles, not interchangeable.

## Explicit measures (DAX)

    -- Utilization
    Member Months = SUM(Utilization[eligible_member_months])
    ED Visits = SUM(Utilization[ed_visits])
    ED per 1000 = 1000 * DIVIDE([ED Visits], [Member Months])
    IP Admissions = SUM(Utilization[inpatient_admissions])
    -- Readmissions
    Mature Discharges = SUM(Readmissions[mature_discharges])
    Immature Discharges = SUM(Readmissions[immature_discharges])
    Readmitted = SUM(Readmissions[readmitted_discharges])
    Readmission Proxy = DIVIDE([Readmitted], [Mature Discharges])
    Observed Through = MAX(Readmissions[observed_through])
    -- Monitoring: enforce single-month semantics; no multi-month patient count.
    Diabetes Members = IF(HASONEVALUE(Monitoring[month_start]), SUM(Monitoring[diabetes_members]))
    Tested Members = IF(HASONEVALUE(Monitoring[month_start]), SUM(Monitoring[tested_members]))
    A1c Evidence Coverage = DIVIDE([Tested Members], [Diabetes Members])
    -- Claims
    Claim Lines = SUM(Claims[claim_lines])
    Adjudicated Lines = SUM(Claims[adjudicated_lines])
    Denied Lines = SUM(Claims[denied_lines])
    Denial Rate = DIVIDE([Denied Lines], [Adjudicated Lines])
    Paid Amount = SUM(Claims[paid_amount])

Format counts, USD, percentages and rates. Hide raw components; test blank multi-month monitoring totals.

## Native AI preparation and security

Use Prep data for AI in a supported Copilot workspace: select only relevant fields, add human-reviewed descriptions and synonyms from the registry, and create verified visuals from the training questions in nlp/benchmark_questions.csv. Provide the answer contract as concise AI instructions. Test holdout questions, report totals and source filters before approval. Do not mark a model approved for Copilot until results and actual role permissions are validated.

Create a separate restricted model over released_utilization alone. Test effective identity in DirectQuery; source security is not inherited in Import mode. Review workspace, model/RLS, exports and sharing. No PHI compliance certification.

Expected: 7 ED visits / 16 member-months, 437.5 per 1,000; 2 / 8 mature discharges, 25%; March A1c evidence 2 / 4, 50%; 2 / 7 denied adjudicated lines; USD 3,050 paid. This is an authoring specification, not a PBIX or deployed Copilot model.

Reference: https://learn.microsoft.com/en-us/power-bi/create-reports/copilot-prepare-data-ai
