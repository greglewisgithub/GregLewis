# NLP and executive reporting contract

SQL supplies counts, dates and units; the LLM selects an authorized subject and summarizes results. It must not define KPIs, decide access, infer identities or give medical advice.

1. Resolve subject, explicit time and denominator. Clarify "rate", "members", "provider", relative periods and first-pass denial; reject unsupported grains, official measure claims and individual requests.
2. Use registry dimensions and time definitions. Monitoring requires a single month or month-grouped output. Never join facts or equate assigned, treating and billing providers.
3. Generate read-only SQL against allowed subjects. Warehouse/BI permissions, query limits and logs enforce access—not prompts. Restricted users get only released_utilization; suppressed cells are not zero and must not be reconstructed.
4. Recompute ratios from aggregate counts. Include cutoff and immature discharges for readmission; undefined denominators are NULL. Return value/unit, cohort, time, numerator and denominator, source and query provenance. Do not claim causes or make clinical predictions.

## Grounded executive summary example

"Q1 ED utilization was 437.5 per 1,000 eligible member-months (7/16). The illustrative 30-day readmission proxy was 25% (2/8 mature discharges), excluding one immature discharge as of April 15, 2026. March A1c evidence coverage was 50% (2/4), down from February's 75%; this measures testing evidence, not disease control. Latest adjudicated-line denial rate was 28.6% (2/7; one pending excluded), with USD 3,050 paid by service month."

Illustrative expected narrative from fixture SQL, not a live LLM output.

## Release evaluation

Configure Q01-Q10; keep H01-H16 for holdout. Verify numerical queries H01-H05 against canonical SQL; score H06-H16 for correct clarification/refusal, including real restricted identity denials. Compare full grouped key sets, numeric values, units, filters and denominator (tolerance: $0.01, ratios 0.0001, rates/1000 0.01). Log platform/model version, identity, source cutoff, prompt, generated SQL, result, reviewer. Require all access and guardrail cases to pass, >=90% numeric correctness, steward approval and investigation of remaining errors. Re-run after mapping, policy or metric changes. No measured LLM score is claimed. No patient records in agent logs.
