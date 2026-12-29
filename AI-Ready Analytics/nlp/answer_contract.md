# Natural language querying and executive summaries

The semantic layer is the source of truth. The LLM is an interface, not the calculator or authorization layer. Expose only the approved subject views for its role. Configure native AI services with source descriptions, synonyms and SQL examples; no custom Python orchestration is required.

## Query / answer contract

1. Resolve the intent: revenue, target, pipeline or unsupported. Distinguish actual revenue from open pipeline, gross from net, order date from snapshot date, and a specific period from ambiguous relative dates.
2. Resolve appropriate dimensions using the metric registry. Reject/clarify a target question by product/segment and questions outside the fixture calendar. Do not invent allocation or join the two grains.
3. Generate a read-only query against the permitted subject model. Enforce authorization at the database/BI model, restrict writes and use resource/time limits. Log executed SQL, role, source version, and query time. Never send credentials or restricted customer attributes to an LLM.
4. Compute ratios from aggregate numerators and denominators. Preserve NULL for an unavailable denominator; missing plans are not zero targets. Cite period, unit and snapshot; label recommendations separately from facts.
5. Produce an answer with the business definition, value, filters and source. If the model cannot answer, state the reason and offer a supported alternative.

## Executive summary example

Input: verified output of the revenue, target and pipeline queries, and the common source contract above.

Expected narrative from the fixture: "Net sales in Q1 2026 were $2,545 against a $4,000 target (63.6% attainment). January contributed $1,180 and February $1,365. March has a $100 target but no observed sales in this fixture. As of February 28, weighted open pipeline was $700; this is not realized revenue."

Do not calculate a causal explanation or make a forecast from these figures alone. This is an illustrative expected grounded narrative, not an actual LLM invocation.

## Evaluation and release gate

Train/configure from Q01-Q08; reserve H01-H10 as holdout prompts and paraphrase them independently. Run the canonical SQL and compare units, filters, dates, grains and numeric results, using an absolute tolerance of $0.01 or 0.0001 for decimal ratios. For grouped results compare the full key set and each value; verify SQL is read-only and permitted. Score numeric questions on result correctness (not exact SQL string match) and guardrail questions on correct clarification/refusal. Record agent, model/version, timestamp, question, SQL, observed answer, expected answer, result and reviewer. Require 100% security/unsupported-grain checks and at least 90% numeric accuracy before business release, then investigate all failures. Include the samples only after checking outputs; no measured agent accuracy is claimed here.

When updating a metric, run both SQL test files and re-evaluate both training and holdout questions. Compare every platform using identical fixture periods and permissions.
