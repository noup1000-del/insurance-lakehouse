# Backlog

Decisions and work that are planned but not started.

## Before silver

- **Right to erasure:** [ADR 0003](adr/0003-right-to-erasure.md) is proposed, and can be accepted after the VACUUM check:
  - From 2027-01-02: run `python run_experiment.py check_vacuum` in `experiments/erasure`, then remove the experiment with `databricks bundle destroy` and `databricks secrets delete-scope erasure-test`.
- **Release from quarantine:** send rows through the gate again after the cause is fixed ([ADR 0004](adr/0004-quarantine-and-snapshots.md)).
- **Missing delivery:** notice it when a snapshot does not arrive at all. The gate only compares days that did arrive.

## For the erasure job

- **Late policies of an erased customer:** their claims, payments and claim events reach silver until the job has logged the policy. The job must therefore look for new policies on every run while a request is open; that is at least 7 days, longer than rows are late. [ADR 0003](adr/0003-right-to-erasure.md), section 5, explains why we do not block them with a policy map. Test 3 in `experiments/silver` shows it, and must be changed when the job is built.

- **Gold must switch to the erasure log first.** Gold leaves out erased people by the requests in `bronze.checked_events` ([ADR 0006](adr/0006-gold.md), section 1). The job removes a request from bronze when it is closed ([ADR 0003](adr/0003-right-to-erasure.md), section 3), and that filter then no longer knows the person. So before the job may remove any request, gold must filter on `governance.erasure_log`, with the same keyed hash as silver. Until then, a request may not be removed.

## Agreed for the exam objectives

All planned objectives are in the [exam coverage](exam-coverage.md). Agreed on how to build these:

- **Change Data Feed:** gold keeps reading silver through materialized views. Only a separate table with claim status changes uses the feed. This needs a change to [ADR 0003](adr/0003-right-to-erasure.md), and the erasure job must clean that table too.
- **ABAC masks:** exempt the identity that runs the pipeline. Otherwise gold [stores the masked values for good](https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac/requirements).
- **`ai_query`:** the generator must first add a claim description. Test it inside the pipeline before that.
- **For Each:** loops over the checks per entity, not over pipelines, because Free Edition allows one active pipeline.

## Before the KPI step of gold

The dimensions and facts can be built first.

- **Unrealistic claim sizes:** the claims ratio is 486% to 1,161% in January ([ADR 0006](adr/0006-gold.md), section 6), because the generator makes too many large claims for its premiums. Lower the claimed amounts or the claim rate. That changes the source files, so dev must be rebuilt from landing, and the numbers in the ADRs must be measured again.

## Known and accepted

- **Amount 0 stays a number:** after day 15, General sends amounts as text, but the generator leaves an approved amount of 0 as a number (`generator/faults.py`). Silver accepts both formats, so this is not fixed.
