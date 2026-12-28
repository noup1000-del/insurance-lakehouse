# Backlog

Decisions and work that are planned but not started.

## Loading and quality

- **VACUUM check for the right to erasure:** [ADR 0003](adr/0003-right-to-erasure.md) is proposed, and can be accepted after the VACUUM check:
  - From 2027-01-02: run `python run_experiment.py check_vacuum` in `experiments/erasure`, then remove the experiment with `databricks bundle destroy` and `databricks secrets delete-scope erasure-test`.
- **Release from quarantine:** send rows through the gate again after the cause is fixed ([ADR 0004](adr/0004-quarantine-and-snapshots.md)).
- **No delivery at all:** the daily job notices when one entity is behind the others, but not when nothing arrives from any of them ([ADR 0008](adr/0008-daily-job.md)). In prod, compare the newest day with the calendar.

## For the erasure job

- **The job itself is not built.** So the erasure log is empty, and landing, bronze, quarantine and the silver history still hold rows of erased people. Only gold leaves them out.
- **Late policies of an erased customer:** their claims, payments and claim events reach silver until the job has logged the policy. The job must therefore look for new policies on every run while a request is open; that is at least 7 days, longer than rows are late. [ADR 0003](adr/0003-right-to-erasure.md), section 5, explains why we do not block them with a policy map. Test 3 in `experiments/silver` shows it, and must be changed when the job is built.
- **`silver.claim_status_versions`:** the job must load it after the deletes in the claims histories, and check, purge and `VACUUM` it like the other silver tables ([ADR 0003](adr/0003-right-to-erasure.md), section 8).
- **Gold must switch to the erasure log first.** Gold leaves out erased people by the requests in `bronze.checked_events` ([ADR 0006](adr/0006-gold.md), section 1). The job removes a request from bronze when it is closed ([ADR 0003](adr/0003-right-to-erasure.md), section 3), and that filter then no longer knows the person. So before the job may remove any request, gold must filter on `governance.erasure_log`, with the same keyed hash as silver. Until then, a request may not be removed.

## CI/CD

- **Rotate the service principal secrets** ([ADR 0007](adr/0007-ci-cd.md)). Write the expiry date of each secret here when it is created, and replace it at least two weeks earlier: create a new one, store it in GitHub, run the workflow, and only then delete the old one. `ci-validate`: expires on **2027-06-25**, so replace it before 2027-06-11. `prod-deploy`: not created yet. Databricks also [deletes a secret that is not used for 90 days](https://docs.databricks.com/aws/en/dev-tools/auth/oauth-m2m), so after a quiet period the login can fail earlier.
- **Narrower scope for the secret of `ci-validate`:** probably only `workspace`. The CLI must then ask for that scope through a profile. Test it before the next rotation, because the scope of a secret cannot be changed.
- **First prod deploy:** after the VACUUM check, with the three preparations of ADR 0007, decision 3. Run `python scripts/setup_access.py --target prod` first: without the groups, the deployment fails.

## Agreed for the exam objectives

All planned objectives, and the order in which we build them, are in the [exam coverage](exam-coverage.md). Agreed on how to build these:

- **ABAC masks and row filters:** the design, and what to test again with the final code (two groups, full refresh, not exempt), are in [ADR 0009](adr/0009-access-and-masking.md#to-check-while-building). Only then add members to the groups. The service principal `governance-test` is still there for it, without a secret or rights. Delete it when the governance package is done.
- **Loss code:** `loss_code` in the silver claims and in `claim_events` has the tag `sensitive`, except for General, and gets a column mask with the policies, because for health claims it is a diagnosis. Gold already leaves it out ([ADR 0006](adr/0006-gold.md), section 1).
- **`ai_query`:** the generator must first add a claim description. Test it inside the pipeline before that. Tested by hand on 2026-12-27: it works on the SQL warehouse, and six invented claims were classified correctly.
  - `databricks-meta-llama-3-1-8b-instruct` is still listed, but is refused as deprecated.
  - With `failOnError => false`, the answer is in the field `result`, not `response`.
  - Models answer `Motor`, `motor` or `Motor.`: clean the answer, or use `ai_classify`, which returned exactly the given labels.
- **Security alert:** the last part of the alert objective in exam §4, for example on a changed grant. Build it after the policies.

## Cost

Not decided:

- **Let `check_dbus` (and `check_queries` after it) wait for `load`:** it now starts the warehouse at the beginning of the run, which then runs idle during the load. A shorter auto stop is not possible on Free Edition ([ADR 0008](adr/0008-daily-job.md#what-a-day-costs)), so this is the only way left to cut idle time in the job.

## Not possible on Free Edition

- **Iceberg-readable gold:** part of the consumption layer in the first design. Our catalog is in default storage, and [external Iceberg clients cannot read that](https://docs.databricks.com/aws/en/storage/default-storage), so we cannot show that it works. Gold also consists of materialized views, which need `IcebergCompatV3` or Compatibility Mode. The [Iceberg exercise](../exercises/table-layout/iceberg.md) shows what does work here. With a paid workspace and our own storage, start with `dim_entity` as a test.

## Known and accepted

- **Amount 0 stays a number:** after day 15, General sends amounts as text, but the generator leaves an approved amount of 0 as a number (`generator/faults.py`). Silver accepts both formats, so this is not fixed.
