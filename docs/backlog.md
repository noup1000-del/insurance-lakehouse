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
- **`gold.claim_status_history`:** the job must load it after the deletes in silver, and check, purge and `VACUUM` it like the silver tables ([ADR 0003](adr/0003-right-to-erasure.md), section 8). Until the job exists, it keeps people whose request arrives after their claims.
- **Gold must switch to the erasure log first.** Gold leaves out erased people by the requests in `bronze.checked_events` ([ADR 0006](adr/0006-gold.md), section 1). The job removes a request from bronze when it is closed ([ADR 0003](adr/0003-right-to-erasure.md), section 3), and that filter then no longer knows the person. So before the job may remove any request, gold must filter on `governance.erasure_log`, with the same keyed hash as silver. Until then, a request may not be removed.

## CI/CD

- **Rotate the service principal secrets** ([ADR 0007](adr/0007-ci-cd.md)). Write the expiry date of each secret here when it is created, and replace it at least two weeks earlier: create a new one, store it in GitHub, run the workflow, and only then delete the old one. `ci-validate`: expires on **2027-06-25**, so replace it before 2027-06-11. `prod-deploy`: not created yet. Databricks also [deletes a secret that is not used for 90 days](https://docs.databricks.com/aws/en/dev-tools/auth/oauth-m2m), so after a quiet period the login can fail earlier.
- **Narrower scope for the secret of `ci-validate`:** probably only `workspace`. The CLI must then ask for that scope through a profile. Test it before the next rotation, because the scope of a secret cannot be changed.
- **First prod deploy:** after the VACUUM check, with the three preparations of ADR 0007, decision 3.

## Agreed for the exam objectives

All planned objectives, and the order in which we build them, are in the [exam coverage](exam-coverage.md). Agreed on how to build these:

- **ABAC masks:** exempt the identity that runs the pipeline. Otherwise gold [stores the masked values for good](https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac/requirements).
- **Loss code:** `loss_code` in the silver claims and in `claim_events` is a candidate for a column mask, because for health claims it is a diagnosis. Gold already leaves it out ([ADR 0006](adr/0006-gold.md), section 1).
- **`ai_query`:** the generator must first add a claim description. Test it inside the pipeline before that. Tested by hand on 2026-12-27: it works on the SQL warehouse, and six invented claims were classified correctly.
  - `databricks-meta-llama-3-1-8b-instruct` is still listed, but is refused as deprecated.
  - With `failOnError => false`, the answer is in the field `result`, not `response`.
  - Models answer `Motor`, `motor` or `Motor.`: clean the answer, or use `ai_classify`, which returned exactly the given labels.
- **Security alert:** the last part of the alert objective in exam §4, for example on a changed grant. Build it with the grants of the governance package.

## Cost

Not decided:

- **Shorter auto stop of the warehouse:** 1 instead of 10 minutes. Calculated from the queries of 2026-12-26 and 27: about 10.6 DBUs instead of 28.4. [Possible for serverless through the API](https://docs.databricks.com/aws/en/compute/sql-warehouse/create), 5 minutes is the minimum in the UI. Not tried on Free Edition.
- **Let `check_dbus` wait for `load`:** it now starts the warehouse at the beginning of the run, which then runs idle during the load.

## Known and accepted

- **Amount 0 stays a number:** after day 15, General sends amounts as text, but the generator leaves an approved amount of 0 as a number (`generator/faults.py`). Silver accepts both formats, so this is not fixed.
