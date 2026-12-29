# ADR 0002: Multiplex bronze with VARIANT payloads

- **Status:** Accepted
- **Date:** 2026-12-26

## Context

Bronze must keep every source row exactly as received, for three entities with different formats (CSV snapshots, JSON Lines) and different field names. New columns and type changes must not stop ingestion, and rejected rows must be traceable to their file.

Databricks Free Edition allows "[one active pipeline per pipeline type](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)".

## Decision 1: one table for all sources

All rows go to one streaming table, `bronze.raw_events`, with the source row in a `VARIANT` column.

The alternative was one bronze table per entity and domain. That gives simpler queries, but every new source needs a new table. With one table, silver reads from the same large table for every domain, so it is clustered by `entity`, `event_type` and `ingest_date`.

| Column | Content |
|---|---|
| `entity`, `event_type`, `ingest_date` | From the landing path |
| `operation`, `sequence_ts` | From CDC rows; null for snapshots and events |
| `payload` | The source row as `VARIANT` |
| `_rescued_data` | CSV values that do not fit the known columns |
| `_corrupt_record` | Original text of a row that could not be parsed properly |
| `_file_path`, `_ingested_at` | Full path, because file names repeat across entities; load time |

## Decision 2: JSON and CSV take different routes into VARIANT

Auto Loader can load a whole record into one `VARIANT` column with the `singleVariantColumn` option. We tested it on our own files:

| | JSON | CSV |
|---|---|---|
| Values | Types as sent | **Types are guessed: `007` becomes `7`** |
| Rescued data | Not supported ([docs](https://docs.databricks.com/aws/en/ingestion/variant)) | Not supported |
| Malformed rows | Null payload, text in `_corrupt_record` | Partial payload, text in `_corrupt_record` |

We found no option that turns off the guessing for CSV, and a raw layer must not lose leading zeros. Therefore:

- **JSON** uses `singleVariantColumn`, in one flow for all entities.
- **CSV** is read as text columns, with schema evolution and rescued data, and then packed into `VARIANT`. Each CSV table has its own flow, because each has its own columns. The flows are generated from `config/domains.yml`.

## Decision 3: one pipeline for bronze, silver and gold (replaced)

**Replaced on 2026-12-29 by [ADR 0010](0010-pipeline-split.md): one pipeline per layer, one after the other.** The first choice was:

This stays within the Free Edition limit. The documentation does not define "pipeline type", so we assume that all our pipelines count as the same type. The trade-off is that the layers cannot be deployed separately, although a run can be limited to selected tables.

## Decision 4: landing files are kept

The pipeline never moves or deletes landing files. They are the only copy of the original bytes, because reading replaces invalid UTF-8, and they allow bronze to be rebuilt with a full refresh. The one exception is an erasure request, which must also remove the person's data from these files. The trade-off is that everything is stored twice.

## Decision 5: triggered mode

The pipeline runs in triggered mode: each run loads the files that arrived since the last one, then stops. Continuous mode would lower latency but use compute all the time, and Free Edition has a daily compute quota. Sources deliver daily, or every few hours for claim events, so scheduled runs are enough.

## Considered alternative: SDP-META

[SDP-META](https://docs.databricks.com/aws/en/ldp/developer/sdp-meta) (formerly DLT-META) is a Databricks Labs framework that builds bronze and silver pipelines from onboarding files in JSON or YAML. It covers Auto Loader sources, expectations, bronze quarantine tables and AUTO CDC, so it follows the same metadata-driven idea as this project.

We write our own small config-driven code instead, because:

- Databricks provides it for exploration only, without formal support or SLAs.
- Its [project page](https://github.com/databrickslabs/sdp-meta) mentions neither `VARIANT` payloads nor several sources sharing one multiplex table, the two choices this bronze layer rests on. We did not test whether it can be made to work.
- Its quarantine does not fit CDC, which silver needs. Combining `expect_or_quarantine` with multi-source CDC flows is [rejected](https://github.com/databrickslabs/sdp-meta/blob/main/docs/docs/guides/multi-source-cdc.md). With a single CDC source it is accepted, but as we read the v0.1.1 code, failing rows are copied to quarantine and still reach the CDC target. We did not run this.
- It needs an extra onboarding job, which writes the configuration to Delta tables and must run again after every configuration change. That costs compute quota on Free Edition, and our pipeline reads its YAML files directly.
- The purpose of this project is to lear and show how declarative pipelines work, which a framework would hide.

The trade-off is that we build and maintain quarantine and CDC logic that SDP-META already has. It is worth reconsidering for a team that onboards many similar sources with one table per source.

## Consequences

- Bronze rejects nothing. Duplicates and faulty rows are kept, and the quality gate decides.
- In CSV payloads every value is a string, in JSON payloads values keep their JSON type. Silver casts both.
- A new CSV column stops its flow once; the pipeline then restarts with the new column. JSON changes need no restart.
- Bytes that are not valid UTF-8 are replaced by `U+FFFD` when the file is read. Silver can detect that character, but the original byte exists only in the landing file (decision 4).
- A new JSON source needs no change in bronze. A new CSV source needs one entry in `config/domains.yml`.
- Bronze contains personal data, so an erasure must also remove it here and in the landing files.

## References

- [Ingest data as VARIANT](https://docs.databricks.com/aws/en/ingestion/variant)
- [Auto Loader options](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/options)
- [Auto Loader schema evolution](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/schema)
- [SDP-META](https://docs.databricks.com/aws/en/ldp/developer/sdp-meta)
- [append_flow](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-append-flow)
