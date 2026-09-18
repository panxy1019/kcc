# Dagster Asset Demo

This change adds two deliberately different examples to the existing Dagster
deployment. They demonstrate how to extend an existing asset lineage and how to
register an unrelated asset graph without key collisions.

## Demo 1: extend the K12 lineage

```text
mineru_parsed_documents
        |
        v
cleaned_documents
        |
        v
k12/textbook_statistics
```

`k12/textbook_statistics` reads successful Stage 1 `blocks.jsonl` objects,
counts blocks, exercises, and block types, and publishes an atomic summary plus
`_SUCCESS.json`. It declares `cleaned_documents` as an upstream dependency, so
Dagster displays it in the existing global asset lineage without changing the
production Stage 1 implementation.

Job: `textbook_statistics_job`

Launchpad config:
`config/clean_qa/dagster_jobs/textbook_statistics_demo.yaml`

The job uses the dynamic `batch_id` partition definition. Register the requested
partition before launching it.

## Demo 2: add an unrelated asset graph

```text
platform_audit/endpoint_snapshot
        |
        v
platform_audit/daily_health_report
```

This graph checks the Dagster and Ray HTTP endpoints and publishes an atomic
daily report. It has no K12 dependencies. Its namespaced asset keys and separate
asset group keep it independent while still making it visible in the same
Dagster Global Asset Lineage page.

Job: `platform_audit_daily_job`

Launchpad config:
`config/clean_qa/dagster_jobs/platform_audit_daily_demo.yaml`

The job uses a daily partition key in `YYYY-MM-DD` form.

## Data outputs

The current demo defaults publish to:

```text
s3://k12-cleaned-corpus/stage1/platform-smoke/asset-demos/
```

Both terminal assets use temporary-object upload followed by server-side copy,
then write `_SUCCESS.json` last. Asset checks verify the report and success marker
after materialization.

## UI demonstration

1. Open Dagster and select **Global Asset Lineage**.
2. Search for `k12/textbook_statistics` to show the extension below
   `cleaned_documents`.
3. Search for `platform_audit` to show the independent two-node graph.
4. Open **Jobs**, select either demo job, choose its partition, load the matching
   YAML into Launchpad, and launch the run.
5. Open the run event log to show the asset materialization metadata and the
   passing Asset Check.

The examples share the deployed S3 resource and Dagster instance. They do not
modify Ray, MinerU, Qwen, or the source Stage 1 objects.

## Verified demonstration

The examples were deployed to the `k12` namespace and executed on 2026-09-15.

| Job | Partition | Dagster Run ID | Result |
| --- | --- | --- | --- |
| `textbook_statistics_job` | `asset-demo-stage1-10-20260915` | `5d35fd7f-2e74-4742-8604-ad0503bf3ff1` | Success; materialization and asset check passed |
| `platform_audit_daily_job` | `2026-09-15` | `77f91658-e92c-4e41-87c8-d52ca17ad78d` | Success; two materializations and asset check passed |

The statistics run read 10 Stage 1 documents and reported 31,925 blocks and
9,232 exercises. The platform audit received HTTP 200 from both Dagster and the
Ray Dashboard. The deployed runtime image is:

```text
110.120.0.3:30670/container-images/platform/kcc-data-pipeline:0.5.2-asset-demos-20260915
sha256:529ec350df4a7930791aec93893ae761956238d27b367575e883c5104441a342
```
