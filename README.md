# DEH HOF Lyft NYCTLC Data Pipeline

An event-driven, serverless data pipeline on AWS that ingests New York City TLC **High Volume For-Hire Vehicle (HVFHV)** trip data for Lyft (license `HV0005`), transforms it through a three-layer medallion architecture (Raw → Curated → Aggregated), and publishes success/failure notifications via SNS.

The entire pipeline is provisioned through a single CloudFormation stack. IAM roles and the S3 bucket are pre-owned by the Cloud Infra team and passed in as parameters.

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Data Flow](#data-flow)
- [Repository Structure](#repository-structure)
- [AWS Resources](#aws-resources)
- [S3 Bucket Layout](#s3-bucket-layout)
- [Component Reference](#component-reference)
  - [Lambda: Pipeline Trigger](#lambda-pipeline-trigger)
  - [Glue Job 1: NYCTLC Ingestion](#glue-job-1-nyctlc-ingestion)
  - [Glue Job 2: Raw to Curated](#glue-job-2-raw-to-curated)
  - [Glue Job 3: Curated to Aggregated](#glue-job-3-curated-to-aggregated)
  - [Step Functions State Machine](#step-functions-state-machine)
  - [SNS Alerts](#sns-alerts)
  - [DynamoDB Audit Table](#dynamodb-audit-table)
- [Aggregated Output Tables](#aggregated-output-tables)
- [Data Quality Rules](#data-quality-rules)
- [Deployment](#deployment)
- [Post-Deployment Manual Step](#post-deployment-manual-step)
- [Branching Strategy](#branching-strategy)

---

## Architecture Overview

```
S3 Landing Event
      │
      ▼
 Lambda Trigger
 (mission-deh-hof-pipeline-trigger)
      │  starts execution
      ▼
 Step Functions State Machine
 (mission-deh-hof-lyft-pipeline)
      │
      ├──▶ Glue: NYCTLC Ingestion  ──────────────────────────▶ raw/
      │         (Python Shell)              downloads from
      │                                     NYCTLC CloudFront
      │
      ├──▶ Glue: Raw → Curated  ─────────────────────────────▶ curated/
      │         (Spark ETL)                 filters, enriches,
      │                                     joins zone lookup
      │
      └──▶ Glue: Curated → Aggregated ───────────────────────▶ aggregated/
                (Spark ETL)                 3 summary tables

      At every failure point → SNS email alert
      On success             → SNS email alert
      After every job        → DynamoDB audit record
```

---

## Data Flow

1. **Trigger** — An S3 event notification fires when a file lands in the bucket's designated landing prefix. Lambda receives the S3 event and starts a Step Functions execution.

2. **Ingestion (Raw layer)** — The first Glue job discovers the latest 6 months of HVFHV parquet files from the NYCTLC CloudFront distribution and uploads them to `raw/nyctlc/fhvhv_tripdata/`. It also fetches the taxi zone lookup CSV. On completion it writes a `raw/nyctlc/ingestion.done` marker file and an audit record to DynamoDB.

3. **Raw → Curated** — The second Glue job reads all raw HVFHV data, filters for Lyft-only records (`hvfhs_license_num == HV0005`), applies data quality rules, adds derived columns (duration, speed, wait time, weekend flag), joins pickup and dropoff zone names, and writes partitioned Parquet to `curated/nyctlc/fhvhv_trips_curated/`. Rejected records are saved separately to `rejected/nyctlc/`.

4. **Curated → Aggregated** — The third Glue job reads the curated layer and produces three analytical summary tables under `aggregated/nyctlc/`.

5. **Notifications** — The state machine publishes an SNS email on success or failure. Each Glue job writes a row to the `mission-deh-hof-job-audit` DynamoDB table regardless of outcome.

---

## Repository Structure

```
mission-deh-hof-lyft-pipeline-codebase/
├── cloudformation/
│   └── lyft-pipeline.yaml            # Full stack definition (all AWS resources)
├── glue-scripts/
│   ├── backup-nyctlc-ingestion.py    # Glue Python Shell – downloads raw data
│   ├── backup-raw-to-curated.py      # Glue Spark – transforms raw to curated
│   └── backup-curated-to-aggregated.py  # Glue Spark – builds aggregate tables
├── lambda-scripts/
│   └── pipeline-trigger/
│       └── lambda_function.py        # S3-event handler; starts Step Functions
├── step-functions/
│   └── pipeline-state-machine.asl.json  # Reference ASL definition (see note below)
└── README.md
```

> **Note on `pipeline-state-machine.asl.json`**: The state machine definition that is actually deployed lives inline inside `lyft-pipeline.yaml` (in the `DefinitionString` of `LyftPipelineStateMachine`). The file in `step-functions/` is the canonical reference copy with richer comments and retry configurations. The two should be kept in sync when either is modified.

---

## AWS Resources

All resources below are created by `cloudformation/lyft-pipeline.yaml`. Resources marked **pre-existing** are owned by the Cloud Infra team and must exist before the stack is deployed.

| Resource | Name | Type | Managed By |
|---|---|---|---|
| S3 Bucket | `mission-deh-hof-nyctlc-<account-id>` | Pre-existing | Cloud Infra |
| IAM Role (Glue) | `mission-deh-hof-glue-role` | Pre-existing | Cloud Infra |
| IAM Role (Lambda) | `mission-deh-hof-lambda-trigger-role` | Pre-existing | Cloud Infra |
| IAM Role (Step Functions) | `mission-deh-hof-stepfunctions-role` | Pre-existing | Cloud Infra |
| DynamoDB Table | `mission-deh-hof-job-audit` | Pre-existing | Cloud Infra |
| SNS Topic | `mission-deh-hof-pipeline-alerts` | This stack | CloudFormation |
| Glue Job | `mission-deh-hof-nyctlc-ingestion` | This stack | CloudFormation |
| Glue Job | `mission-deh-hof-raw-to-curated-etl` | This stack | CloudFormation |
| Glue Job | `mission-deh-hof-curated-to-aggregated-etl` | This stack | CloudFormation |
| Step Functions | `mission-deh-hof-lyft-pipeline` | This stack | CloudFormation |
| Lambda Function | `mission-deh-hof-pipeline-trigger` | This stack | CloudFormation |

---

## S3 Bucket Layout

```
mission-deh-hof-nyctlc-<account-id>/
├── scripts/                              # Glue job scripts (uploaded before stack deploy)
│   ├── backup-nyctlc-ingestion.py
│   ├── backup-raw-to-curated.py
│   └── backup-curated-to-aggregated.py
│
├── raw/
│   └── nyctlc/
│       ├── fhvhv_tripdata/               # Raw HVFHV parquet files (one per month)
│       │   └── fhvhv_tripdata_YYYY-MM.parquet
│       ├── taxi_zone_lookup/
│       │   └── taxi_zone_lookup.csv
│       └── ingestion.done                # Marker file written after ingestion completes
│
├── curated/
│   └── nyctlc/
│       └── fhvhv_trips_curated/          # Partitioned by pickup_date=YYYY-MM-DD
│
├── rejected/
│   └── nyctlc/
│       └── fhvhv_trips_rejected/         # Records that failed data quality checks
│
└── aggregated/
    └── nyctlc/
        ├── daily_borough_summary/        # Partitioned by pickup_date
        ├── hourly_pattern_summary/
        └── route_summary/
```

---

## Component Reference

### Lambda: Pipeline Trigger

**File:** `lambda-scripts/pipeline-trigger/lambda_function.py`  
**Runtime:** Python 3.12, 128 MB, 30 s timeout

Receives an S3 `ObjectCreated` event notification. Logs the triggering file (`s3://bucket/key`), then calls `sfn.start_execution` on the Step Functions state machine ARN read from the `STATE_MACHINE_ARN` environment variable (injected by CloudFormation). Returns `{ statusCode: 200, executionArn: "..." }`.

**Important:** If multiple S3 event records arrive in a single invocation (batch), the function loops through all records for logging but only uses the last record's key in the Step Functions input. Configure the S3 notification on a prefix that is unlikely to receive bulk simultaneous uploads to avoid this edge case.

---

### Glue Job 1: NYCTLC Ingestion

**File:** `glue-scripts/backup-nyctlc-ingestion.py`  
**Type:** Python Shell (single node, `MaxCapacity: 0.0625` DPU)  
**Glue Version:** 3.0 / Python 3.9  
**Timeout:** 30 minutes

Discovers and downloads the last **6 months** of HVFHV trip data from the NYCTLC CloudFront CDN (`https://d37ci6vzurychx.cloudfront.net`). NYCTLC data is typically published 2-3 months after the trip month, so the job probes offsets of 2, 3, and 4 months back from today to find the latest available month, then walks back 6 months from there.

Large parquet files are uploaded via **S3 multipart upload** (10 MB chunks). The taxi zone lookup CSV is uploaded with a single `put_object` call.

After all uploads succeed it writes an empty marker object at `raw/nyctlc/ingestion.done` and an audit record to DynamoDB.

---

### Glue Job 2: Raw to Curated

**File:** `glue-scripts/backup-raw-to-curated.py`  
**Type:** Glue ETL (Spark)  
**Glue Version:** 5.1, `G.1X` worker, 2 workers  
**Timeout:** 30 minutes

**Steps:**

1. Read all Parquet files from `raw/nyctlc/fhvhv_tripdata/`.
2. Filter to Lyft only: `hvfhs_license_num == "HV0005"`.
3. Apply data quality rules (see [Data Quality Rules](#data-quality-rules)). Rejected records are written to `rejected/nyctlc/fhvhv_trips_rejected/`.
4. Add derived columns:

   | Column | Derivation |
   |---|---|
   | `trip_duration_minutes` | `trip_time / 60` |
   | `pickup_date` | date part of `pickup_datetime` |
   | `pickup_hour` | hour of `pickup_datetime` |
   | `pickup_day_of_week` | 1 (Sun) – 7 (Sat) |
   | `is_weekend` | 1 if day_of_week in {1, 7} |
   | `speed_mph` | `trip_miles / (trip_duration_minutes / 60)` |
   | `is_shared_ride` | 1 if `shared_match_flag == "Y"` |
   | `wait_time_minutes` | `(pickup_datetime - request_datetime) / 60` |

5. Post-derivation filters: speed ≤ 80 mph, duration 1–240 minutes.
6. Left-join taxi zone lookup for both pickup (`PULocationID`) and dropoff (`DOLocationID`) to add borough, zone, and service zone columns.
7. Write partitioned Parquet to `curated/nyctlc/fhvhv_trips_curated/` (partition key: `pickup_date`).

---

### Glue Job 3: Curated to Aggregated

**File:** `glue-scripts/backup-curated-to-aggregated.py`  
**Type:** Glue ETL (Spark)  
**Glue Version:** 5.1, `G.1X` worker, 2 workers  
**Timeout:** 30 minutes

Reads the curated layer and writes three aggregate tables:

| Table | Partition | Key dimensions | Key metrics |
|---|---|---|---|
| `daily_borough_summary` | `pickup_date` | date, borough | total trips, total/avg revenue, avg tip, avg miles, avg duration, avg speed |
| `hourly_pattern_summary` | none | hour, is_weekend, borough | total trips, avg fare, avg miles, avg tip %, avg speed, avg wait time |
| `route_summary` | none | pickup borough+zone, dropoff borough+zone | total trips, avg fare, avg miles, avg duration |

`route_summary` only includes origin-destination pairs with ≥ 10 trips to filter noise.

---

### Step Functions State Machine

**File:** `step-functions/pipeline-state-machine.asl.json` (reference)  
**Deployed via:** `cloudformation/lyft-pipeline.yaml`  
**Type:** Standard workflow

```
RunIngestion → RunRawToCurated → RunCuratedToAggregated → NotifySuccess → PipelineSucceeded
      │                │                    │
      └────────────────┴────────────────────┴──▶ NotifyFailure → PipelineFailed
```

Each Glue task uses `arn:aws:states:::glue:startJobRun.sync` (synchronous — Step Functions waits for the job to complete before advancing). The reference ASL adds retry logic on each state:

- Retries on `Glue.ConcurrentRunsExceededException`, `Glue.InternalServiceException`, and `States.TaskFailed`
- 2 max attempts, 30 s initial interval, 2x backoff

Any unhandled error catches to `NotifyFailure`, which publishes the error cause to SNS and transitions to a `Fail` terminal state.

---

### SNS Alerts

**Topic:** `mission-deh-hof-pipeline-alerts`

Subscribed to the email address in the `AlertEmailAddress` parameter (`connect@dataengineeringhub.in` by default). The subscription requires a one-time confirmation click from the email after the stack is first deployed.

| Event | Subject |
|---|---|
| Pipeline succeeded | `✅ Lyft Pipeline Complete - Data Available` |
| Pipeline failed | `❌ Lyft Pipeline FAILED` (includes Glue error cause) |

---

### DynamoDB Audit Table

**Table:** `mission-deh-hof-job-audit` (pre-existing, not created by this stack)

Every Glue job writes one row on completion (success or failure).

| Attribute | Description |
|---|---|
| `job_name` (PK) | Glue job name |
| `run_timestamp` (SK) | ISO 8601 timestamp of the run |
| `layer` | `raw`, `curated`, or `aggregated` |
| `records_read` | Input record count |
| `records_written` | Output record count |
| `records_rejected` | Records that failed quality checks |
| `duration_seconds` | Wall-clock job duration |
| `status` | `SUCCESS` or `FAILED` |
| `error_message` | Exception message if failed |

---

## Aggregated Output Tables

### daily_borough_summary

One row per `(pickup_date, pickup_borough)`.

| Column | Type | Description |
|---|---|---|
| pickup_date | date | Trip date |
| pickup_borough | string | NYC borough of pickup |
| total_trips | long | Count of trips |
| total_revenue | double | Sum of base passenger fares |
| avg_fare | double | Average base passenger fare |
| avg_tip | double | Average tip amount |
| avg_trip_miles | double | Average trip distance |
| avg_trip_duration_minutes | double | Average trip duration |
| avg_speed_mph | double | Average trip speed |

### hourly_pattern_summary

One row per `(pickup_hour, is_weekend, pickup_borough)`.

| Column | Type | Description |
|---|---|---|
| pickup_hour | int | Hour of day (0-23) |
| is_weekend | int | 1 = Sat/Sun, 0 = weekday |
| pickup_borough | string | NYC borough |
| total_trips | long | Count of trips |
| avg_fare | double | Average base fare |
| avg_trip_miles | double | Average distance |
| avg_tip_percentage | double | Avg tip as % of fare |
| avg_speed_mph | double | Average speed |
| avg_wait_time_minutes | double | Avg wait from request to pickup |

### route_summary

One row per `(pickup_borough, pickup_zone, dropoff_borough, dropoff_zone)` with ≥ 10 trips.

| Column | Type | Description |
|---|---|---|
| pickup_borough | string | Origin borough |
| pickup_zone | string | Origin zone |
| dropoff_borough | string | Destination borough |
| dropoff_zone | string | Destination zone |
| total_trips | long | Count of trips on this route |
| avg_fare | double | Average base fare |
| avg_trip_miles | double | Average distance |
| avg_trip_duration_minutes | double | Average duration |

---

## Data Quality Rules

Applied in the Raw → Curated job. A record is rejected if any condition below is true.

| Field | Rule |
|---|---|
| `trip_miles` | NULL, ≤ 0, or ≥ 200 |
| `base_passenger_fare` | NULL, ≤ 0, or ≥ 500 |
| `trip_time` | NULL, ≤ 0, or ≥ 14,400 s (4 hours) |
| `pickup_datetime` | NULL |
| `dropoff_datetime` | NULL or ≤ `pickup_datetime` |
| `PULocationID` | NULL |
| `DOLocationID` | NULL |
| `speed_mph` (derived) | > 80 mph |
| `trip_duration_minutes` (derived) | < 1 min or > 240 min |

Rejected records are written to `s3://<bucket>/rejected/nyctlc/fhvhv_trips_rejected/` for review.

---

## Deployment

### Prerequisites

Before deploying the CloudFormation stack:

1. The S3 bucket `mission-deh-hof-nyctlc-<account-id>` must exist.
2. The three IAM roles must exist (Glue, Lambda, Step Functions).
3. The DynamoDB table `mission-deh-hof-job-audit` must exist with `job_name` (String) as the partition key and `run_timestamp` (String) as the sort key.
4. Upload the three Glue scripts to the bucket under the `scripts/` prefix:

```bash
aws s3 cp glue-scripts/backup-nyctlc-ingestion.py      s3://mission-deh-hof-nyctlc-<account-id>/scripts/backup-nyctlc-ingestion.py
aws s3 cp glue-scripts/backup-raw-to-curated.py        s3://mission-deh-hof-nyctlc-<account-id>/scripts/backup-raw-to-curated.py
aws s3 cp glue-scripts/backup-curated-to-aggregated.py s3://mission-deh-hof-nyctlc-<account-id>/scripts/backup-curated-to-aggregated.py
```

### Deploy the Stack

```bash
aws cloudformation deploy \
  --template-file cloudformation/lyft-pipeline.yaml \
  --stack-name mission-deh-hof-lyft-pipeline \
  --capabilities CAPABILITY_NAMED_IAM \
  --parameter-overrides \
      AlertEmailAddress=your@email.com \
      DataBucketName=mission-deh-hof-nyctlc-<account-id>
```

All other parameters have defaults that match the standard resource names and can be omitted unless your environment uses different names.

### Confirm SNS Subscription

After the stack creates, AWS sends a confirmation email to `AlertEmailAddress`. Click the confirmation link to activate email alerts before the first pipeline run.

---

## Post-Deployment Manual Step

The S3 bucket is not managed by this stack, so the event notification that triggers Lambda must be configured manually after deployment. Scope it to a **landing prefix** (not `raw/`, `curated/`, or `aggregated/`) to prevent re-trigger loops.

```bash
# Get the Lambda ARN from the stack output
LAMBDA_ARN=$(aws cloudformation describe-stacks \
  --stack-name mission-deh-hof-lyft-pipeline \
  --query "Stacks[0].Outputs[?OutputKey=='TriggerFunctionArn'].OutputValue" \
  --output text)

# Add the S3 event notification (adjust prefix as needed)
aws s3api put-bucket-notification-configuration \
  --bucket mission-deh-hof-nyctlc-<account-id> \
  --notification-configuration "{
    \"LambdaFunctionConfigurations\": [{
      \"LambdaFunctionArn\": \"${LAMBDA_ARN}\",
      \"Events\": [\"s3:ObjectCreated:*\"],
      \"Filter\": {
        \"Key\": {
          \"FilterRules\": [{\"Name\": \"prefix\", \"Value\": \"landing/\"}]
        }
      }
    }]
  }"
```

---

## Branching Strategy

| Branch | Purpose |
|---|---|
| `master` | Stable / production-ready code |
| `develop` | Ongoing development |
