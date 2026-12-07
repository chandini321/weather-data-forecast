# Weather Data Forecast — Project Runbook

This document records what the project does, how it is deployed and operated, and how to extend it with dbt and a dashboard. It describes the current implementation as of 7 December 2026. Keep it updated when project IDs, regions, resource names, schedules, or schemas change.

## 1. What this project does

The pipeline fetches five-day forecasts from OpenWeather for Hyderabad, Bangalore, Chennai, and Mumbai. Airflow uploads the source CSV to Cloud Storage, starts a PySpark batch on Dataproc Serverless, and merges the transformed rows into BigQuery.

```mermaid
flowchart LR
    O[OpenWeather API] --> E[Airflow extract DAG]
    E --> G[Cloud Storage raw CSV]
    G --> D[Airflow transform DAG]
    D --> P[Dataproc Serverless PySpark]
    P --> S[BigQuery staging table]
    S --> M[BigQuery MERGE]
    M --> B[weather_analytics.forecast]
    D -. task failure email .-> A[Gmail via SMTP]
```

The extract and transform are separate DAGs. The extract DAG triggers the transform DAG with `wait_for_completion=False`; therefore, an extract run can succeed even if the Dataproc/BigQuery transform later fails. Check both DAGs when diagnosing a run.

## 2. Tools and services used

| Tool/service | Purpose |
|---|---|
| VS Code | Edit Python DAGs, PySpark code, and documentation. |
| Git and GitHub | Version control and source repository: `chandini321/weather-data-forecast`. |
| GitHub Actions | On pushes to `main`, authenticate to Google Cloud, upload the Spark script, and import the DAG files. |
| Google Cloud CLI (`gcloud`) | Authenticate, trigger/unpause DAGs, inspect Composer, and access Cloud Logging. |
| Cloud Composer Gen 3 / Airflow 2.11 | Schedule and orchestrate extraction and transformation. |
| OpenWeather API | Source of five-day, three-hour forecast records. |
| Cloud Storage | Holds raw daily CSV files, the Spark script, and BigQuery temporary/staging data. |
| Dataproc Serverless / PySpark | Flattens and casts forecast data before loading it to BigQuery. |
| BigQuery | Stores and upserts weather forecasts. |
| Secret Manager and Gmail SMTP | Securely provide the SMTP App Password for Airflow failure notifications. |
| dbt and a dashboard tool | Planned next phase; not implemented yet. |

## 3. Google Cloud resources and names

| Resource | Current value |
|---|---|
| Project ID | `pioneering-flow-436606-t9` |
| Project number | `119944662614` |
| Composer environment | `airflow-dev` |
| Composer/Dataproc region | `asia-south1` |
| Composer image | Managed Airflow Gen 3, Airflow 2.11.1 (the exact build can change during upgrades) |
| Composer/Dataproc service account | `119944662614-compute@developer.gserviceaccount.com` |
| Raw and script bucket | `gs://weather-data-project` |
| Raw forecast file | `gs://weather-data-project/weather/<Airflow ds>/forecast.csv` |
| Spark script URI | `gs://weather-data-project/script/weather_data_processing.py` |
| BigQuery temporary GCS bucket | `bq-temp-project` |
| BigQuery dataset and table | `weather_analytics.forecast` |
| Full BigQuery table ID | `pioneering-flow-436606-t9.weather_analytics.forecast` |
| OpenWeather Airflow Variable | `openweather_api_key` |
| SMTP Secret Manager secret | `airflow-config-smtp-password` |

Do not put OpenWeather keys, Gmail App Passwords, service-account keys, or other secret values in this document, source files, or GitHub commits. GitHub Actions reads its GCP credentials from repository Actions secrets named `GCP_SA_KEY` and `GCP_PROJECT_ID`.

## 4. Repository layout

```text
weather-data-forecast/
├── .github/workflows/ci-cd.yaml
├── docs/PROJECT_RUNBOOK.md
├── spark_job/weather_data_processing.py
├── weather_airflow_dags/extract_data_dag.py
├── weather_airflow_dags/transform_data_dag.py
└── weather_airflow_dags/email_delivery_test.py
```

- `extract_data_dag.py`: calls OpenWeather, writes the CSV to GCS, and triggers the transform DAG.
- `transform_data_dag.py`: runs the Dataproc batch, merges the run's staging table into BigQuery, and deletes the staging table after a successful merge.
- `weather_data_processing.py`: reads the dated CSV, flattens/casts fields, assigns zero to missing `rain.3h`, deduplicates each run by `(city, dt)`, and writes that run's staging table.
- `email_delivery_test.py`: manual-only smoke-test DAG. It is not part of the weather pipeline. Remove it from the repository and push the deletion when no longer needed.
- `ci-cd.yaml`: deployment workflow. It runs on pushes to `main`.

## 5. Rebuilding or updating the pipeline: end-to-end procedure

Use this sequence when returning to the project later or changing the pipeline:

1. Open the repository folder in VS Code. Edit the DAGs under `weather_airflow_dags/` for orchestration/email/schedule changes, or `spark_job/weather_data_processing.py` for data transformation changes. Keep credentials out of code.
2. Review the change locally with `git status` and `git diff`. Commit and push to GitHub `main` using the commands in Section 7.
3. Open the repository's **Actions** tab and confirm the deployment workflow completed successfully. A failed workflow means the new files may not have reached Composer or the script bucket.
4. In Google Cloud Console, select project `pioneering-flow-436606-t9`. Confirm Composer environment `airflow-dev` is running in `asia-south1` and that the deployed DAGs appear in Airflow. The extract DAG must be unpaused.
5. In the Airflow UI, set the `openweather_api_key` Variable if it is missing. Trigger `openweather_api_to_gcs` once for an end-to-end check. Later runs are scheduled automatically at 9:00 AM IST.
6. Follow both DAGs: extract/upload, then the triggered transform/Dataproc/MERGE. Check the task logs at the point of failure; for a Dataproc failure, open that batch's driver logs.
7. In BigQuery, confirm the dataset `weather_analytics` and table `forecast` are in `asia-south1`. The table must exist before the merge DAG runs. Use the verification queries in Section 10.
8. Confirm that the table has the expected city/time records and that its last-modified time updated. Only call the daily load successful after the transform DAG's merge task succeeds.

### BigQuery setup and verification

The project uses BigQuery dataset `weather_analytics` and table `forecast`. The dataset/table already exist. If recreating them, create the dataset in `asia-south1` and create the target table before running the pipeline; the first transform adds `city` and `country` columns if they are missing. Grant the runtime service account the BigQuery job and dataset write permissions required to create a staging table, merge into the target, and delete staging tables.

In BigQuery Studio, choose project `pioneering-flow-436606-t9`, open dataset `weather_analytics`, and select table `forecast` to inspect the schema and rows. Use SQL queries in Section 10 to check counts and freshness. The pipeline stores timestamps as UTC `TIMESTAMP`; convert them to `Asia/Kolkata` for display. The target table is current-state forecast data keyed by city and forecast instant, so repeated loads update matching rows rather than append duplicates.

Avoid truncating the table during normal operations. A one-time truncate is only needed if intentionally removing legacy rows that were loaded before the city-aware merge was added. Archive rows first if they need to be retained.

## 6. Pipeline details

### 6.1 Daily extraction

The DAG ID is `openweather_api_to_gcs`. It runs at `0 9 * * *` using the timezone-aware `Asia/Kolkata` start date, so its wall-clock schedule is 9:00 AM India time (03:30 UTC).

The extraction task calls the OpenWeather five-day forecast endpoint for:

- Hyderabad, IN
- Bangalore, IN
- Chennai, IN
- Mumbai, IN

It uses `pandas==2.2.3` and `requests==2.31.0` in a Python virtual environment. `pandas==2.2.3` is pinned because the Composer worker runs Python 3.12; the earlier `pandas==1.5.3` pin tried to build from source and failed.

The CSV is pushed through Airflow XCom to `upload_to_gcs`, which writes:

```text
gs://weather-data-project/weather/<ds>/forecast.csv
```

Airflow's `ds` is the logical date/data-interval date, not always the calendar date on which the task physically runs. For example, the 9:00 AM IST run on Dec 7 can use a `ds` of Dec 6 and write under `weather/2026-12-06/`. The extract DAG passes that same value to the transform DAG as `source_ds`, so both use the same file path.

### 6.2 Transform and idempotent merge

The transform DAG ID is `transformed_weather_data_to_bq`. It runs only when triggered by the extract DAG (or when manually triggered).

The transform task sequence is:

1. Submit the PySpark script to Dataproc Serverless in `asia-south1`, runtime 2.2.
2. Read the matching CSV from GCS using `source_ds`.
3. Convert and rename forecast columns, preserve `city` and `country`, fill missing `rain.3h` with `0.0`, and remove duplicate source rows by `(city, dt)`.
4. Write to a unique BigQuery staging table named `forecast_staging_<run timestamp>`. The staging write uses overwrite, so a retry does not fail because an old staging table exists.
5. Run a BigQuery script that adds `city` and `country` columns if needed, then `MERGE`s the staging data into `weather_analytics.forecast` using `(city, dt)` as the key. Matching rows are updated; new rows are inserted.
6. Delete the staging table after the merge succeeds.

The MERGE makes a retry or repeated forecast timestamp update the existing city/time row rather than append another copy. BigQuery's `dt` field is the UTC forecast instant; the city is part of the key because all cities can have a forecast for the same instant.

#### Existing table cleanup / migration

The original table was created before `city` and `country` were selected into the final dataset. Those legacy rows have `NULL` city, so the new `(city, dt)` merge cannot match them. The user plans to clear the previous table contents before running the new implementation. To clear rows but retain the table object/schema, run in BigQuery:

```sql
TRUNCATE TABLE `pioneering-flow-436606-t9.weather_analytics.forecast`;
```

Do not drop the table: the transform DAG's MERGE expects it to exist. If old data must be retained, copy/archive it before truncating. Once the first city-aware load succeeds, the new MERGE key will be stable for future runs.

### 6.3 Timestamp display

BigQuery `TIMESTAMP` values represent absolute instants and are normally displayed in UTC. Keep them in UTC for storage and convert to India time in reports/queries:

```sql
SELECT
  DATETIME(dt, "Asia/Kolkata") AS dt_ist,
  DATETIME(forecast_time, "Asia/Kolkata") AS forecast_time_ist,
  city,
  country,
  rain_3h
FROM `pioneering-flow-436606-t9.weather_analytics.forecast`;
```

The `rain_3h` value is `0.0` when OpenWeather omitted its optional `rain.3h` field. Existing rows are not changed by a code update; rerun/reload them if they need this normalization.

## 7. Deploying code

The GitHub Actions workflow runs on pushes to `main`. It:

1. Authenticates using GitHub Actions secret `GCP_SA_KEY`.
2. Sets the project using secret `GCP_PROJECT_ID`.
3. Copies `spark_job/weather_data_processing.py` to `gs://weather-data-project/script/`.
4. Imports `weather_airflow_dags/` into Composer environment `airflow-dev` in `asia-south1`.

Typical commands from the repository root:

```bash
git status
git add weather_airflow_dags/ spark_job/ docs/ README.md
git commit -m "Describe the change"
git push https://github.com/chandini321/weather-data-forecast.git HEAD:main
```

After pushing, check the repository's **Actions** tab and wait for the deployment job to finish successfully. `Everything up-to-date` means there were no new commits to deploy. If a push is rejected because `main` has newer commits, fetch/pull and merge them first; do not force-push.

## 8. One-time Composer setup

### Airflow variable

The extraction DAG reads `openweather_api_key`. Create/set this Airflow Variable once using the Airflow UI or:

```bash
gcloud composer environments run airflow-dev \
  --location asia-south1 \
  variables set -- openweather_api_key YOUR_OPENWEATHER_API_KEY
```

Do not commit the actual API key. If setting it on a shared terminal, avoid leaving the key in shell history.

### Unpause and run the DAG

New Airflow DAGs can be paused. Unpause the extract DAG once:

```bash
gcloud composer environments run airflow-dev \
  --location asia-south1 \
  dags unpause -- openweather_api_to_gcs
```

Trigger a one-time run for verification:

```bash
gcloud composer environments run airflow-dev \
  --location asia-south1 \
  dags trigger -- openweather_api_to_gcs
```

After that, Airflow schedules it daily at 9:00 AM IST while the Composer environment is running. The environment was created in development mode; if it is hibernated, resume it for scheduled runs. No Airflow UI visit is needed every day.

## 9. Email failure alerts

Both production DAGs set `email_on_failure=True`, `email_on_retry=False`, one retry, and a five-minute retry delay. A notification is sent only after a task finally fails; a successful pipeline does not send a success email.

Composer Gen 3 uses Gmail SMTP with an App Password stored in Secret Manager. Current setup:

- Gmail account: the sender configured in the Composer SMTP overrides.
- Secret Manager secret: `airflow-config-smtp-password` (contains the Gmail App Password, not the regular account password).
- Composer service account: `119944662614-compute@developer.gserviceaccount.com` must have `roles/secretmanager.secretAccessor` on that secret.
- Composer secret backend override:
  - `[secrets] backend` = `airflow.providers.google.cloud.secrets.secret_manager.CloudSecretManagerBackend`
  - `[secrets] backend_kwargs` = `{"project_id":"pioneering-flow-436606-t9"}`
- Email backend: `[email] email_backend` = `airflow.utils.email.send_email_smtp`.
- SMTP host/port: `smtp.gmail.com:587`, STARTTLS enabled, SSL disabled.
- SMTP username and sender are the Gmail sender address.
- `[smtp] smtp_password_secret` = `smtp-password`. Composer prepends `airflow-config-` and retrieves `airflow-config-smtp-password`.

The manual-only `email_delivery_test` DAG uses `EmailOperator` to test delivery. It was used successfully. Trigger it with:

```bash
gcloud composer environments run airflow-dev \
  --location asia-south1 \
  dags trigger -- email_delivery_test
```

Check the inbox and spam folder. Remove `weather_airflow_dags/email_delivery_test.py` and push the deletion after testing if this test DAG is no longer wanted.

## 10. Monitoring and troubleshooting

### Check Airflow runs

```bash
gcloud composer environments run airflow-dev \
  --location asia-south1 \
  dags list-runs -- -d openweather_api_to_gcs

gcloud composer environments run airflow-dev \
  --location asia-south1 \
  dags list-runs -- -d transformed_weather_data_to_bq
```

Check these tasks in order:

1. `extract_weather_data`
2. `upload_to_gcs`
3. `trigger_data_transform_dag`
4. Downstream `spark_job_on_dataproc_serverless`
5. `merge_weather_forecast_to_bigquery`
6. `delete_staging_table`

The trigger task succeeding only means the transform DAG was launched. It does not wait for Dataproc or BigQuery to finish.

### Verify BigQuery data

```sql
SELECT DATE(forecast_time) AS forecast_date, COUNT(*) AS rows
FROM `pioneering-flow-436606-t9.weather_analytics.forecast`
GROUP BY forecast_date
ORDER BY forecast_date DESC;
```

This groups by forecast time, not load time. A daily OpenWeather forecast includes future forecast timestamps, so use the Airflow run/task states and the table's last-modified time to confirm a specific daily load.

Table metadata check:

```sql
SELECT
  row_count,
  TIMESTAMP_MILLIS(last_modified_time) AS last_modified_utc
FROM `pioneering-flow-436606-t9.weather_analytics.__TABLES__`
WHERE table_id = 'forecast';
```

### Common failures seen in this project

| Symptom | Meaning / next check |
|---|---|
| `pandas==1.5.3` build fails on Python 3.12 | The project pins `pandas==2.2.3`; confirm the latest DAG deployment reached Composer. |
| `rain.3h` unresolved | OpenWeather omitted the optional field. The current Spark code writes `0.0` instead. |
| `Not found: Dataset` | Check the exact project/dataset/table path and dataset location. Target is `pioneering-flow-436606-t9.weather_analytics.forecast`. |
| `SaveMode is set to ErrorIfExists` on final table | Old code wrote directly to the existing table. Current code writes a staging table and merges. Confirm the Spark script was uploaded by GitHub Actions. |
| Dataproc batch failed | Airflow shows a wrapper exception. Open Dataproc batch driver logs for the first Spark/BigQuery error. |
| Table has no new rows, but extract DAG is green | Check the separate transform DAG; its trigger is asynchronous. |
| Gmail `Authentication Required` / `smtp_password not found` | Confirm exact Secret Manager name, Composer Secret Accessor IAM permission, secrets backend overrides, and `smtp_password_secret`. |
| No email on a successful run | Expected; current DAGs email only on failure after retries. |

## 11. Planned next phase: dbt and dashboard

These items are planned, not implemented in the current repository.

### dbt staging

- Configure dbt for BigQuery and add a `sources.yml` that points to `weather_analytics.forecast`.
- Create staging models such as `stg_weather_forecast` to standardize names, types, null handling, and timestamp presentation.
- Add dbt tests for required fields, accepted values/ranges, and uniqueness of `(city, dt)`.
- Document model freshness and source lineage.

### dbt intermediate

- Add reusable transformations for local date/time in `Asia/Kolkata`, daily forecast summaries, and weather-condition normalization.
- Decide whether history is current-state upsert data or daily snapshots before modeling trends.

### dbt marts

- Define dashboard-ready models, for example city-level daily forecast summaries, temperature ranges, precipitation probability, humidity, and wind metrics.
- Build marts from staging/intermediate models; keep business metric definitions in dbt rather than dashboard-specific calculations where practical.

### Dashboard

- Choose the dashboard tool (for example, Looker Studio) after the marts and metric definitions are stable.
- Connect the dashboard to the marts, set refresh expectations, and verify timezone/metric definitions.
- Document dashboard ownership, refresh time, and the data freshness indicator.

## 12. Operational checklist

Before considering a daily run complete:

- GitHub Actions deployment succeeded for the latest commit.
- Composer environment is running and the extract DAG is unpaused.
- The scheduled extract run succeeded through GCS upload.
- The triggered transform DAG's Dataproc and BigQuery MERGE tasks succeeded.
- BigQuery table modification time is current and row counts/forecast dates look reasonable.
- If a task failed, its failure email arrived; if not, check Composer logs and SMTP secret access.
