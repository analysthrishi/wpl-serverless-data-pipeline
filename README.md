# wpl-serverless-data-pipeline 🏏

**A serverless AWS pipeline that validates, cleans and loads Women's Premier League (WPL) ball-by-ball data so it can be queried with plain SQL.**

Drop a raw Cricsheet match file into S3. Within seconds it is checked for problems, flattened from nested JSON into two clean tables, stored as Parquet and ready to query in Athena. If a file is broken, it's set aside and an email alert explains what's wrong.

![Architecture](docs/architecture.png)

---

## Why I built it

Analysing cricket data usually means downloading files, running scripts on a laptop and hoping nothing in the data is broken. I wanted a pipeline that:

- **runs itself:** uploading a file is the only manual step
- **protects data quality:** bad files never reach the analytics tables
- **costs close to nothing:** no servers sit idle waiting for work
- **answers questions in SQL:** no need to load JSON into pandas every time

## How it works

| Step | Service | What happens |
|---|---|---|
| 1 | **Amazon S3** (`raw-wpl/`) | A Cricsheet match JSON file is uploaded |
| 2 | **AWS Lambda** (Python 3.12) | An S3 event triggers the function |
| 3 | Lambda: validate | Checks teams, dates, venue, outcome, season, innings and every delivery (batter/bowler present, `batter + extras = total`, no negative runs) |
| 4a | Lambda: flatten → **S3** (`clean-wpl/`) | Valid files become two Parquet tables, partitioned by `season / match_id` |
| 4b | **S3** (`failed/`) + **Amazon SNS** | Invalid files are copied aside and an email lists every problem found |
| 5 | **AWS Glue Data Catalog** | The `matches` and `deliveries` tables and their partitions are registered automatically |
| 6 | **Amazon Athena** | Query the data with standard SQL, paying only for the data scanned |
| – | **Amazon CloudWatch** | Every run is logged step by step for debugging |

### Data model

**`matches`**: one row per match
`match_id, season, match_date, match_number, stage, venue, city, team1, team2, toss_winner, toss_decision, winner, result, win_by_runs, win_by_wickets, eliminator, method, player_of_match`

**`deliveries`**: one row per ball
`match_id, season, innings, is_super_over, batting_team, bowling_team, over, ball_seq, legal_ball, batter, bowler, non_striker, runs_batter, runs_extras, runs_total, wides, noballs, byes, legbyes, is_legal_ball, is_wicket, player_out, wicket_kind, bowler_wicket, fielders`

Cricket rules built into the model:
- **Wides and no-balls** don't count as legal balls (`is_legal_ball`, `legal_ball`).
- **Run-outs and retirements** don't count as the bowler's wickets (`bowler_wicket`).
- **Super overs** are flagged so they can be excluded from career stats.
- **Overs** are converted from Cricsheet's 0-based numbering to the familiar 1–20.

## Sample insights

> _Replace with your own results from `sql/athena_queries.sql` after loading all matches._

| Question | Finding |
|---|---|
| Top run scorer | _e.g. Player X: N runs at a strike rate of S_ |
| Top wicket-taker (min. 10 overs) | _…_ |
| Does winning the toss help? | _Toss winners won N% of matches_ |
| Run rate by phase | _Powerplay X, middle Y, death Z runs per over_ |

## Screenshots

| | |
|---|---|
| ![CloudWatch log of a successful run](docs/screenshots/cloudwatch-success.png) | ![Athena query result](docs/screenshots/athena-results.png) |
| A successful run, Steps 1–5 | SQL results in Athena |
| ![SNS alert email](docs/screenshots/sns-alert.png) | ![Partitioned Parquet in S3](docs/screenshots/s3-partitions.png) |
| Alert email for a bad file | Parquet partitioned by season and match |

## Design decisions

- **Parquet instead of JSON.** A columnar, compressed format: Athena reads only the columns a query needs, so it's faster and cheaper per query.
- **Partitioned by `season / match_id` with `overwrite_partitions`.** Re-uploading a match replaces it instead of duplicating rows, so the pipeline is safe to re-run (idempotent).
- **Explicit column types.** Every column has a fixed type, so an empty field (such as `stage` in a league match) can't break the write, and every file produces the same schema.
- **Bad files don't raise errors.** If Lambda raised an exception, S3 would retry the run twice and send three identical alerts. Instead the file is copied to `failed/`, one alert is sent and the run ends cleanly.
- **The catalog is managed in code.** The Lambda registers tables and partitions itself, so no Glue crawler is needed (fewer moving parts and lower cost).
- **Least-privilege IAM role.** The function can only touch this bucket, the `wpl` database and the alert topic.
- **Limited concurrency during bulk loads.** Reserved concurrency stops many runs from updating the same Glue table at once.

## Problems I hit and how I fixed them

| Symptom | Cause | Fix |
|---|---|---|
| Run stopped after exactly 60 s with no output | 128 MB of memory made importing pandas/pyarrow too slow (Lambda CPU scales with memory) | Raised memory to 1024 MB; imports now take about 7 s |
| `UndetectedType … stage column` | A column with only empty values has no type to infer | Added an explicit schema for both tables |
| `NoSuchBucket` | The `CLEAN_PATH` environment variable still had a placeholder bucket name | Set it to the real bucket |
| No alert emails | The SNS email subscription was still *Pending confirmation* | Confirmed the subscription via the email link |

I added step-by-step `print` messages ("Step 1/5" to "Step 5/5") to the Lambda, which made each of these quick to pinpoint in CloudWatch.

## Cost

For about 90 matches this costs close to **£0/month**. Lambda, SNS email and the Glue Data Catalog stay within AWS's free allowances at this scale. S3 stores only a few MB, and Athena charges per data scanned, which is tiny for Parquet this size. A budget alert is set as a safety net.

## Repository layout

```
wpl-serverless-data-pipeline/
├── lambda/lambda_function.py     # validation, flattening, Parquet + Glue write, alerts
├── infra/iam_policy.json         # least-privilege policy for the Lambda role
├── sql/athena_queries.sql        # starter analysis queries
├── sample_data/                  # a non-match file to test the alert path
└── docs/                         # architecture diagram and screenshots
```

## Set it up yourself

1. **S3:** create a private bucket with the folders `raw-wpl/`, `clean-wpl/`, `failed/` and `athena-result/`.
2. **SNS:** create a Standard topic `wpl-data-alerts` with an email subscription, then confirm it from your inbox.
3. **Glue:** create the database:
   ```bash
   aws glue create-database --database-input Name=wpl
   ```
4. **Lambda:** create a Python 3.12 function and paste in `lambda/lambda_function.py`. Then:
   - add the AWS layer `AWSSDKPandas-Python312`
   - set memory to 1024 MB and timeout to 1 minute
   - add the environment variables:
     | Variable | Value |
     |---|---|
     | `CLEAN_PATH` | `s3://<bucket>/clean-wpl/` |
     | `GLUE_DB` | `wpl` |
     | `SNS_TOPIC_ARN` | your topic ARN |
   - attach `infra/iam_policy.json` to the function's role, with your bucket name and account ID filled in
5. **Trigger:** add an S3 trigger on the bucket with prefix `raw-wpl/` and suffix `.json`.
6. **Load data:** download the WPL JSON zip from [Cricsheet](https://cricsheet.org/downloads/) and upload the match files:
   ```bash
   aws s3 cp ./wpl_json/ s3://<bucket>/raw-wpl/ --recursive --exclude "*" --include "*.json"
   ```
7. **Query:** in Athena, set the query result location to `s3://<bucket>/athena-result/`, choose database `wpl` and run `sql/athena_queries.sql`.

## Ideas for next steps

- Rebuild the whole stack from code with AWS SAM or Terraform
- Add a dashboard (Amazon QuickSight or Streamlit) on top of Athena
- Extend the same pipeline to other leagues (IPL, The Hundred) as separate databases
- Add unit tests for `validate()` and `flatten()` and run them on every push with GitHub Actions

## Data credit

Match data comes from **[Cricsheet](https://cricsheet.org)**, which provides free ball-by-ball cricket data. See their site for licence terms. This repository includes no match files; download them directly from Cricsheet.

## Tech

`AWS Lambda` · `Amazon S3` · `AWS Glue Data Catalog` · `Amazon Athena` · `Amazon SNS` · `Amazon CloudWatch` · `IAM` · `Python` · `pandas` · `AWS SDK for pandas (awswrangler)` · `Parquet` · `SQL`
