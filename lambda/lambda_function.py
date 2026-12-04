"""
WPL (Cricsheet JSON) ingestion Lambda.

Trigger : S3 ObjectCreated on  s3://<bucket>/raw-wpl/*.json
Output  : Parquet tables in   s3://<bucket>/clean-wpl/{matches,deliveries}/
          registered in the Glue database given by GLUE_DB
Alerts  : SNS email when a file fails validation (file is copied to failed/)

Runtime : Python 3.12 + the AWS-managed layer "AWSSDKPandas-Python312"
Env vars: CLEAN_PATH     e.g. s3://wpl-lake-yourname/clean-wpl/
          GLUE_DB        e.g. wpl
          SNS_TOPIC_ARN  e.g. arn:aws:sns:eu-west-2:123456789012:wpl-data-alerts
"""

import json
import os
import urllib.parse

import boto3

s3 = boto3.client("s3")
sns = boto3.client("sns")

# Dismissals that are NOT credited to the bowler
NON_BOWLER_WICKETS = {
    "run out", "retired hurt", "retired out", "retired not out",
    "obstructing the field",
}

# Fixed column types, so empty columns (e.g. "stage" in a league match) never break the
# write, and every file produces the same table schema in Glue/Athena.
SCHEMAS = {
    "matches": {
        "match_id": "string", "season": "string", "match_date": "string",
        "match_number": "bigint", "stage": "string", "venue": "string", "city": "string",
        "team1": "string", "team2": "string", "toss_winner": "string",
        "toss_decision": "string", "winner": "string", "result": "string",
        "win_by_runs": "bigint", "win_by_wickets": "bigint", "eliminator": "string",
        "method": "string", "player_of_match": "string",
    },
    "deliveries": {
        "match_id": "string", "season": "string", "innings": "bigint",
        "is_super_over": "boolean", "batting_team": "string", "bowling_team": "string",
        "over": "bigint", "ball_seq": "bigint", "legal_ball": "bigint",
        "batter": "string", "bowler": "string", "non_striker": "string",
        "runs_batter": "bigint", "runs_extras": "bigint", "runs_total": "bigint",
        "wides": "bigint", "noballs": "bigint", "byes": "bigint", "legbyes": "bigint",
        "is_legal_ball": "boolean", "is_wicket": "boolean", "player_out": "string",
        "wicket_kind": "string", "bowler_wicket": "boolean", "fielders": "string",
    },
}
PANDAS_TYPES = {"string": "string", "bigint": "Int64", "boolean": "boolean"}


def to_typed_frame(pd, name: str, rows: list[dict]):
    """Build a DataFrame with exact nullable types matching SCHEMAS[name]."""
    cols = SCHEMAS[name]
    df = pd.DataFrame(rows).reindex(columns=list(cols))
    return df.astype({c: PANDAS_TYPES[t] for c, t in cols.items()})


# ---------------------------------------------------------------------------
# 1. Validation: returns a list of problems (empty list = file is fine)
# ---------------------------------------------------------------------------
def validate(match: dict) -> list[str]:
    problems = []

    info = match.get("info")
    if not isinstance(info, dict):
        return ["missing 'info' section"]
    if "innings" not in match:
        problems.append("missing 'innings' section")

    teams = info.get("teams", [])
    if len(teams) != 2:
        problems.append(f"expected 2 teams, found {len(teams)}")
    for key in ("dates", "venue", "outcome", "season"):
        if not info.get(key):
            problems.append(f"info.{key} is missing or empty")

    outcome = info.get("outcome", {})
    no_result = outcome.get("result") == "no result"
    innings = match.get("innings", [])
    if not innings and not no_result:
        problems.append("no innings but outcome is not 'no result'")

    for i, inn in enumerate(innings, start=1):
        if inn.get("team") not in teams:
            problems.append(f"innings {i}: team '{inn.get('team')}' not in {teams}")
        for over in inn.get("overs", []):
            for b, d in enumerate(over.get("deliveries", []), start=1):
                where = f"innings {i} over {over.get('over')} ball {b}"
                for k in ("batter", "bowler", "non_striker"):
                    if not d.get(k):
                        problems.append(f"{where}: missing {k}")
                runs = d.get("runs", {})
                try:
                    rb, rx, rt = int(runs["batter"]), int(runs["extras"]), int(runs["total"])
                except (KeyError, TypeError, ValueError):
                    problems.append(f"{where}: runs block missing or not numeric")
                    continue
                if min(rb, rx, rt) < 0:
                    problems.append(f"{where}: negative runs")
                if rb + rx != rt:
                    problems.append(f"{where}: batter {rb} + extras {rx} != total {rt}")

    return problems[:25]  # keep alert emails readable


# ---------------------------------------------------------------------------
# 2. Flattening: nested Cricsheet JSON -> two flat lists of rows
# ---------------------------------------------------------------------------
def flatten(match: dict, match_id: str) -> tuple[list[dict], list[dict]]:
    info = match["info"]
    teams = info["teams"]
    outcome = info.get("outcome", {})
    by = outcome.get("by", {})
    season = str(info["season"])

    match_row = {
        "match_id": match_id,
        "season": season,
        "match_date": info["dates"][0],
        "match_number": info.get("event", {}).get("match_number"),
        "stage": info.get("event", {}).get("stage"),
        "venue": info.get("venue"),
        "city": info.get("city"),
        "team1": teams[0],
        "team2": teams[1],
        "toss_winner": info.get("toss", {}).get("winner"),
        "toss_decision": info.get("toss", {}).get("decision"),
        "winner": outcome.get("winner"),
        "result": outcome.get("result", "win" if outcome.get("winner") else None),
        "win_by_runs": by.get("runs"),
        "win_by_wickets": by.get("wickets"),
        "eliminator": outcome.get("eliminator"),
        "method": outcome.get("method"),
        "player_of_match": ", ".join(info.get("player_of_match", [])),
    }

    deliveries = []
    for inn_no, inn in enumerate(match.get("innings", []), start=1):
        batting = inn["team"]
        bowling = teams[1] if batting == teams[0] else teams[0]
        super_over = bool(inn.get("super_over", False))
        for over in inn.get("overs", []):
            legal_ball = 0
            for seq, d in enumerate(over.get("deliveries", []), start=1):
                extras = d.get("extras", {})
                is_legal = "wides" not in extras and "noballs" not in extras
                if is_legal:
                    legal_ball += 1
                wickets = d.get("wickets", [])
                w = wickets[0] if wickets else {}
                deliveries.append({
                    "match_id": match_id,
                    "season": season,
                    "innings": inn_no,
                    "is_super_over": super_over,
                    "batting_team": batting,
                    "bowling_team": bowling,
                    "over": int(over["over"]) + 1,          # Cricsheet overs are 0-based
                    "ball_seq": seq,                        # every delivery incl. wides
                    "legal_ball": legal_ball if is_legal else None,
                    "batter": d["batter"],
                    "bowler": d["bowler"],
                    "non_striker": d["non_striker"],
                    "runs_batter": int(d["runs"]["batter"]),
                    "runs_extras": int(d["runs"]["extras"]),
                    "runs_total": int(d["runs"]["total"]),
                    "wides": int(extras.get("wides", 0)),
                    "noballs": int(extras.get("noballs", 0)),
                    "byes": int(extras.get("byes", 0)),
                    "legbyes": int(extras.get("legbyes", 0)),
                    "is_legal_ball": is_legal,
                    "is_wicket": bool(wickets),
                    "player_out": w.get("player_out"),
                    "wicket_kind": w.get("kind"),
                    "bowler_wicket": bool(wickets) and w.get("kind") not in NON_BOWLER_WICKETS,
                    "fielders": ", ".join(f.get("name", "") for f in w.get("fielders", [])) or None,
                })
    return [match_row], deliveries


# ---------------------------------------------------------------------------
# 3. Alerts
# ---------------------------------------------------------------------------
def alert(bucket: str, key: str, problems: list[str]) -> None:
    topic = os.environ.get("SNS_TOPIC_ARN")
    body = (
        f"File failed validation and was NOT loaded:\n  s3://{bucket}/{key}\n\n"
        "Problems:\n  - " + "\n  - ".join(problems) +
        f"\n\nA copy was saved to s3://{bucket}/failed/{key.split('/')[-1]}"
    )
    print(body)
    if topic:
        sns.publish(TopicArn=topic, Subject="WPL pipeline: bad file", Message=body[:250_000])


# ---------------------------------------------------------------------------
# 4. Lambda entry point
# ---------------------------------------------------------------------------
def lambda_handler(event, context):
    print("Step 1/5: handler started, importing pandas + awswrangler...")
    import awswrangler as wr   # from the AWSSDKPandas layer
    import pandas as pd
    print("Step 2/5: imports done")

    clean_path = os.environ["CLEAN_PATH"].rstrip("/") + "/"
    glue_db = os.environ["GLUE_DB"]
    results = []

    for record in event["Records"]:
        bucket = record["s3"]["bucket"]["name"]
        key = urllib.parse.unquote_plus(record["s3"]["object"]["key"])
        match_id = key.split("/")[-1].removesuffix(".json")

        print(f"Step 3/5: reading s3://{bucket}/{key}")
        try:
            raw = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
            match = json.loads(raw)
            problems = validate(match)
        except json.JSONDecodeError as e:
            problems = [f"not valid JSON: {e}"]

        if problems:
            s3.copy_object(Bucket=bucket, Key=f"failed/{key.split('/')[-1]}",
                           CopySource={"Bucket": bucket, "Key": key})
            alert(bucket, key, problems)
            results.append({"file": key, "status": "rejected", "problems": len(problems)})
            continue   # don't raise: raising makes S3 retry and you'd get 3 emails

        matches, deliveries = flatten(match, match_id)
        print(f"Step 4/5: validation passed, {len(deliveries)} deliveries flattened")

        # Partitioned by season + match_id and written with overwrite_partitions,
        # so re-uploading the same file replaces it instead of duplicating rows.
        for name, rows in (("matches", matches), ("deliveries", deliveries)):
            if not rows:
                continue
            print(f"Step 5/5: writing {name} to Parquet + Glue table wpl.{name}")
            wr.s3.to_parquet(
                df=to_typed_frame(pd, name, rows),
                dtype=SCHEMAS[name],
                path=f"{clean_path}{name}/",
                dataset=True,
                database=glue_db,
                table=name,
                partition_cols=["season", "match_id"],
                mode="overwrite_partitions",
            )

        print(f"Loaded {key}: {len(deliveries)} deliveries")
        results.append({"file": key, "status": "loaded", "deliveries": len(deliveries)})

    return {"results": results}
