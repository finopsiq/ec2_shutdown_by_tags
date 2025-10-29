# scripts/stop_by_tag.py
# =============================================================================
# What this does
#   Stops EC2 instances selected by tag at scale. Optional ALB drain.
#
# Use when
#   - Nightly cost saves for non-prod fleets (dev/staging).
#
# Tag contract
#   Required: Schedule=OffHours
#   Env gating: Env=dev|staging (set via --env-allow)
#   Safety: KeepAlive=true|false
#   Optional: TargetGroupArn=arn1,arn2
#
# Examples
#   Only stop dev and staging during off hours:
#     --tag-key Schedule --tag-value OffHours --env-allow dev,staging
#   Result: Env=prod is untouched.
#
#  NOTE, does not work on one time spot instances, use other script
#
#  How to run:
#
# python scripts/stop_by_tag.py \
#  --tag-key Schedule --tag-value OffHours \
#  --env-allow dev,staging \
#  --region us-west-2 --log-bucket org-audit-logs --dry-run false
# =============================================================================

import argparse, time, json, concurrent.futures
import boto3, botocore


def list_instances(ec2, schedule_key, schedule_val, env_allow):
    filters = [
        {"Name": f"tag:{schedule_key}", "Values": [schedule_val]},
        {"Name": "instance-state-name", "Values": ["running"]},
        # removed KeepAlive filter
    ]
    if env_allow:
        filters.append({"Name": "tag:Env", "Values": env_allow})

    ids = []
    paginator = ec2.get_paginator("describe_instances")
    for page in paginator.paginate(Filters=filters):
        for r in page["Reservations"]:
            for i in r["Instances"]:
                tags = {t["Key"]: str(t["Value"]).lower() for t in i.get("Tags", [])}
                if tags.get("keepalive") in ("true", "yes", "1"):
                    continue  # explicit opt-out
                ids.append(i["InstanceId"])
    return ids



def tg_arns_for_instance(ec2, instance_id):
    """Return list of TG ARNs from tag TargetGroupArn=arn1,arn2 (if present)."""
    tags = ec2.describe_tags(Filters=[{"Name": "resource-id", "Values": [instance_id]}])["Tags"]
    for t in tags:
        if t["Key"] == "TargetGroupArn" and t["Value"]:
            return [x for x in t["Value"].split(",") if x]
    return []


def deregister_all(elbv2, instance_id, tgs):
    for tg in tgs:
        elbv2.deregister_targets(TargetGroupArn=tg, Targets=[{"Id": instance_id}])


def drain_wait(elbv2, instance_id, tgs, timeout=300):
    end = time.time() + timeout
    while time.time() < end:
        active = False
        for tg in tgs:
            th = elbv2.describe_target_health(TargetGroupArn=tg, Targets=[{"Id": instance_id}])
            for d in th.get("TargetHealthDescriptions", []):
                s = d["TargetHealth"]["State"]
                if s in ("healthy", "initial", "draining"):
                    active = True
        if not active:
            return True
        time.sleep(5)
    return False


def stop_batch(ec2, ids):
    if not ids:
        return
    backoff = 1.0
    for _ in range(5):
        try:
            ec2.stop_instances(InstanceIds=ids)
            return
        except botocore.exceptions.ClientError as e:
            if e.response["Error"]["Code"] in ("RequestLimitExceeded", "Throttling"):
                time.sleep(backoff); backoff *= 2
            else:
                raise


def main():
    p = argparse.ArgumentParser(description="Stop EC2 instances by tag with optional ALB drain.")
    p.add_argument("--tag-key", required=True, help="Selector tag key. e.g., Schedule")
    p.add_argument("--tag-value", required=True, help="Selector tag value. e.g., OffHours")
    p.add_argument("--env-allow", default="", help="Comma list of allowed Env values. e.g., dev,staging")
    p.add_argument("--region", required=True)
    p.add_argument("--log-bucket", required=True)
    p.add_argument("--dry-run", default="false")
    p.add_argument("--parallel", type=int, default=20)
    p.add_argument("--drain", type=int, default=1, help="Seconds to wait for ALB drain; 0 to skip")
    args = p.parse_args()

    dry = str(args.dry_run).lower() in ("1", "true", "yes")
    env_allow = [e.strip() for e in args.env_allow.split(",") if e.strip()]

    ec2 = boto3.client("ec2", region_name=args.region)
    elbv2 = boto3.client("elbv2", region_name=args.region)
    s3 = boto3.client("s3", region_name=args.region)

    ids = list_instances(ec2, args.tag_key, args.tag_value, env_allow)
    report = {"region": args.region, "count": len(ids), "instances": ids, "dry_run": dry, "env_allow": env_allow, "ts": int(time.time())}

    s3.put_object(
        Bucket=args.log_bucket,
        Key=f"ec2-stop/{args.region}/{report['ts']}.json",
        Body=json.dumps(report).encode(),
        ContentType="application/json",
    )

    if dry or not ids:
        print(json.dumps(report)); return

    def worker(instance_id):
        try:
            tgs = tg_arns_for_instance(ec2, instance_id)
            if tgs:
                deregister_all(elbv2, instance_id, tgs)
                if args.drain > 0:
                    drain_wait(elbv2, instance_id, tgs, timeout=args.drain)
            stop_batch(ec2, [instance_id])
            return {"id": instance_id, "stopped": True}
        except Exception as e:
            return {"id": instance_id, "error": str(e)}

    with concurrent.futures.ThreadPoolExecutor(max_workers=args.parallel) as ex:
        results = list(ex.map(worker, ids))

    print(json.dumps({"summary": report, "results": results}))


if __name__ == "__main__":
    import time
    main()

