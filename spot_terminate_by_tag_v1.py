#!/usr/bin/env python3
# spot_terminate_by_tag.py
# Purpose: Terminate one-time Spot EC2 instances selected by tags. Optional ALB drain. CI-friendly.
"""
python3 spot_terminate_by_tag.py \
  --tag-key Schedule --tag-value Offhours \
  --env-allow dev,staging \
  --region us-west-2 \
  --log-bucket example-audit-bucket \
  --dry-run false

"""

import argparse, json, time, concurrent.futures
import boto3, botocore

def write_audit(s3, bucket, prefix, report):
    if not bucket:
        print(json.dumps(report)); return
    key = f"{prefix}/{report['region']}/{report['ts']}.json"
    try:
        s3.put_object(Bucket=bucket, Key=key,
                      Body=json.dumps(report).encode(),
                      ContentType="application/json")
    except botocore.exceptions.ClientError as e:
        print(json.dumps({"audit_s3":"failed","error":str(e),"report":report}))

def tg_arns_for_instance(ec2, instance_id):
    # Convention: TargetGroupArn=arn1,arn2 tag on instance. Optional.
    tags = ec2.describe_tags(Filters=[{"Name":"resource-id","Values":[instance_id]}]).get("Tags",[])
    for t in tags:
        if t["Key"] == "TargetGroupArn" and t["Value"]:
            return [x for x in t["Value"].split(",") if x]
    return []

def deregister_all(elbv2, instance_id, tgs):
    for tg in tgs:
        elbv2.deregister_targets(TargetGroupArn=tg, Targets=[{"Id": instance_id}])

def drain_wait(elbv2, instance_id, tgs, timeout):
    end = time.time() + timeout
    while time.time() < end:
        active = False
        for tg in tgs:
            th = elbv2.describe_target_health(TargetGroupArn=tg, Targets=[{"Id": instance_id}])
            for d in th.get("TargetHealthDescriptions", []):
                s = d["TargetHealth"]["State"]
                if s in ("healthy","initial","draining"):
                    active = True
        if not active: return True
        time.sleep(5)
    return False

def spot_kind_for_instance(ec2, inst):
    if inst.get("InstanceLifecycle") != "spot":
        return "none", None
    sir_id = inst.get("SpotInstanceRequestId")
    if not sir_id:
        # Try fleet tag if present
        tags = {t["Key"]: t["Value"] for t in inst.get("Tags",[])}
        sir_id = tags.get("aws:ec2spot:fleet-request-id")
        if not sir_id:
            return "unknown", None
    r = ec2.describe_spot_instance_requests(SpotInstanceRequestIds=[sir_id])
    t = r["SpotInstanceRequests"][0]["Type"]  # "one-time" or "persistent"
    return t, sir_id

def list_candidates(ec2, tag_key, tag_val, env_allow):
    filters = [
        {"Name": f"tag:{tag_key}", "Values": [tag_val]},
        {"Name": "instance-state-name", "Values": ["running"]},
    ]
    if env_allow:
        filters.append({"Name":"tag:Env","Values": env_allow})

    insts = []
    paginator = ec2.get_paginator("describe_instances")
    for page in paginator.paginate(Filters=filters):
        for r in page.get("Reservations", []):
            for i in r.get("Instances", []):
                tags = {t["Key"].lower(): str(t["Value"]).lower() for t in i.get("Tags", [])}
                if tags.get("keepalive") in ("true","yes","1"):
                    continue
                insts.append(i)
    return insts

def main():
    ap = argparse.ArgumentParser(description="Terminate one-time Spot instances by tag, with optional ALB drain.")
    ap.add_argument("--tag-key", required=True)                    # e.g., Schedule
    ap.add_argument("--tag-value", required=True)                  # e.g., Offhours
    ap.add_argument("--env-allow", default="")                     # e.g., dev,staging
    ap.add_argument("--region", required=True)
    ap.add_argument("--log-bucket", default="")                    # empty = stdout only
    ap.add_argument("--log-prefix", default="spot-terminate")
    ap.add_argument("--parallel", type=int, default=20)
    ap.add_argument("--drain", type=int, default=60, help="Seconds to wait for ALB drain per instance")
    ap.add_argument("--include-persistent", action="store_true", help="Also stop persistent Spot (not default)")
    ap.add_argument("--include-ondemand", action="store_true", help="Also stop On-Demand (not default)")
    ap.add_argument("--dry-run", default="true")
    args = ap.parse_args()

    dry = str(args.dry_run).lower() in ("1","true","yes")
    env_allow = [e.strip() for e in args.env_allow.split(",") if e.strip()]

    ec2 = boto3.client("ec2", region_name=args.region)
    elbv2 = boto3.client("elbv2", region_name=args.region)
    s3 = boto3.client("s3", region_name=args.region)

    insts = list_candidates(ec2, args.tag_key, args.tag_value, env_allow)
    ids = [i["InstanceId"] for i in insts]
    report = {"region": args.region, "ts": int(time.time()), "dry_run": dry,
              "env_allow": env_allow, "count": len(ids), "instances": ids}
    write_audit(s3, args.log_bucket, args.log_prefix, report)
    if dry or not insts:
        print(json.dumps(report)); return

    def worker(inst):
        iid = inst["InstanceId"]
        try:
            kind, _ = spot_kind_for_instance(ec2, inst)
            if kind == "one-time":
                tgs = tg_arns_for_instance(ec2, iid)
                if tgs:
                    deregister_all(elbv2, iid, tgs)
                    if args.drain > 0: drain_wait(elbv2, iid, tgs, timeout=args.drain)
                ec2.terminate_instances(InstanceIds=[iid])
                return {"id": iid, "terminated": "spot_one_time"}
            elif kind == "persistent" and args.include-persistent:
                ec2.stop_instances(InstanceIds=[iid])
                return {"id": iid, "stopped": "spot_persistent"}
            elif kind == "none" and args.include_ondemand:
                ec2.stop_instances(InstanceIds=[iid])
                return {"id": iid, "stopped": "ondemand"}
            else:
                return {"id": iid, "skipped": f"spot_{kind}"}
        except Exception as e:
            return {"id": iid, "error": str(e)}

    with concurrent.futures.ThreadPoolExecutor(max_workers=args.parallel) as ex:
        results = list(ex.map(worker, insts))

    print(json.dumps({"summary": report, "results": results}))

if __name__ == "__main__":
    main()

