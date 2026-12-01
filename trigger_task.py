#!/usr/bin/env python3
"""
Trigger an ECS task for virtualzarr-gen from your local machine.

Usage:
    python trigger_task.py --collection OSTIA-UKMO-L4-GLOB-REP-v2.0 --stage sit
    python trigger_task.py --collection MUR25-JPL-L4-GLOB-v04.2 --stage sit --start-date 2020-01-01 --end-date 2023-01-01
"""

import argparse
import sys

import boto3


STAGES = {
    "sit": {
        "staging_bucket": "simon-vds-staging",
        "ssm_edl_username": "generate-edl-username",
        "ssm_edl_password": "generate-edl-password",
    },
    "uat": {
        "staging_bucket": "simon-vds-staging",
        "ssm_edl_username": "generate-edl-username",
        "ssm_edl_password": "generate-edl-password",
    },
    "ops": {
        "staging_bucket": "",
        "ssm_edl_username": "generate-edl-username",
        "ssm_edl_password": "generate-edl-password",
    },
}

RESOURCE_PREFIX = "service-virtualzarr-gen"


def prewarm_capacity(stage):
    """Start the EC2 instance now instead of waiting for managed scaling.

    ECS managed scaling only adds an instance ~2 minutes after a task is
    submitted (its alarm delay). Setting the group's desired capacity to 1 first
    lets the instance boot while the task waits, saving that time. The Terraform
    group ignores desired_capacity, so a deploy won't undo this. Best-effort: on
    any error the task still starts, via managed scaling, just later.
    """
    asg_name = f"{RESOURCE_PREFIX}-{stage}-app-asg"
    try:
        autoscaling = boto3.client("autoscaling", region_name="us-west-2")
        groups = autoscaling.describe_auto_scaling_groups(AutoScalingGroupNames=[asg_name])
        if not groups["AutoScalingGroups"]:
            print(f"Pre-warm skipped: group {asg_name} not found")
            return
        group = groups["AutoScalingGroups"][0]
        if group["DesiredCapacity"] >= 1:
            print(f"Pre-warm: {asg_name} already has desired capacity {group['DesiredCapacity']}")
            return
        if group["MaxSize"] < 1:
            print(f"Pre-warm skipped: {asg_name} max size is {group['MaxSize']}")
            return
        autoscaling.set_desired_capacity(
            AutoScalingGroupName=asg_name, DesiredCapacity=1, HonorCooldown=False
        )
        print(f"Pre-warm: started an instance in {asg_name} (desired capacity 0 -> 1)")
    except Exception as exc:  # noqa: BLE001 - never block the task on this
        print(f"Pre-warm skipped ({exc}); managed scaling will add the instance", file=sys.stderr)


def run_task(args):
    stage_config = STAGES[args.stage]
    cluster = f"{RESOURCE_PREFIX}-{args.stage}-cluster"
    task_definition = f"{RESOURCE_PREFIX}-{args.stage}-app-task"

    env_overrides = [
        {"name": "COLLECTION", "value": args.collection},
        {"name": "LOADABLE_VARS", "value": args.loadable_vars},
        #{"name": "STAGING_BUCKET", "value": stage_config["staging_bucket"]},
        {"name": "SSM_EDL_USERNAME", "value": stage_config["ssm_edl_username"]},
        {"name": "SSM_EDL_PASSWORD", "value": stage_config["ssm_edl_password"]},
        {"name": "START_DATE", "value": args.start_date or ""},
        {"name": "END_DATE", "value": args.end_date or ""},
        {"name": "CPU_COUNT", "value": str(args.cpu_count)},
        {"name": "MEMORY_LIMIT", "value": args.memory_limit},
        {"name": "BATCH_SIZE", "value": str(args.batch_size)},
    ]

    if args.output_bucket:
        # Otherwise the task definition's per-stage default bucket is used.
        env_overrides.append({"name": "OUTPUT_BUCKET", "value": args.output_bucket})

    ecs = boto3.client("ecs", region_name="us-west-2")
    ec2 = boto3.client("ec2", region_name="us-west-2")

    vpcs = ec2.describe_vpcs(Filters=[{"Name": "tag:Name", "Values": ["Application VPC"]}])
    if not vpcs["Vpcs"]:
        print("ERROR: Could not find Application VPC", file=sys.stderr)
        sys.exit(1)
    vpc_id = vpcs["Vpcs"][0]["VpcId"]

    subnets = ec2.describe_subnets(
        Filters=[
            {"Name": "vpc-id", "Values": [vpc_id]},
            {"Name": "tag:Name", "Values": ["Private application*"]},
        ]
    )
    subnet_ids = [s["SubnetId"] for s in subnets["Subnets"]]

    sgs = ec2.describe_security_groups(
        Filters=[
            {"Name": "vpc-id", "Values": [vpc_id]},
            {"Name": "group-name", "Values": ["default"]},
        ]
    )
    sg_ids = [sg["GroupId"] for sg in sgs["SecurityGroups"]]

    print(f"Cluster:         {cluster}")
    print(f"Task definition: {task_definition}")
    print(f"Collection:      {args.collection}")
    print(f"Stage:           {args.stage}")
    print(f"Output bucket:   {args.output_bucket or '(stage default)'}")
    print()

    if not args.no_prewarm:
        prewarm_capacity(args.stage)

    response = ecs.run_task(
        cluster=cluster,
        taskDefinition=task_definition,
        count=1,
        networkConfiguration={
            "awsvpcConfiguration": {
                "subnets": subnet_ids,
                "securityGroups": sg_ids,
                "assignPublicIp": "DISABLED",
            }
        },
        overrides={
            "containerOverrides": [
                {
                    "name": "cloud-optimization-generation",
                    "environment": env_overrides,
                }
            ]
        },
        capacityProviderStrategy=[
            {
                "capacityProvider": f"{RESOURCE_PREFIX}-{args.stage}-ecs-capacity-provider",
                "weight": 100,
                "base": 1,
            }
        ],
    )

    failures = response.get("failures", [])
    if failures:
        print("Task failed to launch:")
        for f in failures:
            print(f"  {f.get('reason', 'unknown')}: {f.get('detail', '')}")
        sys.exit(1)

    task_arn = response["tasks"][0]["taskArn"]
    task_id = task_arn.split("/")[-1]
    print(f"Task launched: {task_id}")
    print(f"Task ARN:      {task_arn}")


def main():
    parser = argparse.ArgumentParser(
        description="Trigger virtualzarr-gen ECS task",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    parser.add_argument("--collection", required=True, help="Earthdata collection short name")
    parser.add_argument("--stage", required=True, choices=["sit", "uat", "ops"], help="Deployment stage")
    parser.add_argument("--output-bucket", default=None, help="Custom output bucket (default: the stage's Cumulus public bucket)")
    parser.add_argument("--loadable-vars", default="latitude,longitude,time", help="Comma-separated coordinate vars")
    parser.add_argument("--start-date", default=None, help="Start date (e.g., 2022-01-01)")
    parser.add_argument("--end-date", default=None, help="End date (e.g., 2025-01-01)")
    parser.add_argument("--cpu-count", type=int, default=96, help="Number of Dask workers")
    parser.add_argument("--memory-limit", default="6GB", help="Memory limit per worker")
    parser.add_argument("--batch-size", type=int, default=960, help="Batch size")
    parser.add_argument("--no-prewarm", action="store_true",
                        help="Don't start the EC2 instance before submitting the task (wait for managed scaling instead)")

    args = parser.parse_args()
    run_task(args)


if __name__ == "__main__":
    main()
