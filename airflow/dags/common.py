"""Shared pieces of the crypto DAGs (not a DAG itself).

Airflow runs on the laptop, but no task runs here: each one starts a one-off ECS task on AWS
(Fargate) from the project's image, with its own command, waits for it and shows its logs.
The AWS names come from Terraform, through airflow/aws.env:

    terraform -chdir=infra/terraform/platform output -raw airflow_env > airflow/aws.env
"""

import os
from datetime import timedelta

from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator

REGION = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
LAKE_BUCKET = os.environ.get("LAKE_BUCKET", "")
CLUSTER = os.environ.get("ECS_CLUSTER", "crypto")
TASK_DEFINITION = os.environ.get("ECS_BATCH_TASK_DEFINITION", "crypto-batch")  # newest revision is used
SUBNETS = [s for s in os.environ.get("ECS_SUBNETS", "").split(",") if s]
SECURITY_GROUP = os.environ.get("ECS_SECURITY_GROUP", "")
LOG_GROUP = os.environ.get("ECS_LOG_GROUP", "/ecs/crypto")

DEFAULT_ARGS = {
    "owner": "crypto",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def ecs_task(task_id: str, module: str, *args: str, **kwargs) -> EcsRunTaskOperator:
    """Run `python -m <module> <args>` on AWS as a one-off ECS task. Args may use Jinja templates."""
    return EcsRunTaskOperator(
        task_id=task_id,
        cluster=CLUSTER,
        task_definition=TASK_DEFINITION,
        launch_type="FARGATE",
        overrides={"containerOverrides": [{"name": "app", "command": ["python", "-m", module, *args]}]},
        network_configuration={"awsvpcConfiguration": {
            "subnets": SUBNETS,
            "securityGroups": [SECURITY_GROUP],
            "assignPublicIp": "ENABLED",  # no NAT gateway: the public IP is the way out to the internet
        }},
        # Streams the task's CloudWatch logs into the Airflow task log.
        awslogs_group=LOG_GROUP,
        awslogs_region=REGION,
        awslogs_stream_prefix="batch/app",
        **kwargs,
    )
