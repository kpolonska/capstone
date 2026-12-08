"""Execute infrastructure scaling and shard migration."""

import ipaddress
import json
import logging
import os
import time
import urllib.error
import urllib.request
import uuid

from pathlib import Path

import boto3

from infra_lock import InfrastructureLock


class ScalingExecutor:
    STACK = "kv-app"
    REGION = "us-east-1"

    TARGETS_FILE = Path(
        "/etc/prometheus/targets/kv.json"
    )

    SHARD_RESOURCES = {
        "a": [
            ("ShardA", "a-leader", "leader"),
            ("ShardAFollower1", "a-follower1", "follower"),
            ("ShardAFollower2", "a-follower2", "follower"),
        ],
        "b": [
            ("ShardB", "b-leader", "leader"),
            ("ShardBFollower1", "b-follower1", "follower"),
            ("ShardBFollower2", "b-follower2", "follower"),
        ],
    }

    def __init__(self, code_bucket):
        self.code_bucket = code_bucket

        self.cf = boto3.client(
            "cloudformation",
            region_name=self.REGION,
        )

        self.ec2 = boto3.client(
            "ec2",
            region_name=self.REGION,
        )

        self.coordinator = None

    def _stack(self):
        return self.cf.describe_stacks(
            StackName=self.STACK,
        )["Stacks"][0]

    def _parameters(self):
        return {
            parameter["ParameterKey"]:
                parameter["ParameterValue"]
            for parameter in self._stack()["Parameters"]
        }

    def _instance_ip(self, logical_id):
        resource = self.cf.describe_stack_resource(
            StackName=self.STACK,
            LogicalResourceId=logical_id,
        )["StackResourceDetail"]

        instance_id = resource["PhysicalResourceId"]

        response = self.ec2.describe_instances(
            InstanceIds=[instance_id],
        )

        instance = response["Reservations"][0]["Instances"][0]

        if instance["State"]["Name"] != "running":
            raise RuntimeError(
                f"{logical_id} is not running"
            )

        return str(
            ipaddress.IPv4Address(
                instance["PrivateIpAddress"]
            )
        )

    def _request(self, path, payload=None, timeout=10):
        if self.coordinator is None:
            self.coordinator = self._instance_ip(
                "Coordinator"
            )

        body = (
            json.dumps(payload).encode("utf-8")
            if payload is not None
            else None
        )

        request = urllib.request.Request(
            f"http://{self.coordinator}:8082{path}",
            data=body,
            headers={
                "Content-Type": "application/json"
            },
            method="POST" if body is not None else "GET",
        )

        try:
            with urllib.request.urlopen(
                request,
                timeout=timeout,
            ) as response:
                return json.load(response)

        except urllib.error.HTTPError as exc:
            with exc:
                details = exc.read().decode(
                    "utf-8", errors="replace"
                )

            raise RuntimeError(
                f"{path}: HTTP {exc.code}: {details}"
            ) from exc

    def health(self):
        self.coordinator = self._instance_ip(
            "Coordinator"
        )

        return self._request("/health")

    def _validate_health(self, expected):
        health = self.health()

        if health["shards"] != expected:
            raise RuntimeError(
                f"Unexpected active topology: {health['shards']}"
            )

        if health.get("metadata_recovery_required"):
            raise RuntimeError(
                "Coordinator metadata requires recovery"
            )

        migration = health["migration"]

        if (
            migration["recovery_required"]
            or migration["worker_running"]
            or migration["state"] not in (
                "idle",
                "completed",
            )
        ):
            raise RuntimeError(
                "Migration controller is unavailable"
            )

        for shard in expected:
            if health["replicas"].get(shard) != 3:
                raise RuntimeError(
                    f"Shard {shard} is not fully registered"
                )

            epoch = health["write_epochs"].get(shard)

            if type(epoch) is not int or epoch < 1:
                raise RuntimeError(
                    f"Shard {shard} has an invalid epoch"
                )

        return health

    def _validate_capacity(self):
        response = self.ec2.describe_instances(
            Filters=[
                {
                    "Name": "instance-state-name",
                    "Values": ["pending", "running"],
                }
            ],
        )

        count = sum(
            len(reservation["Instances"])
            for reservation in response["Reservations"]
        )

        if count + 3 > 9:
            raise RuntimeError(
                f"EC2 quota would be exceeded: {count} + 3"
            )

    def _update_infrastructure(self, enable_b):
        desired = "true" if enable_b else "false"

        current = self._parameters()

        if current.get("EnableShardB") == desired:
            return

        parameters = [
            (
                {
                    "ParameterKey": key,
                    "ParameterValue": desired,
                }
                if key == "EnableShardB"
                else {
                    "ParameterKey": key,
                    "UsePreviousValue": True,
                }
            )
            for key in current
        ]

        name = f"scaling-{uuid.uuid4().hex}"

        response = self.cf.create_change_set(
            StackName=self.STACK,
            ChangeSetName=name,
            ChangeSetType="UPDATE",
            UsePreviousTemplate=True,
            Parameters=parameters,
            Capabilities=["CAPABILITY_NAMED_IAM"],
        )

        change_set = response["Id"]

        self.cf.get_waiter(
            "change_set_create_complete"
        ).wait(
            ChangeSetName=change_set,
            StackName=self.STACK,
        )

        description = self.cf.describe_change_set(
            ChangeSetName=change_set,
            StackName=self.STACK,
        )

        allowed = {
            resource
            for resource, _, _
            in self.SHARD_RESOURCES["b"]
        }

        expected_action = (
            "Add" if enable_b else "Remove"
        )

        actual = set()

        for change in description["Changes"]:
            resource = change["ResourceChange"]

            logical_id = resource["LogicalResourceId"]
            action = resource["Action"]

            if (
                logical_id not in allowed
                or action != expected_action
            ):
                raise RuntimeError(
                    "Unsafe CloudFormation change: "
                    f"{logical_id} {action}"
                )

            actual.add(logical_id)

        if actual != allowed:
            raise RuntimeError(
                "Change set does not contain exactly "
                "the three shard B replicas"
            )

        self.cf.execute_change_set(
            ChangeSetName=change_set,
            StackName=self.STACK,
        )

        self.cf.get_waiter(
            "stack_update_complete"
        ).wait(
            StackName=self.STACK,
            WaiterConfig={
                "Delay": 10,
                "MaxAttempts": 120,
            },
        )

        if self._parameters()["EnableShardB"] != desired:
            raise RuntimeError(
                "Infrastructure configuration mismatch"
            )

    def _register_shard(self, shard):
        for resource, replica_id, role in (
            self.SHARD_RESOURCES[shard]
        ):
            ip = self._instance_ip(resource)

            payload = {
                "id": shard,
                "replica_id": replica_id,
                "role": role,
                "url": f"http://{ip}:8081",
                "activate": False,
            }

            deadline = time.monotonic() + 600

            while True:
                try:
                    self._request("/shards", payload)
                    break

                except Exception:
                    if time.monotonic() >= deadline:
                        raise

                    time.sleep(5)

    def _update_targets(self, active):
        coordinator = self._instance_ip(
            "Coordinator"
        )

        targets = [
            {
                "targets": [f"{coordinator}:9100"],
                "labels": {
                    "instance": "coordinator",
                    "node": "coordinator",
                    "role": "coordinator",
                    "shard": "none",
                },
            }
        ]

        for shard in active:
            for resource, replica_id, role in (
                self.SHARD_RESOURCES[shard]
            ):
                ip = self._instance_ip(resource)

                targets.append({
                    "targets": [f"{ip}:9100"],
                    "labels": {
                        "instance": replica_id,
                        "node": replica_id,
                        "role": role,
                        "shard": shard,
                    },
                })

        temporary = self.TARGETS_FILE.with_suffix(
            ".tmp"
        )

        temporary.write_text(
            json.dumps(targets, indent=2),
            encoding="utf-8",
        )

        temporary.chmod(0o644)

        os.replace(
            temporary,
            self.TARGETS_FILE,
        )

    def _wait_ready(self, shards, timeout=600):
        from prometheus_client import PrometheusClient

        prometheus = PrometheusClient()

        deadline = time.monotonic() + timeout

        while time.monotonic() < deadline:
            ready = True

            try:
                for shard in shards:
                    up = prometheus.scalar(
                        'sum(up{job="kv",'
                        f'shard="{shard}"'
                        "})"
                    )

                    replicas = prometheus.scalar(
                        "sum(kv_replica_ready"
                        '{job="kv",'
                        f'shard="{shard}"'
                        "})"
                    )

                    if up != 3 or replicas != 3:
                        ready = False

                if ready:
                    return

            except Exception:
                logging.exception(
                    "Readiness query failed"
                )

            time.sleep(5)

        raise RuntimeError(
            f"Replica readiness timeout: {shards}"
        )

    def _migrate(self, target):
        result = self._request(
            "/migration",
            {"shards": target},
            timeout=900,
        )

        if (
            result["state"] != "completed"
            or result["recovery_required"]
        ):
            raise RuntimeError(
                f"Migration failed: {result}"
            )

        self._validate_health(target)

        logging.info(
            "Migration completed: %s",
            json.dumps(result),
        )

        return result

    def _scale_up(self):
        self._validate_health(["a"])

        if self._parameters()["EnableShardB"] != "false":
            raise RuntimeError(
                "Infrastructure and active ring disagree"
            )

        self._wait_ready(["a"])
        self._validate_capacity()

        self._update_infrastructure(True)

        self._update_targets(["a", "b"])
        self._register_shard("b")
        self._wait_ready(["a", "b"])

        result = self._migrate(["a", "b"])

        self._validate_health(["a", "b"])
        self._wait_ready(["a", "b"])

        return result

    def _scale_down(self):
        self._validate_health(["a", "b"])

        if self._parameters()["EnableShardB"] != "true":
            raise RuntimeError(
                "Infrastructure and active ring disagree"
            )

        self._wait_ready(["a", "b"])

        result = self._migrate(["a"])

        self._validate_health(["a"])
        self._wait_ready(["a"])

        self._update_infrastructure(False)
        self._update_targets(["a"])

        self._validate_health(["a"])
        self._wait_ready(["a"])

        return result

    def execute(self, action):
        if action not in ("scale_up", "scale_down"):
            raise ValueError("Unknown scaling action")

        lock = InfrastructureLock(
            bucket=self.code_bucket,
            owner=f"autoscaling-{action}",
        )

        if not lock.acquire():
            logging.info(
                "Infrastructure is locked; skipping scaling"
            )

            return None

        try:
            logging.info(
                "Starting scaling action: %s",
                action,
            )

            result = (
                self._scale_up()
                if action == "scale_up"
                else self._scale_down()
            )

            lock.release()

            logging.info(
                "Scaling completed: %s",
                action,
            )

            return result

        except Exception:
            logging.exception(
                "Scaling failed. Infrastructure lock retained. "
                "Manual recovery required. Lock ETag: %s",
                lock.etag,
            )

            raise