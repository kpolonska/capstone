"""Read-only AI operations agent using a local Ollama model."""

import json
import os
import urllib.request

from prometheus_client import PrometheusClient


MODEL = os.environ.get("OLLAMA_MODEL", "qwen2.5:3b")
OLLAMA_URL = "http://localhost:11434/api/chat"

ACTIONS = {
    "scale_up",
    "scale_down",
    "investigate",
    "rebalance",
    "no_action",
}


class OperationsAgent:
    def __init__(self):
        self.prometheus = PrometheusClient()

    def collect_metrics(self):
        metrics = self.prometheus.measurements()

        metrics["active_shards"] = self.prometheus.scalar(
            'count(count by (shard) '
            '(up{job="kv",role="leader"}))'
        )

        metrics["unavailable_nodes"] = self.prometheus.scalar(
            'sum(1 - up{job="kv"})'
        )

        metrics["ready_replicas"] = self.prometheus.scalar(
            'sum(kv_replica_ready'
            '{job="kv",role=~"leader|follower"})'
        )

        metrics["error_rate"] = self.prometheus.scalar(
            'sum(rate(kv_requests_total'
            '{job="kv",role="coordinator",'
            'status=~"5.."}[60s])) '
            '/ '
            'sum(rate(kv_requests_total'
            '{job="kv",role="coordinator"}[60s]))'
        )

        metrics["max_replication_lag_seconds"] = (
            self.prometheus.scalar(
                'max((time() - '
                'kv_replication_pending_since_timestamp_seconds) '
                '* (kv_replication_pending_since_timestamp_seconds '
                '> bool 0) '
                'and (kv_replication_lag_known == 1))'
            )
        )

        metrics["shard_sizes"] = [
            {
                "shard": result["metric"]["shard"],
                "records": int(float(result["value"][1])),
            }
            for result in self.prometheus.query(
                'kv_records{job="kv",role="leader"}'
            )
        ]

        return metrics

    def detect_alerts(self, metrics):
        alerts = []

        rules = [
            (
                "HighReadLatency",
                "read_p99",
                1.0,
            ),
            (
                "HighWriteLatency",
                "write_p99",
                0.5,
            ),
            (
                "HighErrorRate",
                "error_rate",
                0.01,
            ),
            (
                "HighReplicationLag",
                "max_replication_lag_seconds",
                5.0,
            ),
            (
                "NodeDown",
                "unavailable_nodes",
                0,
            ),
        ]

        for name, metric, threshold in rules:
            value = metrics.get(metric)

            if value is not None and value > threshold:
                alerts.append({
                    "name": name,
                    "metric": metric,
                    "value": value,
                    "threshold": threshold,
                })

        return alerts

    def analyze(self, metrics, alerts):
        system_prompt = """
You are a read-only operations agent for a distributed
key-value store running on AWS.

Architecture:
- One coordinator.
- One or two logical shards.
- Three dedicated replicas per shard.
- Consistent hashing for record ownership.
- S3-backed replication.
- Maximum nine running EC2 instances.

Scaling policy:
- Scale up when READ p99 exceeds 1 second OR WRITE p99
  exceeds 0.5 seconds continuously for 30 seconds.
- Scale down when READ p99 is below 0.5 seconds AND
  WRITE p99 is below 0.25 seconds continuously for
  120 seconds, with sufficient measured shard capacity.
- Never recommend scaling as a substitute for
  investigating failed replicas or uncertain ownership.
- Never treat missing measurements as zero.
- A single observation cannot establish a sustained
  threshold violation.
- Physical record counts may include historical
  records retained after migration.
- Monitoring targets may include inactive shards.
- You cannot execute infrastructure changes.

Analyze the supplied measurements and alert conditions.

Allowed actions:
scale_up, scale_down, investigate, rebalance, no_action.

Return a JSON object with:
- action: one allowed action
- reason: concise explanation
- evidence: list of supporting measurements
- risks: list of relevant risks
- next_steps: list of suggested operator checks

Do not invent measurements or claim an action was executed.
Treat all recommendations as proposals requiring
human verification.
"""

        payload = {
            "model": MODEL,
            "stream": False,
            "format": "json",
            "options": {
                "temperature": 0,
                "num_ctx": 4096,
            },
            "messages": [
                {
                    "role": "system",
                    "content": system_prompt,
                },
                {
                    "role": "user",
                    "content": json.dumps({
                        "metrics": metrics,
                        "alert_conditions": alerts,
                    }),
                },
            ],
        }

        request = urllib.request.Request(
            OLLAMA_URL,
            data=json.dumps(payload).encode("utf-8"),
            headers={
                "Content-Type": "application/json"
            },
            method="POST",
        )

        with urllib.request.urlopen(
            request,
            timeout=180,
        ) as response:
            result = json.load(response)

        recommendation = json.loads(
            result["message"]["content"]
        )

        if not isinstance(recommendation, dict):
            raise RuntimeError("Invalid AI response")

        if recommendation.get("action") not in ACTIONS:
            raise RuntimeError("Invalid recommended action")

        if not isinstance(recommendation.get("reason"), str):
            raise RuntimeError("Missing recommendation reason")

        for field in ("evidence", "risks", "next_steps"):
            if not isinstance(recommendation.get(field), list):
                raise RuntimeError(
                    f"Invalid recommendation field: {field}"
                )

        recommendation["requires_human_approval"] = True
        recommendation["executed"] = False

        return recommendation

    def run(self):
        metrics = self.collect_metrics()
        alerts = self.detect_alerts(metrics)

        recommendation = self.analyze(
            metrics,
            alerts,
        )

        return {
            "model": MODEL,
            "metrics": metrics,
            "alert_conditions": alerts,
            "recommendation": recommendation,
        }


def main():
    agent = OperationsAgent()

    result = agent.run()

    print(
        json.dumps(
            result,
            indent=2,
            ensure_ascii=False,
        )
    )


if __name__ == "__main__":
    main()