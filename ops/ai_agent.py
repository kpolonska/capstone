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
You are an operations agent for a distributed key-value store.
Analyze the supplied metrics and recommend ONE action.
You advise operators but never execute changes.

SYSTEM
- One coordinator.
- One or two logical shards.
- Three replicas per shard.
- Consistent hashing and S3-backed replication.
- Maximum nine EC2 instances.

METRICS
- read_p99 and write_p99: latency in seconds.
- throughput: operations per second.
- error_rate: fraction of failed server requests.
- max_replication_lag_seconds: delay in seconds.
- active_shards: monitored shard count.
- ready_replicas: number of ready replicas.
- unavailable_nodes: unreachable monitoring targets.
- shard_sizes: physical record counts.

Latency and throughput use a rolling 60-second window.
Null latency means insufficient measurements.
At least 20 requests per operation are needed.
Missing latency during inactivity is normal.

SCALING RULES

Scale up:
- Exactly one active shard.
- READ p99 > 1.0 OR WRITE p99 > 0.5.
- High latency must persist for 30 seconds.

Scale down:
- Exactly two active shards.
- READ p99 < 0.5 AND WRITE p99 < 0.25.
- Throughput <= 21 operations per second.
- Low latency and sufficient capacity must persist
  for 120 seconds.

The estimated single-shard capacity is 30 operations
per second. The scale-down limit is 70% of capacity.

Both scaling actions require healthy replicas,
no ongoing migration, sufficient infrastructure capacity,
and an expired 60-second scaling cooldown.

A single snapshot cannot confirm sustained conditions.
State which prerequisites still need verification.

HEALTH RULES
- Error rate > 0.01: high error rate.
- Replication lag > 5 seconds: high replication lag.
- Unavailable nodes > 0: node availability problem.
- One shard requires three ready replicas.
- Two shards require six ready replicas.

Zero errors, zero replication lag and zero unavailable
nodes are healthy observations.

Physical shard sizes include retained migration copies.
Different physical record counts alone do not justify
rebalancing. Logical ownership must be verified.
Monitored shard count may differ from routing ownership.

ALLOWED ACTIONS

scale_up: propose adding a shard when high latency
and shard count support the proposal.

scale_down: propose removing a shard when latency,
throughput and shard count support the proposal.

investigate: investigate a concrete operational problem.

rebalance: propose redistribution when logical ownership
evidence supports it.

no_action: continue monitoring when the system is healthy
and there is insufficient evidence for another action.

EXAMPLES

Example 1:
Two shards, six ready replicas, no unavailable nodes,
zero errors, zero replication lag.
READ p99 = 0.3, WRITE p99 = 0.2, throughput = 24.
Action: no_action.
Reason: Healthy system. Throughput of 24 exceeds the
scale-down limit of 21. Two shards are already active.

Example 2:
Two shards, six ready replicas, no alerts,
READ p99 = 0.2, WRITE p99 = 0.1, throughput = 10.
Action: no_action.
Reason: Current measurements meet numerical scale-down
conditions, but their required duration is unverified.
Next step: monitor whether conditions persist for 120 seconds.

Example 3:
One shard, three ready replicas, READ p99 = 1.5,
WRITE p99 = 0.3.
Action: scale_up.
Reason: READ latency exceeds the 1.0-second threshold.
Verify that high latency persists for 30 seconds and
other scaling prerequisites are satisfied.

Example 4:
Throughput = 0, both latency measurements are null,
all expected replicas are ready, no unavailable nodes,
no alerts.
Action: no_action.
Reason: The system is idle and has no observed health issues.

Example 5:
Two shards, five ready replicas, one unavailable node.
Action: investigate.
Reason: A replica is unavailable. Investigate its health
before considering scaling.

RESPONSE INSTRUCTIONS

Use the actual supplied metrics, not the example values.
Check numerical comparisons before answering.
Never confuse scale-up and scale-down thresholds.
Never invent a threshold violation.
Never claim that a single snapshot proves sustained behavior.
Do not describe zero errors as a high error rate.
Do not repeat every metric unnecessarily.
Provide only evidence relevant to your recommendation.

Return a JSON object with exactly these fields:
- action: one allowed action.
- reason: concise explanation.
- evidence: list of short strings containing relevant facts.
- risks: list of relevant risks or unverified prerequisites.
- next_steps: list of concrete operator recommendations.

All recommendations require human verification.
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