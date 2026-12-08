# ADR-017: Ops agent autonomy

## Decision

Separate the AI ops agent from the automatic scaling
controller.

The controller executes predefined scaling policies.
The agent analyzes metrics and alerts and recommends
operational actions with supporting reasoning.

## Authorization

The agent can:

- Read monitoring metrics and alerts.
- Analyze cluster health.
- Recommend scale-up, scale-down and rebalancing.
- Explain recommendations using observed metrics.

The agent cannot:

- Modify infrastructure.
- Execute scaling or migration.
- Change scaling thresholds.
- Access stored records.

## Alternatives

- Autonomous execution: risks incorrect infrastructure
  modifications.
- Human-approved execution: requires additional
  authorization and execution mechanisms.
- AI-controlled autoscaling: introduces unpredictable
  behavior and dependency on model availability.

## Consequences

- Autoscaling remains independent of AI availability.
- Incorrect recommendations cannot directly modify
  infrastructure.
- Recommendations require human review.
- No additional EC2 instances are required.

## Verification

- Verify recommendations under high latency, low load
  and uneven shard distribution.
- Verify that recommendations reference observed metrics.
- Verify that the agent cannot modify infrastructure.
