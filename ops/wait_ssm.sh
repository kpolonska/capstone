#!/usr/bin/env bash
set -euo pipefail

COMMAND_ID="$1"
INSTANCE_ID="$2"
TIMEOUT="${3:-1800}"

DEADLINE=$((SECONDS + TIMEOUT))

show_logs() {
    aws ssm get-command-invocation \
        --command-id "$COMMAND_ID" \
        --instance-id "$INSTANCE_ID" \
        --query '{Status:Status,Details:StatusDetails,Output:StandardOutputContent,Errors:StandardErrorContent}' \
        --output json || true
}

while (( SECONDS < DEADLINE )); do
    STATUS=$(aws ssm get-command-invocation \
        --command-id "$COMMAND_ID" \
        --instance-id "$INSTANCE_ID" \
        --query Status \
        --output text 2>/dev/null) || STATUS="NotAvailable"

    echo "SSM command status: $STATUS"

    case "$STATUS" in
        Success)
            show_logs
            exit 0
            ;;
        Failed|Cancelled|TimedOut|Cancelling)
            show_logs
            exit 1
            ;;
    esac

    sleep 10
done

echo "SSM command exceeded ${TIMEOUT}s waiting deadline"
show_logs
exit 1
