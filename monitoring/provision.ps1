$ErrorActionPreference = "Stop"

$ROOT = Split-Path -Parent $PSScriptRoot
$REGION = "us-east-1"

$MONITOR = aws cloudformation describe-stacks `
    --stack-name kv-monitoring `
    --query "Stacks[0].Outputs[?OutputKey=='MonitoringInstanceId'].OutputValue" `
    --region $REGION `
    --output text

if ($LASTEXITCODE -ne 0 -or $MONITOR -notmatch '^i-[a-f0-9]+$') {
    throw "Could not identify monitoring instance"
}

$DASHBOARD = Join-Path $ROOT "monitoring/dashboards/cluster-overview.json"
$ALERTS = Join-Path $ROOT "monitoring/alerting/kv-alerts.json"

$PROVIDER = @"
apiVersion: 1
providers:
  - name: kv-store
    orgId: 1
    folder: KV Store
    type: file
    disableDeletion: false
    updateIntervalSeconds: 10
    allowUiUpdates: false
    options:
      path: /var/lib/grafana/dashboards
"@

function Encode-Text($Text) {
    return [Convert]::ToBase64String(
        [System.Text.Encoding]::UTF8.GetBytes($Text)
    )
}

$DASHBOARD64 = Encode-Text (
    Get-Content $DASHBOARD -Raw |
    ConvertFrom-Json |
    ConvertTo-Json -Depth 100 -Compress
)

$ALERTS64 = Encode-Text (
    Get-Content $ALERTS -Raw |
    ConvertFrom-Json |
    ConvertTo-Json -Depth 100 -Compress
)

$PROVIDER64 = Encode-Text $PROVIDER

function Invoke-MonitoringCommand($Commands) {
    $TEMP = [System.IO.Path]::GetTempFileName()

    try {
        $JSON = @{ commands = $Commands } |
            ConvertTo-Json -Depth 10 -Compress

        [System.IO.File]::WriteAllText(
            $TEMP,
            $JSON,
            [System.Text.UTF8Encoding]::new($false)
        )

        $COMMAND_ID = aws ssm send-command `
            --instance-ids $MONITOR `
            --document-name AWS-RunShellScript `
            --parameters "file://$TEMP" `
            --region $REGION `
            --query "Command.CommandId" `
            --output text

        if ($LASTEXITCODE -ne 0) {
            throw "SSM command submission failed"
        }

        aws ssm wait command-executed `
            --command-id $COMMAND_ID `
            --instance-id $MONITOR `
            --region $REGION

        $RESULT = aws ssm get-command-invocation `
            --command-id $COMMAND_ID `
            --instance-id $MONITOR `
            --region $REGION |
            ConvertFrom-Json

        Write-Host $RESULT.StandardOutputContent

        if ($RESULT.Status -ne "Success") {
            throw $RESULT.StandardErrorContent
        }
    }
    finally {
        Remove-Item $TEMP -ErrorAction SilentlyContinue
    }
}

Invoke-MonitoringCommand @(
    "set -eu"
    "mkdir -p /var/lib/grafana/dashboards"
    "mkdir -p /etc/grafana/provisioning/dashboards"
    "echo '$DASHBOARD64' | base64 -d > /var/lib/grafana/dashboards/cluster-overview.json"
    "echo '$PROVIDER64' | base64 -d > /etc/grafana/provisioning/dashboards/kv-store.yaml"
    "chmod 644 /var/lib/grafana/dashboards/cluster-overview.json"
    "chmod 644 /etc/grafana/provisioning/dashboards/kv-store.yaml"
    "echo DASHBOARD_CONFIG_INSTALLED"
)

Invoke-MonitoringCommand @(
    "set -eu"
    "mkdir -p /etc/grafana/provisioning/alerting"
    "echo '$ALERTS64' | base64 -d > /etc/grafana/provisioning/alerting/kv-alerts.json"
    "chmod 644 /etc/grafana/provisioning/alerting/kv-alerts.json"
    "systemctl restart grafana-server"
    "systemctl is-active grafana-server prometheus"
    "echo MONITORING_PROVISIONED"
)
