# AWS Academy session recovery

Credential expiration does not necessarily delete infrastructure.

## 1. Restore access

Start a new Learner Lab session and replace the credentials
in the local AWS credentials file.

```powershell
aws sts get-caller-identity
aws ec2 describe-instances --region us-east-1 --output table
```

Refresh GitHub Secrets before the next deployment.

## 2. Retrieve the current coordinator address

Do not rely on the CloudFormation public IP output after
an EC2 stop/start cycle.

```powershell
$COORD = aws ec2 describe-instances --region us-east-1 --filters "Name=tag:Name,Values=kv-coordinator" "Name=instance-state-name,Values=running" --query "Reservations[0].Instances[0].PublicIpAddress" --output text

$env:KV_COORDINATOR_URL = "http://${COORD}:8080"

curl.exe "$env:KV_COORDINATOR_URL/health"
```

## 3. Restore replica registration

If the coordinator reports no registered shards:

```powershell
$Outputs = aws cloudformation describe-stacks --stack-name kv-app --region us-east-1 --query "Stacks[0].Outputs" --output json | ConvertFrom-Json

$Stack = @{}

foreach ($Output in $Outputs) {
    $Stack[$Output.OutputKey] = $Output.OutputValue
}

$Replicas = @(
    @{id="a"; replica_id="a-leader"; role="leader"; ip=$Stack["ShardAPrivateIp"]},
    @{id="a"; replica_id="a-follower1"; role="follower"; ip=$Stack["ShardAFollower1PrivateIp"]},
    @{id="a"; replica_id="a-follower2"; role="follower"; ip=$Stack["ShardAFollower2PrivateIp"]},
    @{id="b"; replica_id="b-leader"; role="leader"; ip=$Stack["ShardBPrivateIp"]},
    @{id="b"; replica_id="b-follower1"; role="follower"; ip=$Stack["ShardBFollower1PrivateIp"]},
    @{id="b"; replica_id="b-follower2"; role="follower"; ip=$Stack["ShardBFollower2PrivateIp"]}
)

foreach ($Replica in $Replicas) {
    $Body = @{
        id = $Replica.id
        replica_id = $Replica.replica_id
        role = $Replica.role
        url = "http://$($Replica.ip):8081"
    } | ConvertTo-Json -Compress

    Invoke-RestMethod `
        -Uri "$env:KV_COORDINATOR_URL/shards" `
        -Method Post `
        -ContentType "application/json" `
        -Body $Body `
        -TimeoutSec 10 `
        -ErrorAction Stop
}

curl.exe "$env:KV_COORDINATOR_URL/health"
```

This assumes the existing shard instances retained their private IPs.

Recreate required table names using PUT /tables/{table}.
This restores coordinator metadata without clearing shard records.

## 4. Restore Grafana access

```powershell
$MONITOR = aws cloudformation describe-stacks --stack-name kv-monitoring --region us-east-1 --query "Stacks[0].Outputs[?OutputKey=='MonitoringInstanceId'].OutputValue" --output text

aws ssm start-session --target $MONITOR --document-name AWS-StartPortForwardingSession --parameters portNumber=3000,localPortNumber=3000 --region us-east-1
```

Open http://localhost:3000.

## 5. Verify recovery

- Two logical shards and six registered replicas.
- Seven available application nodes.
- Six ready replicas.
- Successful REST and MCP operations.

Avoid redeployment when only credentials or coordinator
registration metadata need restoration.
