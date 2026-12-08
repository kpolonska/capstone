import json
import uuid
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError


class InfrastructureLock:
    def __init__(self, bucket, owner, key="locks/kv-app.json"):
        self.s3 = boto3.client("s3", region_name="us-east-1")
        self.bucket = bucket
        self.key = key
        self.owner = owner
        self.token = str(uuid.uuid4())
        self.etag = None

    def acquire(self):
        if self.etag is not None:
            raise RuntimeError("Lock already acquired")

        body = json.dumps({
            "owner": self.owner,
            "token": self.token,
            "created_at": datetime.now(timezone.utc).isoformat()
        }).encode("utf-8")

        try:
            response = self.s3.put_object(
                Bucket=self.bucket,
                Key=self.key,
                Body=body,
                ContentType="application/json",
                IfNoneMatch="*"
            )
            self.etag = response["ETag"]
            return True

        except ClientError as exc:
            if exc.response["ResponseMetadata"]["HTTPStatusCode"] in (409, 412):
                return False
            raise

    def release(self):
        if self.etag is None:
            raise RuntimeError("Lock not acquired")

        self.s3.delete_object(
            Bucket=self.bucket,
            Key=self.key,
            IfMatch=self.etag
        )

        self.etag = None