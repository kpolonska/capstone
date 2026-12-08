"""Persistent cluster metadata stored in S3."""

import json

from botocore.exceptions import ClientError


class MetadataStore:
    def __init__(self, client, bucket, name):
        self.client = client
        self.bucket = bucket
        self.key = f"metadata/{name}.json"
        self.etag = None

    def load(self):
        try:
            response = self.client.get_object(
                Bucket=self.bucket,
                Key=self.key,
            )

        except ClientError as exc:
            code = exc.response["Error"]["Code"]

            if code in ("NoSuchKey", "404"):
                self.etag = None
                return None

            raise

        with response["Body"] as body:
            data = json.loads(body.read())

        if not isinstance(data, dict):
            raise RuntimeError("Invalid cluster metadata")

        self.etag = response["ETag"]

        return data

    def save(self, data):
        arguments = {
            "Bucket": self.bucket,
            "Key": self.key,
            "Body": json.dumps(
                data,
                sort_keys=True,
            ).encode("utf-8"),
            "ContentType": "application/json",
        }

        if self.etag is None:
            arguments["IfNoneMatch"] = "*"
        else:
            arguments["IfMatch"] = self.etag

        response = self.client.put_object(**arguments)

        self.etag = response["ETag"]