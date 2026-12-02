import base64
import json


class S3EventLog:
    def __init__(self, client, bucket, shard_id):
        self.client = client
        self.bucket = bucket
        self.prefix = f"shard-{shard_id}/"

    def object_key(self, version):
        return f"{self.prefix}{version:020d}.json"

    def append(self, version, op, key, value=None, timestamp=0):
        event = {
            "version": version,
            "op": op,
            "key": key,
            "timestamp": timestamp,
        }

        if value is not None:
            event["value"] = base64.b64encode(value).decode("ascii")

        self.client.put_object(
            Bucket=self.bucket,
            Key=self.object_key(version),
            Body=json.dumps(event).encode(),
            ContentType="application/json",
            IfNoneMatch="*",
        )

    def read_after(self, version, on_pending=None):
        paginator = self.client.get_paginator("list_objects_v2")

        pages = paginator.paginate(
            Bucket=self.bucket,
            Prefix=self.prefix,
            StartAfter=self.object_key(version),
        )

        expected = version + 1

        for page in pages:
            for obj in page.get("Contents", []):
                if on_pending is not None:
                    modified = obj.get("LastModified")
                    on_pending(
                        modified.timestamp()
                        if modified is not None
                        else None
                    )

                response = self.client.get_object(
                    Bucket=self.bucket,
                    Key=obj["Key"],
                )

                with response["Body"] as body:
                    event = json.loads(body.read())

                if event["version"] != expected:
                    raise RuntimeError(
                        f"Expected event {expected}, "
                        f"got {event['version']}"
                    )

                event.setdefault("timestamp", 0)

                if "value" in event:
                    event["value"] = base64.b64decode(
                        event["value"]
                    )

                yield event
                expected += 1
