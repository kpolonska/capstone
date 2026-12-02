import io
import json
import unittest

import boto3
from botocore.stub import Stubber
from botocore.response import StreamingBody

from kvapp.event_log import S3EventLog


class EventLogTest(unittest.TestCase):
    def setUp(self):
        self.client = boto3.client(
            "s3",
            region_name="us-east-1",
            aws_access_key_id="test",
            aws_secret_access_key="test",
        )
        self.log = S3EventLog(self.client, "test-bucket", "a")

    def test_object_ordering(self):
        self.assertLess(
            self.log.object_key(9),
            self.log.object_key(10),
        )

    def test_append(self):
        event = {
            "version": 1,
            "op": "PUT",
            "key": "users/alice",
            "timestamp": 123456789,
            "value": "aGVsbG8=",
        }

        with Stubber(self.client) as stub:
            stub.add_response(
                "put_object",
                {},
                {
                    "Bucket": "test-bucket",
                    "Key": self.log.object_key(1),
                    "Body": json.dumps(event).encode(),
                    "ContentType": "application/json",
                    "IfNoneMatch": "*",
                },
            )

            self.log.append(
                1, "PUT", "users/alice", b"hello",
                timestamp=123456789,
            )
            stub.assert_no_pending_responses()

    def test_read_after(self):
        key = self.log.object_key(2)

        event = {
            "version": 2,
            "op": "PUT",
            "key": "users/alice",
            "value": "aGVsbG8=",
        }

        payload = json.dumps(event).encode()

        with Stubber(self.client) as stub:
            stub.add_response(
                "list_objects_v2",
                {
                    "Contents": [{"Key": key}],
                    "IsTruncated": False,
                },
                {
                    "Bucket": "test-bucket",
                    "Prefix": "shard-a/",
                    "StartAfter": self.log.object_key(1),
                },
            )

            stub.add_response(
                "get_object",
                {
                    "Body": StreamingBody(
                        io.BytesIO(payload), len(payload)
                    )
                },
                {
                    "Bucket": "test-bucket",
                    "Key": key,
                },
            )

            events = list(self.log.read_after(1))

            self.assertEqual(len(events), 1)
            self.assertEqual(events[0]["version"], 2)
            self.assertEqual(events[0]["timestamp"], 0)
            self.assertEqual(events[0]["value"], b"hello")
            stub.assert_no_pending_responses()


if __name__ == "__main__":
    unittest.main()