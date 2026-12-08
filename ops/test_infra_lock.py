import uuid

from infra_lock import InfrastructureLock

BUCKET = "kv-code-211125386643"
KEY = f"locks/test-python-{uuid.uuid4()}.json"

deployment = InfrastructureLock(BUCKET, "github-actions", KEY)
scaling = InfrastructureLock(BUCKET, "scaling-controller", KEY)

try:
    assert deployment.acquire() is True
    print("PASS: Deployment acquired lock")

    assert scaling.acquire() is False
    print("PASS: Scaling blocked during deployment")

    deployment.release()
    print("PASS: Deployment released lock")

    assert scaling.acquire() is True
    print("PASS: Scaling acquired lock")

    assert deployment.acquire() is False
    print("PASS: Deployment blocked during scaling")

    scaling.release()
    print("PASS: Scaling released lock")

finally:
    for lock in (deployment, scaling):
        if lock.etag is not None:
            lock.release()

print("ALL TESTS PASSED")