import argparse
import os
import sys
import time

from infra_lock import InfrastructureLock


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["acquire", "release"])
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--owner", required=True)
    parser.add_argument("--etag")
    parser.add_argument("--key", default="locks/kv-app.json")
    parser.add_argument("--timeout", type=int, default=900)
    args = parser.parse_args()

    lock = InfrastructureLock(args.bucket, args.owner, args.key)

    if args.action == "acquire":
        deadline = time.monotonic() + args.timeout

        while True:
            if lock.acquire():
                print("Infrastructure lock acquired")

                with open(os.environ["GITHUB_OUTPUT"], "a") as f:
                    f.write(f"etag={lock.etag}\n")

                return 0

            if time.monotonic() >= deadline:
                print("Timed out waiting for infrastructure lock")
                return 1

            print("Infrastructure locked. Retrying in 10 seconds...")
            time.sleep(10)

    if not args.etag:
        parser.error("--etag is required for release")

    lock.etag = args.etag
    lock.release()

    print("Infrastructure lock released")
    return 0


if __name__ == "__main__":
    sys.exit(main())