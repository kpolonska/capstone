import json
import math
import urllib.parse
import urllib.request


class PrometheusClient:
    def __init__(self, url="http://localhost:9090"):
        self.url = url.rstrip("/")

    def query(self, expression):
        params = urllib.parse.urlencode({
            "query": expression
        })

        url = f"{self.url}/api/v1/query?{params}"

        with urllib.request.urlopen(url, timeout=5) as response:
            payload = json.load(response)

        if payload["status"] != "success":
            raise RuntimeError("Prometheus query failed")

        return payload["data"]["result"]

    def scalar(self, expression):
        results = self.query(expression)

        if len(results) != 1:
            return None

        value = float(results[0]["value"][1])

        return value if math.isfinite(value) else None

    def latency(self, operation):
        return self.scalar(
            "histogram_quantile(0.99, "
            "sum by (le) (rate("
            "kv_request_duration_seconds_bucket"
            '{job="kv",role="coordinator",'
            f'operation="{operation}"'
            "}[60s])))"
        )

    def throughput(self):
        return self.scalar(
            "sum(rate(kv_requests_total"
            '{job="kv",role="coordinator",'
            'operation=~"READ|WRITE|DELETE|EXISTS"}[60s]))'
        )

    def request_count(self, operation):
        return self.scalar(
            "sum(increase(kv_requests_total"
            '{job="kv",role="coordinator",'
            f'operation="{operation}"'
            "}[60s]))"
        )

    def measurements(self):
        read_count = self.request_count("READ")
        write_count = self.request_count("WRITE")

        return {
            "read_p99": (
                self.latency("READ")
                if read_count is not None and read_count >= 20
                else None
            ),
            "write_p99": (
                self.latency("WRITE")
                if write_count is not None and write_count >= 20
                else None
            ),
            "throughput": self.throughput(),
        }