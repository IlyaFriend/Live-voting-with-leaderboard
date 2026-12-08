"""Per-container CPU/memory from cgroup v2 files, labelled by compose service.

Replaces cAdvisor, which can't read containers under Docker Desktop's containerd image store.
Metric names match cAdvisor so the dashboard works with either.
"""
import http.client
import json
import socket
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

CGROUP = "/sys/fs/cgroup/docker"


class DockerSocket(http.client.HTTPConnection):
    def __init__(self):
        super().__init__("docker")

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.connect("/var/run/docker.sock")


def containers():
    conn = DockerSocket()
    conn.request("GET", "/containers/json")
    return json.loads(conn.getresponse().read())


def read_stat(cid):
    with open(f"{CGROUP}/{cid}/cpu.stat") as f:
        stat = dict(line.split() for line in f)
    with open(f"{CGROUP}/{cid}/memory.current") as f:
        mem = int(f.read())
    return int(stat["usage_usec"]) / 1e6, int(stat.get("throttled_usec", 0)) / 1e6, mem


def render():
    lines = [
        "# TYPE container_cpu_usage_seconds_total counter",
        "# TYPE container_cpu_cfs_throttled_seconds_total counter",
        "# TYPE container_memory_usage_bytes gauge",
    ]
    for c in containers():
        service = c["Labels"].get("com.docker.compose.service")
        if not service:
            continue
        try:
            cpu, throttled, mem = read_stat(c["Id"])
        except FileNotFoundError:
            continue  # container exited between list and read
        labels = f'container_label_com_docker_compose_service="{service}",name="{c["Names"][0].lstrip("/")}"'
        lines += [
            f"container_cpu_usage_seconds_total{{{labels}}} {cpu}",
            f"container_cpu_cfs_throttled_seconds_total{{{labels}}} {throttled}",
            f"container_memory_usage_bytes{{{labels}}} {mem}",
        ]
    return "\n".join(lines) + "\n"


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        body = render().encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("", 8080), Handler).serve_forever()
