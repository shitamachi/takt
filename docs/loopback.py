"""Start an isolated, throwaway three-voter cluster from the repository root."""
import argparse
from pathlib import Path
import subprocess
import tempfile
import time

parser = argparse.ArgumentParser()
parser.add_argument("--shards", type=int, default=16, choices=range(1, 129), metavar="N")
args = parser.parse_args()
binary = Path("target/release/taktd").resolve(strict=True)
members = ",\n".join(
    f'{{id={i},client_addr="127.0.0.1:{17230+i}",raft_addr="127.0.0.1:{17420+i}"}}'
    for i in range(1, 4)
)
with tempfile.TemporaryDirectory() as tmp:
    nodes = []
    try:
        for i in range(1, 4):
            directory = Path(tmp) / str(i)
            directory.mkdir()
            (directory / "node.toml").write_text(f"""
grpc_addr = "127.0.0.1:{17230+i}"
http_addr = "127.0.0.1:{17330+i}"
[cluster]
node_id = {i}
cluster_id = "local"
total_shards = {args.shards}
bootstrap_node = 1
listen = "127.0.0.1:{17420+i}"
members = [
{members}
]
[pools.shared]
concurrency = 8
per_second = 20
burst = 20
acquire_on_charge = true
""")
            nodes.append(subprocess.Popen([binary, "--config", "node.toml"], cwd=directory))
        while all(node.poll() is None for node in nodes):
            time.sleep(1)
        raise SystemExit("A voter exited")
    except KeyboardInterrupt:
        pass
    finally:
        for node in nodes:
            if node.poll() is None:
                node.terminate()
            node.wait(timeout=60)
