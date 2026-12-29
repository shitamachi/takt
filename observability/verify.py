"""Check every dashboard against three raw /metrics captures and promtool."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from urllib.parse import urlencode
from urllib.request import urlopen

root = Path(__file__).parent
names = {}
if len(sys.argv) != 4:
    sys.exit("usage: verify.py 1.prom 2.prom 3.prom")
for path in sys.argv[1:]:
    text = Path(path).read_text()
    assert text.endswith("# EOF\n") and "takt_build_info{" in text, path
    for name, labels in re.findall(r"^(takt_\w+)(?:\{([^}]*)\})? ", text, re.M):
        names.setdefault(name, []).append(dict(re.findall(r'(\w+)="([^"]*)"', labels)))

rules = []
referenced = set()
dashboards = list((root / "grafana").glob("*.json"))
assert len(dashboards) == 3
for path in dashboards:
    d = json.loads(path.read_text())
    assert d["schemaVersion"] >= 39 and d["panels"] and d["uid"]
    for var in d["templating"]["list"]:
        if var["type"] == "query":
            assert var["query"].startswith("label_values(takt_build_info")
            assert "takt_build_info" in names
    for panel in d["panels"]:
        for target in panel["targets"]:
            expr = target["expr"].replace("$job", "takt").replace("$instance", ".*")
            selectors = re.findall(r"\b(takt_\w+)(?:\{([^}]+)\})?", expr)
            assert selectors and "$" not in expr, expr
            keys = {"job", "instance", "namespace"}
            for name, filters in selectors:
                assert name in names, (path, name)
                referenced.add(name)
                keys.update(k for row in names[name] for k in row)
                for key, op, value in re.findall(r'(\w+)(=~|=|!=)"([^"]*)"', filters):
                    if key in ("job", "instance"):
                        continue  # Prometheus attaches target labels.
                    assert any(key in row and (
                        re.fullmatch(value, row[key]) if op == "=~" else
                        (row[key] == value) == (op == "=")
                    ) for row in names[name]), (name, key, value)
            for labels in re.findall(r"\b(?:by|on)\s*\(([\w, ]+)\)", expr):
                assert set(re.findall(r"\w+", labels)) <= keys, (expr, labels)
            assert set(re.findall(r"{{(\w+)}}", target["legendFormat"])) <= keys
            rules.append({"record": "panel_" + str(len(rules)), "expr": expr})
            if base := os.getenv("PROM_URL"):
                url = base.rstrip("/") + "/api/v1/query?" + urlencode({"query": expr})
                with urlopen(url, timeout=5) as response:
                    result = json.load(response)
                assert result["status"] == "success" and not result.get("warnings"), expr
with tempfile.TemporaryDirectory() as tmp:
    check = Path(tmp) / "panels.yaml"
    check.write_text(json.dumps({"groups": [{"name": "panels", "rules": rules}]}))
    subprocess.run(["promtool", "check", "rules", check], check=True)
for file in (root / "prometheus").glob("*-rules.yaml"):
    for name in re.findall(r"\btakt_\w+", file.read_text()):
        assert name in names, (file, name)
print(f"{len(dashboards)} dashboards, {len(rules)} targets, {len(referenced)} panel metrics verified")
