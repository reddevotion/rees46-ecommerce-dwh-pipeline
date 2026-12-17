#!/usr/bin/env bash
set -euo pipefail
superset db upgrade
superset fab create-admin \
  --username "${SUPERSET_USER}" \
  --firstname Admin \
  --lastname User \
  --email admin@example.com \
  --password "${SUPERSET_PASSWORD}" || true
superset init
if [ -f /app/dashboard_export/metadata.yaml ]; then
  python - <<'PY'
import os, pathlib, zipfile, yaml
src = pathlib.Path("/app/dashboard_export")
dst = pathlib.Path("/tmp/dashboard_export.zip")
ch_user = os.environ["CLICKHOUSE_USER"]
ch_pass = os.environ["CLICKHOUSE_PASSWORD"]
with zipfile.ZipFile(dst, "w", zipfile.ZIP_DEFLATED) as zf:
    for item in sorted(src.rglob("*")):
        if not item.is_file():
            continue
        rel = item.relative_to(src)
        raw = item.read_bytes()
        if rel.parts[0] == "databases" and item.suffix in {".yaml", ".yml"}:
            cfg = yaml.safe_load(raw)
            uri = cfg.get("sqlalchemy_uri", "")
            if "clickhouse" in uri and "@" in uri:
                scheme, rest = uri.split("://", 1)
                _, host_part = rest.split("@", 1)
                cfg["sqlalchemy_uri"] = f"{scheme}://{ch_user}:{ch_pass}@{host_part}"
            raw = yaml.safe_dump(cfg, sort_keys=False).encode("utf-8")
        arcname = (pathlib.Path("dashboard_export") / rel).as_posix()
        info = zipfile.ZipInfo(arcname, date_time=(1980, 1, 1, 0, 0, 0))
        zf.writestr(info, raw)
PY
  superset import-dashboards -p /tmp/dashboard_export.zip -u "${SUPERSET_USER}"
  rm -f /tmp/dashboard_export.zip
fi