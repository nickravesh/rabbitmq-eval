#!/usr/bin/env bash
# Data freeze (§8 Phase 6): checksum manifest of a raw tree (committed) + tar.gz archive (not committed).
#   scripts/archive_raw.sh results/raw          -> results/raw_manifest.json, results/archive/raw-<utc>.tar.gz
#   scripts/archive_raw.sh results/pilot/raw    -> results/pilot/raw_manifest.json, results/archive/pilot-raw-<utc>.tar.gz
set -euo pipefail
cd "$(dirname "$0")/.."
RAW="${1:-results/raw}"
[[ -d "$RAW" ]] || { echo "no such raw tree: $RAW" >&2; exit 2; }
PARENT=$(dirname "$RAW")
TAG=$( [[ "$RAW" == results/raw ]] && echo raw || echo "$(basename "$PARENT")-raw" )
STAMP=$(date -u +%Y%m%dT%H%M%SZ)
mkdir -p results/archive
ARCHIVE="results/archive/${TAG}-${STAMP}.tar.gz"
tar -czf "$ARCHIVE" -C "$PARENT" "$(basename "$RAW")"
python3 - "$RAW" "$ARCHIVE" "$PARENT/raw_manifest.json" <<'PY'
import hashlib, json, os, sys, datetime, subprocess
raw, archive, out = sys.argv[1:4]
def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()
files = []
for root, _, names in os.walk(raw):
    for n in sorted(names):
        p = os.path.join(root, n)
        files.append({"path": os.path.relpath(p, raw), "bytes": os.path.getsize(p), "sha256": sha(p)})
files.sort(key=lambda f: f["path"])
runs = sorted({os.path.dirname(f["path"]) for f in files if f["path"].endswith("run_complete.json")})
commit = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
json.dump({"raw": raw, "created_utc": datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
           "git_commit": commit, "archive": archive, "archive_sha256": sha(archive),
           "archive_bytes": os.path.getsize(archive), "n_runs": len(runs), "n_files": len(files),
           "runs": runs, "files": files}, open(out, "w"), indent=1)
print(f"{out}: {len(runs)} runs, {len(files)} files; {archive} ({os.path.getsize(archive)/1e6:.1f} MB)")
PY
