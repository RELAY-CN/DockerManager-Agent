#!/usr/bin/env bash
# 生成根目录平铺的完整发布包；构建产物留在 dist，不包含凭证或运行数据。
set -euo pipefail
project=dockermanager-agent
version="${1:-latest}"
arch="${2:-amd64}"
[[ "$version" =~ ^[A-Za-z0-9][A-Za-z0-9._-]{0,79}$ ]] || { echo "invalid version" >&2; exit 1; }
[[ "$arch" == amd64 || "$arch" == arm64 ]] || { echo "invalid architecture" >&2; exit 1; }
cd -- "$(dirname -- "$0")/.."
stage="$(mktemp -d)"
trap 'rm -rf -- "$stage"' EXIT
CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go build -trimpath -ldflags="-s -w" -o "$stage/$project" "./cmd/$project"

cp scripts/deploy.py deploy/config.env.example "deploy/$project.service" README.md "$stage/"
mkdir -p "$stage/docs/images"
cp docs/images/architecture.svg "$stage/docs/images/"
printf '%s\n' "$version" > "$stage/VERSION"
mkdir -p dist
archive="dist/${project}_${version}_linux_${arch}.tar.gz"
python3 - "$stage" "$archive" "$project" <<'PY'
import hashlib, pathlib, sys, tarfile
root = pathlib.Path(sys.argv[1])
files = sorted(p for p in root.rglob("*") if p.is_file())
(root / "MANIFEST.sha256").write_text("".join(hashlib.sha256(p.read_bytes()).hexdigest() + "  " + p.relative_to(root).as_posix() + "\n" for p in files), encoding="utf-8")
# Windows 交叉编译不保留 Unix 执行位，发布包显式写入 Linux 权限。
def linux_mode(member):
    member.mode = 0o755 if member.isdir() or member.name in ("./" + sys.argv[3], "./deploy.py") else 0o644
    return member
with tarfile.open(sys.argv[2], "w:gz") as archive:
    archive.add(root, arcname=".", filter=linux_mode)
PY
sha256sum "$archive" > "$archive.sha256"
