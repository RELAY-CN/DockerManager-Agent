#!/usr/bin/env python3
"""下载一个完整发布包，原子切换版本并保留配置与数据库。仅支持 Linux/systemd。"""
import argparse
import getpass
import hashlib
import os
from pathlib import Path, PurePosixPath
import platform
import re
import secrets
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
from urllib.parse import urlsplit, urlunsplit
from urllib.request import urlopen

PROJECT = "dockermanager-agent"
IS_MANAGER = PROJECT == "dockermanager"

def normalize_url(value, origin=False):
    """下载 URL 保留子路径，API 地址仅接受根 origin；省略协议时使用 HTTPS。"""
    value = value if "://" in value else "https://" + value
    url = urlsplit(value)
    if not url.hostname or url.username or url.password or "?" in value or "#" in value or any(c.isspace() for c in value):
        raise ValueError("URL 必须包含主机，不能包含认证、查询、片段或空白")
    if url.scheme != "https" and (origin or url.scheme != "http" or url.hostname not in ("localhost", "127.0.0.1", "::1")):
        raise ValueError("主控必须使用 HTTPS，只有本机测试下载允许 HTTP")
    if origin and url.path not in ("", "/"):
        raise ValueError("DockerManager API 地址必须是根地址，不支持路径前缀")
    _ = url.port
    return urlunsplit((url.scheme, url.netloc, url.path.rstrip("/"), "", ""))

def archive_url(base, version, arch):
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,79}", version):
        raise ValueError("版本号只能包含字母、数字、点、横线和下划线")
    if arch not in ("amd64", "arm64"):
        raise ValueError("仅支持 amd64 / arm64")
    return normalize_url(base) + "/" + PROJECT + "_" + version + "_linux_" + arch + ".tar.gz"

def unpack(archive, destination):
    """在写入前拒绝路径穿越、链接和特殊文件；只展开普通文件与目录。"""
    with tarfile.open(archive, "r:gz") as package:
        entries = package.getmembers()
        seen = set()
        for item in entries:
            name = PurePosixPath(item.name)
            if name.is_absolute() or ".." in name.parts or "\\" in item.name or not (item.isdir() or item.isfile()):
                raise ValueError("压缩包包含不安全路径或链接")
            if item.name in seen:
                raise ValueError("压缩包包含重复路径")
            seen.add(item.name)
        for item in entries:
            target = destination.joinpath(*PurePosixPath(item.name).parts)
            if item.isdir():
                target.mkdir(parents=True, exist_ok=True)
            else:
                target.parent.mkdir(parents=True, exist_ok=True)
                with package.extractfile(item) as source, target.open("wb") as output:
                    shutil.copyfileobj(source, output)
                target.chmod(0o755 if PurePosixPath(item.name).as_posix() == PROJECT else 0o644)
    required = [PROJECT, "VERSION", "MANIFEST.sha256", "deploy.py", PROJECT + ".service", "config.env.example", "README.md"]
    if IS_MANAGER:
        required += ["web/index.html"]
    for name in required:
        if not (destination / name).is_file():
            raise ValueError("压缩包缺少文件: " + name)
    expected = set()
    for line in (destination / "MANIFEST.sha256").read_text("utf-8").splitlines():
        digest, name = line.split("  ", 1)
        if not re.fullmatch(r"[0-9a-f]{64}", digest) or not name or name.startswith("/") or ".." in PurePosixPath(name).parts:
            raise ValueError("校验清单格式不合法")
        path = destination / name
        if not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest() != digest:
            raise ValueError("文件校验失败: " + name)
        expected.add(name)
    actual = {p.relative_to(destination).as_posix() for p in destination.rglob("*") if p.is_file() and p.name != "MANIFEST.sha256"}
    if actual != expected:
        raise ValueError("压缩包文件与校验清单不一致")

def check_credential(token):
    if not re.fullmatch(r"dm2_[0-9a-f]{32}_[0-9a-f]{64}", token):
        raise ValueError("请先在主控原节点换发 dm2 凭证，更新 DM_NODE_TOKEN")

def ensure_config(path, endpoint, token_file=None):
    """首次安装创建 0600 配置；升级原样保留，密钥不写入命令行或输出。"""
    if path.exists():
        if path.is_symlink() or not path.is_file() or path.stat().st_mode & 0o077:
            raise ValueError("已有配置必须是权限 0600 的普通文件")
        if not IS_MANAGER:
            # 在切换二进制之前拦下旧协议，保留已有配置供管理员原地更新。
            values = {}
            for line in path.read_text("utf-8").splitlines():
                key, sep, value = line.partition("=")
                if sep and key.strip() in ("DM_MANAGER_URL", "DM_NODE_TOKEN"):
                    values[key.strip()] = value.strip().strip("'\"")
            if not values.get("DM_MANAGER_URL", "").startswith("https://"):
                raise ValueError("请先把 DM_MANAGER_URL 更新为 HTTPS 主控根地址")
            normalize_url(values["DM_MANAGER_URL"], origin=True)
            check_credential(values.get("DM_NODE_TOKEN", ""))
        return False
    if not endpoint:
        raise ValueError("首次安装必须传入 " + ("--public-url" if IS_MANAGER else "--manager-url"))
    endpoint = normalize_url(endpoint, origin=True)
    if IS_MANAGER:
        values = {"DM_PUBLIC_URL": endpoint, "DM_LISTEN": "127.0.0.1:8080",
                  "DM_DB": "/var/lib/dockermanager/control.db", "DM_WEB_DIR": "/opt/dockermanager/current/web",
                  "DM_ADMIN_TOKEN": secrets.token_urlsafe(48), "DM_SERVICE_TOKEN": secrets.token_urlsafe(48)}
    else:
        token = Path(token_file).read_text("utf-8").strip() if token_file else getpass.getpass("节点凭证（隐藏输入）: ").strip()
        check_credential(token)
        values = {"DM_MANAGER_URL": endpoint, "DM_NODE_TOKEN": token,
                  "DM_DOCKER_SOCKET": "/var/run/docker.sock", "DM_LOCK_FILE": "/run/dockermanager-agent/agent.lock"}
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w", encoding="utf-8", newline="\n") as output:
        for key, value in values.items():
            output.write(key + "=" + value + "\n")
    return True

def run(*args):
    subprocess.run(args, check=True)

def switch_link(link, target):
    staged = link.with_name(".current-" + secrets.token_hex(6))
    staged.symlink_to(target)
    staged.replace(link)

def activate(current, release, service_path):
    """切换并验证服务；回滚中的停止失败不能阻断文件恢复。"""
    old = current.resolve() if current.is_symlink() else None
    old_service = service_path.read_bytes() if service_path.exists() else None
    if old_service is not None:
        run("systemctl", "stop", PROJECT)
    try:
        switch_link(current, release)
        shutil.copyfile(release / (PROJECT + ".service"), service_path)
        service_path.chmod(0o644)
        run("systemctl", "daemon-reload")
        run("systemctl", "enable", PROJECT)
        run("systemctl", "start", PROJECT)
        time.sleep(2)
        run("systemctl", "is-active", "--quiet", PROJECT)
    except Exception as failure:
        rollback_errors = []
        def restore(action):
            try:
                action()
            except (OSError, subprocess.SubprocessError) as error:
                rollback_errors.append(str(error))
        restore(lambda: run("systemctl", "stop", PROJECT))
        if old is None:
            restore(lambda: current.unlink(missing_ok=True))
        else:
            restore(lambda: switch_link(current, old))
        if old_service is None:
            restore(lambda: run("systemctl", "disable", PROJECT))
            restore(lambda: service_path.unlink(missing_ok=True))
        else:
            restore(lambda: service_path.write_bytes(old_service))
        restore(lambda: run("systemctl", "daemon-reload"))
        if old is not None and old_service is not None:
            restore(lambda: run("systemctl", "start", PROJECT))
        if rollback_errors:
            raise RuntimeError("激活失败: " + str(failure) + "；回滚异常: " + "; ".join(rollback_errors)) from failure
        raise

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--download-base-url", help="压缩包下载前缀，可含子路径")
    source.add_argument("--archive", type=Path, help="本地完整 tar.gz")
    parser.add_argument("--version", default="latest")
    parser.add_argument("--sha256", help="从可信发布渠道取得的压缩包 SHA256")
    parser.add_argument("--print-url", action="store_true", help="仅打印下载 URL，不安装")
    parser.add_argument("--public-url" if IS_MANAGER else "--manager-url", dest="endpoint")
    if not IS_MANAGER:
        parser.add_argument("--node-token-file", help="首次安装从受保护文件读取节点凭证；默认隐藏交互输入")
    args = parser.parse_args()
    arch = {"x86_64": "amd64", "AMD64": "amd64", "aarch64": "arm64", "arm64": "arm64"}.get(platform.machine())
    download = archive_url(args.download_base_url, args.version, arch) if args.download_base_url else None
    if args.print_url:
        if not download:
            parser.error("--print-url 需要 --download-base-url")
        print(download)
        return
    if platform.system() != "Linux" or os.geteuid() != 0:
        parser.error("安装需要 Linux root 权限")
    if arch is None:
        parser.error("不支持当前主机架构")
    if args.endpoint:
        normalize_url(args.endpoint, origin=True)
    # 同一主机只允许一个安装进程，避免并发升级切换同一服务。
    import fcntl
    with open("/run/" + PROJECT + "-deploy.lock", "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        install(args, arch, download)

def install(args, arch, download):
    root = Path("/opt") / PROJECT
    root.mkdir(parents=True, exist_ok=True)
    root.chmod(0o755)
    current = root / "current"
    if current.exists() and not current.is_symlink():
        raise ValueError("current 必须是本安装器管理的符号链接")
    service_path = Path("/etc/systemd/system") / (PROJECT + ".service")
    with tempfile.TemporaryDirectory(prefix=PROJECT + "-") as temporary:
        archive = Path(temporary) / "release.tar.gz"
        if download:
            with urlopen(download, timeout=60) as response, archive.open("wb") as output:
                normalize_url(response.url)
                shutil.copyfileobj(response, output)
        else:
            shutil.copyfile(args.archive, archive)
        if args.sha256 and hashlib.sha256(archive.read_bytes()).hexdigest() != args.sha256.lower():
            raise ValueError("压缩包 SHA256 不匹配")
        extracted = Path(temporary) / "release"
        extracted.mkdir()
        unpack(archive, extracted)
        # 先验证 ELF 类型和架构，避免停止可用旧服务后才发现下载错包。
        elf = (extracted / PROJECT).read_bytes()[:20]
        machine = {"amd64": 62, "arm64": 183}[arch]
        if elf[:5] != b"\x7fELF\x02" or int.from_bytes(elf[18:20], "little") != machine:
            raise ValueError("发布包架构不匹配")
        config = Path("/etc") / PROJECT / "config.env"
        created = ensure_config(config, args.endpoint, getattr(args, "node_token_file", None))
        if IS_MANAGER:
            import pwd
            try:
                pwd.getpwnam(PROJECT)
            except KeyError:
                run("useradd", "--system", "--home-dir", "/var/lib/" + PROJECT, "--shell", "/usr/sbin/nologin", PROJECT)
            run("install", "-d", "-m", "0700", "-o", PROJECT, "-g", PROJECT, "/var/lib/" + PROJECT)
        release = root / "releases" / (time.strftime("%Y%m%d%H%M%S") + "-" + secrets.token_hex(4))
        release.parent.mkdir(exist_ok=True)
        release.parent.chmod(0o755)
        shutil.copytree(extracted, release)
        # 发布文件均无密钥，目录权限必须允许独立服务账号穿过，不能继承 root 的 umask。
        for directory in [release, *(p for p in release.rglob("*") if p.is_dir())]:
            directory.chmod(0o755)
        activate(current, release, service_path)
    print("服务已启动。配置保存在 " + str(config) + ("（首次生成）" if created else "（已保留）"))
    print("请核对 /healthz 与反向代理。" if IS_MANAGER else "请在 DockerManager 确认节点已注册且心跳就绪。")

if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print("部署失败: " + str(error), file=sys.stderr)
        sys.exit(1)
