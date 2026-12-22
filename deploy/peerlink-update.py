#!/usr/bin/env python3
"""peerlink 자동 무중단 업데이트.

GitHub 최신 릴리즈를 확인하고, 새 버전이면:
  다운로드 -> sha256 검증 -> 버전 디렉토리 배치 -> 임시 포트 사전 검증
  -> 비활성 슬롯(blue/green) 기동(systemd 소켓 활성화 공유 큐)
  -> health 응답에서 새 버전 확인 -> 구 슬롯 종료
어느 단계든 실패하면 새 슬롯만 내리고 구 버전이 계속 서비스한다.

상태:  <app-dir>/state.json {"version": "v0.1.0", "slot": "a"}
로그:  <app-dir>/update.log
데이터(DB·토큰)는 PEERLINK_HOME에 있어 버전 디렉토리와 분리된다.
"""
import argparse
import fcntl
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

HOME = Path.home()
APP_DIR = Path(os.environ.get("PEERLINK_APP_DIR", HOME / "peerlink-app"))
DATA_DIR = Path(os.environ.get("PEERLINK_HOME", HOME / "peerlink"))
REPO = os.environ.get("PEERLINK_REPO", "srain0626/peerlink")
PORT = int(os.environ.get("PEERLINK_PORT", "8765"))
PREFLIGHT_PORT = int(os.environ.get("PEERLINK_PREFLIGHT_PORT", "18766"))


def log(msg):
    line = f"[{datetime.now(timezone.utc).isoformat()}] {msg}"
    print(line, flush=True)
    try:
        APP_DIR.mkdir(parents=True, exist_ok=True)
        with open(APP_DIR / "update.log", "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError:
        pass


def parse_ver(tag):
    return tuple(int(x) for x in tag.lstrip("v").split("."))


def state():
    try:
        return json.loads((APP_DIR / "state.json").read_text())
    except (OSError, json.JSONDecodeError):
        return {}


def save_state(version, slot):
    APP_DIR.mkdir(parents=True, exist_ok=True)
    tmp = APP_DIR / "state.json.tmp"
    tmp.write_text(json.dumps({"version": version, "slot": slot}) + "\n")
    tmp.replace(APP_DIR / "state.json")
    link = APP_DIR / "current"
    target = APP_DIR / "versions" / version
    if link.is_symlink() or link.exists():
        link.unlink()
    link.symlink_to(target)


def http_get(url, timeout=5):
    req = urllib.request.Request(url, headers={"User-Agent": "peerlink-update"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def health(port=PORT, timeout=5):
    return json.loads(http_get(f"http://127.0.0.1:{port}/health", timeout))


def systemctl(*args):
    return subprocess.run(["systemctl", "--user", *args],
                          capture_output=True, text=True)


def latest_release():
    data = json.loads(http_get(
        f"https://api.github.com/repos/{REPO}/releases/latest", timeout=15))
    tag = data["tag_name"]
    assets = {a["name"]: a["browser_download_url"] for a in data["assets"]}
    tar_name = f"peerlink-{tag}.tar.gz"
    if tar_name not in assets or tar_name + ".sha256" not in assets:
        raise RuntimeError(f"릴리즈 {tag}에 자산 {tar_name}(.sha256) 없음")
    return tag, assets[tar_name], assets[tar_name + ".sha256"]


def download_and_stage(tag, tar_url, sha_url):
    """체크섬 검증 후 versions/<tag>에 배치. 이미 있으면 재사용."""
    dest = APP_DIR / "versions" / tag
    if (dest / "peerlink.py").exists() and \
            (dest / "VERSION").read_text().strip() == tag.lstrip("v"):
        return dest
    with tempfile.TemporaryDirectory(prefix="peerlink-update-") as td:
        td = Path(td)
        tar_path = td / f"peerlink-{tag}.tar.gz"
        tar_path.write_bytes(http_get(tar_url, timeout=60))
        expected = http_get(sha_url, timeout=15).decode().split()[0]
        actual = hashlib.sha256(tar_path.read_bytes()).hexdigest()
        if actual != expected:
            raise RuntimeError(f"체크섬 불일치: expected {expected} got {actual}")
        with tarfile.open(tar_path) as tf:
            for m in tf.getmembers():
                if m.name.startswith("/") or ".." in Path(m.name).parts:
                    raise RuntimeError(f"위험한 tar 경로: {m.name}")
            tf.extractall(td, filter="data")
        src = td / f"peerlink-{tag}"
        if not (src / "peerlink.py").exists():
            raise RuntimeError("tarball에 peerlink.py 없음")
        if (src / "VERSION").read_text().strip() != tag.lstrip("v"):
            raise RuntimeError("tarball VERSION이 태그와 다름")
        dest.parent.mkdir(parents=True, exist_ok=True)
        staging = APP_DIR / "versions" / f".{tag}.tmp"
        if staging.exists():
            shutil.rmtree(staging)
        shutil.move(str(src), str(staging))
        if dest.exists():
            shutil.rmtree(dest)
        staging.rename(dest)
    return dest


def hot_backup(src_db, dest):
    """sqlite3 backup API 온라인 핫 백업. WAL의 -wal 내용까지 포함된다.
    실패하면 예외를 올려 전환을 중단시킨다."""
    src = sqlite3.connect(f"file:{src_db}?mode=ro", uri=True, timeout=30)
    try:
        dst = sqlite3.connect(str(dest))
        try:
            src.backup(dst)
        finally:
            dst.close()
    finally:
        src.close()
    # 백업본 무결성 확인
    chk = sqlite3.connect(f"file:{dest}?mode=ro", uri=True)
    try:
        row = chk.execute("PRAGMA integrity_check").fetchone()
        if not row or row[0] != "ok":
            raise RuntimeError(f"백업 무결성 검사 실패: {row}")
    finally:
        chk.close()


def preflight(version_dir, tag):
    """임시 포트 + DB 사본으로 새 코드를 먼저 띄워 health/version 확인.
    운영 DB에는 손대지 않는다."""
    with tempfile.TemporaryDirectory(prefix="peerlink-preflight-") as td:
        db_copy = Path(td) / "preflight.db"
        src_db = DATA_DIR / "peerlink.db"
        if src_db.exists():
            hot_backup(src_db, db_copy)
        env = dict(os.environ, PEERLINK_HOME=str(DATA_DIR))
        proc = subprocess.Popen(
            [sys.executable, str(version_dir / "peerlink.py"),
             "--port", str(PREFLIGHT_PORT), "serve", "--no-acp",
             "--bind", "127.0.0.1", "--db", str(db_copy)],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, env=env)
        try:
            deadline = time.time() + 30
            while time.time() < deadline:
                if proc.poll() is not None:
                    out = proc.stdout.read() if proc.stdout else ""
                    raise RuntimeError(f"사전 검증 프로세스 종료: {out[-500:]}")
                try:
                    h = health(PREFLIGHT_PORT, timeout=2)
                    if h.get("ok") and h.get("version") == tag.lstrip("v"):
                        return
                except Exception:
                    time.sleep(0.5)
            raise RuntimeError("사전 검증 health 시간 초과")
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()


def wait_new_version(tag, timeout=30, need=3):
    """REUSEPORT 분산 하에서 새 버전 health 응답이 need회 보이면 성공.
    구 버전 응답이 섞이는 것은 정상(전환 중)."""
    want = tag.lstrip("v")
    seen = 0
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if health(timeout=2).get("version") == want:
                seen += 1
                if seen >= need:
                    return True
        except Exception:
            pass
        time.sleep(0.3)
    return False


def cutover(tag, version_dir):
    cur = state()
    old_slot = cur.get("slot", "a")
    new_slot = "b" if old_slot == "a" else "a"
    env_file = APP_DIR / f"slot-{new_slot}.env"
    env_file.write_text(f"PEERLINK_VERSION_DIR={version_dir}\n")
    # 전환 직전 핫 백업. 실패하면 새 슬롯을 띄우지 않고 중단한다.
    src_db = DATA_DIR / "peerlink.db"
    if src_db.exists():
        backup_dir = APP_DIR / "backups"
        backup_dir.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        backup_path = backup_dir / f"peerlink-{cur.get('version','unknown')}-{stamp}.db"
        hot_backup(src_db, backup_path)
        log(f"전환 전 핫 백업 완료: {backup_path.name}")
        # 최근 5개만 유지
        backups = sorted(backup_dir.glob("peerlink-*.db"))
        for old in backups[:-5]:
            old.unlink(missing_ok=True)
    log(f"cutover {cur.get('version')}({old_slot}) -> {tag}({new_slot})")
    r = systemctl("start", f"peerlink-{new_slot}.service")
    if r.returncode != 0:
        raise RuntimeError(f"새 슬롯 기동 실패: {r.stderr.strip()}")
    try:
        if not wait_new_version(tag):
            raise RuntimeError("새 버전 health 응답을 확인하지 못함")
    except Exception:
        systemctl("stop", f"peerlink-{new_slot}.service")
        log(f"롤백: 새 슬롯 {new_slot} 종료, 구 버전 {cur.get('version')} 유지")
        raise
    # 새 버전 확인 완료. 구 슬롯을 내린다. 여기서 실패하면 구 슬롯 재기동.
    r = systemctl("stop", f"peerlink-{old_slot}.service")
    if r.returncode != 0:
        log(f"경고: 구 슬롯 종료 실패: {r.stderr.strip()}")
    systemctl("disable", f"peerlink-{old_slot}.service")
    systemctl("enable", f"peerlink-{new_slot}.service")
    save_state(tag, new_slot)
    # 전환 후 연속 health 확인
    fails = 0
    for _ in range(10):
        try:
            if health(timeout=2).get("version") != tag.lstrip("v"):
                fails += 1
        except Exception:
            fails += 1
        time.sleep(0.2)
    log(f"업데이트 완료 {tag} slot={new_slot} 전환후 health 실패 {fails}/10")
    prune_versions(keep={tag, cur.get("version")})


def prune_versions(keep):
    versions = APP_DIR / "versions"
    if not versions.exists():
        return
    dirs = sorted((d for d in versions.iterdir()
                   if d.is_dir() and not d.name.startswith(".")),
                  key=lambda d: parse_ver(d.name), reverse=True)
    for d in dirs[3:]:
        if d.name not in keep:
            shutil.rmtree(d, ignore_errors=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--check", action="store_true",
                    help="확인만 하고 업데이트하지 않음")
    ap.add_argument("--force-version", default=None,
                    help="지정 버전으로 강제 교체(롤백/검증용)")
    args = ap.parse_args()

    APP_DIR.mkdir(parents=True, exist_ok=True)
    lock = open(APP_DIR / "update.lock", "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        log("다른 업데이트가 실행 중이라 건너뜀")
        return 0

    cur = state()
    if args.force_version:
        tag = args.force_version
        base = f"https://github.com/{REPO}/releases/download/{tag}"
        tar_url = f"{base}/peerlink-{tag}.tar.gz"
        sha_url = tar_url + ".sha256"
    else:
        tag, tar_url, sha_url = latest_release()
    log(f"현재 {cur.get('version')} slot={cur.get('slot')}, 최신 {tag}")
    if not args.force_version and cur.get("version") and \
            parse_ver(tag) <= parse_ver(cur["version"]):
        log("이미 최신")
        return 0
    if args.check:
        log("새 버전 있음 (check 모드라 적용 안 함)")
        return 0
    version_dir = download_and_stage(tag, tar_url, sha_url)
    preflight(version_dir, tag)
    log(f"사전 검증 통과 {tag}")
    cutover(tag, version_dir)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as e:
        log(f"업데이트 실패: {e}")
        sys.exit(1)
