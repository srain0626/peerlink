#!/usr/bin/env python3
"""peerlink 부팅 reconciler.

systemctl enable 상태에 기대지 않고 <app-dir>/state.json을 진실로 삼아,
부팅 시 활성 슬롯 하나만 기동한다. 두 슬롯이 모두 enabled여도 비활성
슬롯과 구 peerlink.service를 내리고, 모두 disabled여도 활성 슬롯을
띄운다.

상태:  <app-dir>/state.json {"version": "v0.1.0", "slot": "a"}
"""
import json
import os
import subprocess
import sys
from pathlib import Path

HOME = Path.home()
APP_DIR = Path(os.environ.get("PEERLINK_APP_DIR", HOME / "peerlink-app"))
SLOTS = ("a", "b")
# peerlink.py SLOT_ADMIN_PORTS·peerlink-update.py와 일치해야 한다.
SLOT_ADMIN_PORTS = {
    "a": int(os.environ.get("PEERLINK_ADMIN_PORT_A", "18767")),
    "b": int(os.environ.get("PEERLINK_ADMIN_PORT_B", "18768")),
}
LEGACY_UNIT = "peerlink.service"


def log(msg):
    print(f"peerlink-reconcile: {msg}", flush=True)


def systemctl(*args):
    return subprocess.run(["systemctl", "--user", *args],
                          capture_output=True, text=True)


def read_state(app_dir=APP_DIR):
    try:
        data = json.loads((app_dir / "state.json").read_text())
        return data if isinstance(data, dict) else {}
    except (OSError, json.JSONDecodeError):
        return {}


def _slot_env_version_dir(app_dir, slot):
    try:
        for line in (app_dir / f"slot-{slot}.env").read_text().splitlines():
            if line.startswith("PEERLINK_VERSION_DIR="):
                return Path(line.split("=", 1)[1].strip())
    except OSError:
        pass
    return None


def choose_slot(app_dir=APP_DIR, state=None):
    """활성 슬롯 결정. state.json이 깨졌으면 current 심링크가 가리키는
    버전 디렉토리를 쓰는 슬롯, 그것도 없으면 버전 디렉토리가 실재하는
    첫 슬롯, 최후에는 a로 폴백한다."""
    state = read_state(app_dir) if state is None else state
    slot = state.get("slot")
    if slot in SLOTS:
        return slot
    current = app_dir / "current"
    try:
        target = current.resolve() if current.exists() else None
    except OSError:
        target = None
    if target is not None:
        for candidate in SLOTS:
            version_dir = _slot_env_version_dir(app_dir, candidate)
            if version_dir is not None and version_dir.resolve() == target:
                return candidate
    for candidate in SLOTS:
        version_dir = _slot_env_version_dir(app_dir, candidate)
        if version_dir is not None and (version_dir / "peerlink.py").exists():
            return candidate
    return "a"


def sync_slot_env(app_dir, slot, version):
    """state의 버전 디렉토리가 실재하면 슬롯 env를 그쪽으로 맞춘다.
    디렉토리가 없으면 기존 env를 건드리지 않는다(기동 실패 방지)."""
    if not version:
        return
    version_dir = app_dir / "versions" / version
    if not (version_dir / "peerlink.py").exists():
        log(f"경고: 버전 디렉토리 없음 {version_dir}, 기존 slot env 유지")
        return
    (app_dir / f"slot-{slot}.env").write_text(
        f"PEERLINK_VERSION_DIR={version_dir}\n"
        f"PEERLINK_SLOT={slot}\n"
        f"PEERLINK_ADMIN_PORT={SLOT_ADMIN_PORTS[slot]}\n")


def reconcile(app_dir=APP_DIR, run=systemctl):
    state = read_state(app_dir)
    active = choose_slot(app_dir, state)
    inactive = "b" if active == "a" else "a"
    log(f"활성 슬롯 {active} (version={state.get('version')}), "
        f"비활성 {inactive}·레거시 정리")
    sync_slot_env(app_dir, active, state.get("version"))
    # 레거시와 비활성 슬롯은 실행 중이면 내리고, enable 심링크도
    # 지워 다음 부팅에 다시 끼어들지 않게 한다. 유닛이 없으면
    # systemctl이 실패하지만 그건 이미 원하는 상태다.
    for unit in (LEGACY_UNIT, f"peerlink-{inactive}.service"):
        run("stop", unit)
        run("disable", unit)
    run("start", "peerlink.socket")
    r = run("start", f"peerlink-{active}.service")
    if r.returncode != 0:
        log(f"활성 슬롯 {active} 기동 실패: {(r.stderr or '').strip()}")
        return 1
    log(f"활성 슬롯 {active} 기동 완료")
    return 0


def main():
    return reconcile()


if __name__ == "__main__":
    sys.exit(main())
