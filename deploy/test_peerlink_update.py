#!/usr/bin/env python3
"""peerlink-update.py 단위 테스트: attestation 검증과 자산 교체 거부.

네트워크·gh 없이 모의로 돌린다. 자산 교체 시뮬레이션은 공격자가
릴리즈 tarball과 .sha256을 함께 바꿔 체크섬은 일치하지만
attestation이 없는/다른 자산인 경우를 재현한다.
"""
import hashlib
import importlib.util
import io
import subprocess
import tarfile
import tempfile
from pathlib import Path

BASE = Path(__file__).resolve().parent


def load_updater(app_dir):
    spec = importlib.util.spec_from_file_location(
        "peerlink_update", BASE / "peerlink-update.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    mod.APP_DIR = Path(app_dir)
    return mod


class FakeRunner:
    """subprocess.run 대역. calls에 명령을 기록한다."""

    def __init__(self, returncode=0, stderr="", exc=None):
        self.returncode = returncode
        self.stderr = stderr
        self.exc = exc
        self.calls = []

    def __call__(self, cmd, **kw):
        self.calls.append(cmd)
        if self.exc is not None:
            raise self.exc
        return subprocess.CompletedProcess(
            cmd, self.returncode, stdout="", stderr=self.stderr)


def make_tarball(tag, peerlink_py=b"# fake peerlink\n"):
    """peerlink-<tag>/{peerlink.py,VERSION} tar.gz 바이트."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        for name, data in ((f"peerlink-{tag}/peerlink.py", peerlink_py),
                           (f"peerlink-{tag}/VERSION",
                            (tag.lstrip("v") + "\n").encode())):
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tf.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def fake_http(tar_bytes):
    sha = hashlib.sha256(tar_bytes).hexdigest()
    calls = []

    def http_get(url, timeout=5):
        calls.append(url)
        if url.endswith(".sha256"):
            return f"{sha}  peerlink.tar.gz\n".encode()
        return tar_bytes

    return http_get, calls


def expect_raises(fn, needle):
    try:
        fn()
    except RuntimeError as e:
        assert needle in str(e), f"{needle!r} not in {e}"
        return
    raise AssertionError(f"RuntimeError({needle})가 발생하지 않음")


def test_verify_command_and_modes():
    with tempfile.TemporaryDirectory() as td:
        up = load_updater(td)
        tar = Path(td) / "peerlink-v9.9.9.tar.gz"
        tar.write_bytes(b"x")

        # 기본값 required, 명령에 repo·서명 워크플로 고정
        assert up.ATTESTATION_MODE == "required", up.ATTESTATION_MODE
        ok = FakeRunner(returncode=0)
        assert up.verify_attestation(tar, runner=ok) is True
        cmd = ok.calls[0]
        assert cmd[:3] == ["gh", "attestation", "verify"], cmd
        assert cmd[cmd.index("--repo") + 1] == "srain0626/peerlink", cmd
        assert cmd[cmd.index("--signer-workflow") + 1] == \
            "srain0626/peerlink/.github/workflows/release.yml", cmd
        assert "--deny-self-hosted-runners" in cmd, cmd
        print("ok: verify 명령 구성 (repo·signer-workflow 고정)")

        # required: 검증 실패·gh 부재·시간 초과 모두 중단
        bad = FakeRunner(returncode=1, stderr="no attestations found")
        expect_raises(lambda: up.verify_attestation(tar, runner=bad),
                      "attestation 검증 실패")
        missing = FakeRunner(exc=FileNotFoundError("gh"))
        expect_raises(lambda: up.verify_attestation(tar, runner=missing),
                      "gh CLI를 찾을 수 없음")
        slow = FakeRunner(exc=subprocess.TimeoutExpired("gh", 60))
        expect_raises(lambda: up.verify_attestation(tar, runner=slow),
                      "시간 초과")
        print("ok: required 모드 실패·부재·시간초과 시 중단")

        # warn: 실패해도 진행하되 검증 통과로 치지 않음
        up.ATTESTATION_MODE = "warn"
        assert up.verify_attestation(tar, runner=bad) is False
        assert up.verify_attestation(tar, runner=missing) is False
        assert up.verify_attestation(tar, runner=ok) is True
        print("ok: warn 모드는 경고 후 진행, 표식 자격 없음")

        # off: gh를 아예 부르지 않음
        up.ATTESTATION_MODE = "off"
        never = FakeRunner(exc=AssertionError("호출되면 안 됨"))
        assert up.verify_attestation(tar, runner=never) is False
        assert never.calls == []
        print("ok: off 모드는 검증 생략")

        # 오타 모드는 조용히 꺼지지 않고 중단
        up.ATTESTATION_MODE = "requird"
        expect_raises(lambda: up.verify_attestation(tar, runner=ok),
                      "값 오류")
        print("ok: 알 수 없는 모드 값은 중단 (fail-closed)")


def test_asset_swap_rejected():
    """체크섬까지 맞춰 교체한 자산도 attestation 실패면 배치 거부."""
    with tempfile.TemporaryDirectory() as td:
        up = load_updater(td)
        tag = "v9.9.9"
        evil = make_tarball(tag, peerlink_py=b"# attacker code\n")
        up.http_get, _ = fake_http(evil)  # sha256도 공격자 자산 기준 일치
        up.subprocess_run_backup = up.subprocess.run
        try:
            up.subprocess.run = FakeRunner(
                returncode=1, stderr="verification failed")
            expect_raises(
                lambda: up.download_and_stage(
                    tag, "https://example.invalid/x.tar.gz",
                    "https://example.invalid/x.tar.gz.sha256"),
                "attestation 검증 실패")
        finally:
            up.subprocess.run = up.subprocess_run_backup
        dest = Path(td) / "versions" / tag
        assert not dest.exists(), "교체 자산이 배치됨"
        leftovers = list((Path(td) / "versions").glob(".*.tmp")) \
            if (Path(td) / "versions").exists() else []
        assert leftovers == [], leftovers
        print("ok: 자산 교체(체크섬 일치)도 attestation 실패 시 거부·미배치")


def test_stage_success_marker_and_reuse():
    with tempfile.TemporaryDirectory() as td:
        up = load_updater(td)
        tag = "v9.9.9"
        up.http_get, calls = fake_http(make_tarball(tag))
        backup = up.subprocess.run
        try:
            up.subprocess.run = FakeRunner(returncode=0)
            dest = up.download_and_stage(
                tag, "https://example.invalid/x.tar.gz",
                "https://example.invalid/x.tar.gz.sha256")
        finally:
            up.subprocess.run = backup
        assert (dest / "peerlink.py").exists()
        marker = dest / up.ATTESTED_MARKER
        assert marker.exists(), "검증 표식 없음"
        assert "signer=srain0626/peerlink/.github/workflows/release.yml" \
            in marker.read_text()
        print("ok: 검증 통과 시 배치 + 표식 기록")

        # 표식 있으면 재다운로드 없이 재사용
        n = len(calls)
        again = up.download_and_stage(
            tag, "https://example.invalid/x.tar.gz",
            "https://example.invalid/x.tar.gz.sha256")
        assert again == dest and len(calls) == n, calls
        print("ok: 표식 있는 기존 디렉토리 재사용")

        # 표식 제거(검증 도입 전 배치분 흉내) -> required에서는
        # 재사용하지 않고 다시 받아 검증한다
        marker.unlink()
        try:
            up.subprocess.run = FakeRunner(
                returncode=1, stderr="no attestations found")
            expect_raises(
                lambda: up.download_and_stage(
                    tag, "https://example.invalid/x.tar.gz",
                    "https://example.invalid/x.tar.gz.sha256"),
                "attestation 검증 실패")
        finally:
            up.subprocess.run = backup
        assert len(calls) > n, "재다운로드가 일어나지 않음"
        print("ok: 표식 없는 기존 디렉토리는 재검증 없이는 재사용 안 함")


def test_warn_mode_stages_without_marker():
    with tempfile.TemporaryDirectory() as td:
        up = load_updater(td)
        up.ATTESTATION_MODE = "warn"
        tag = "v9.9.9"
        up.http_get, _ = fake_http(make_tarball(tag))
        backup = up.subprocess.run
        try:
            up.subprocess.run = FakeRunner(returncode=1, stderr="nope")
            dest = up.download_and_stage(
                tag, "https://example.invalid/x.tar.gz",
                "https://example.invalid/x.tar.gz.sha256")
        finally:
            up.subprocess.run = backup
        assert (dest / "peerlink.py").exists()
        assert not (dest / up.ATTESTED_MARKER).exists(), \
            "검증 안 된 배치에 표식이 붙음"
        print("ok: warn 모드 배치는 표식 없음 (required 전환 시 재검증)")


if __name__ == "__main__":
    test_verify_command_and_modes()
    test_asset_swap_rejected()
    test_stage_success_marker_and_reuse()
    test_warn_mode_stages_without_marker()
    print("ALL UPDATE TESTS PASSED")
