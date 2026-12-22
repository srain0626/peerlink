#!/usr/bin/env bash
# peerlink blue/green 자동 업데이트 설치.
# 기존 데이터 디렉토리(DB·토큰)는 그대로 두고, 코드만 버전 디렉토리로 분리한다.
set -euo pipefail

DATA_DIR="$HOME/peerlink"
APP_DIR="$HOME/peerlink-app"
PUBLIC_URL=""
VERSION=""
REPO="srain0626/peerlink"
SRC_DIR="$(cd "$(dirname "$0")/.." && pwd)"

while [ $# -gt 0 ]; do
  case "$1" in
    --data-dir) DATA_DIR="$2"; shift 2;;
    --app-dir) APP_DIR="$2"; shift 2;;
    --public-url) PUBLIC_URL="$2"; shift 2;;
    --version) VERSION="$2"; shift 2;;
    --repo) REPO="$2"; shift 2;;
    -h|--help)
      echo "사용법: install.sh [--data-dir DIR] [--app-dir DIR]"
      echo "                   [--public-url URL] [--version vX.Y.Z] [--repo owner/name]"
      echo "  --version 생략 시 현재 소스 디렉토리를 v\$(cat VERSION)으로 설치"
      exit 0;;
    *) echo "알 수 없는 인자: $1" >&2; exit 2;;
  esac
done

[ -n "$VERSION" ] || VERSION="v$(cat "$SRC_DIR/VERSION")"
mkdir -p "$APP_DIR/versions" "$DATA_DIR" "$HOME/.config/systemd/user"

# 버전 디렉토리 배치 (릴리즈 자산이 있으면 그걸, 없으면 현재 소스 복사)
DEST="$APP_DIR/versions/$VERSION"
if [ ! -f "$DEST/peerlink.py" ]; then
  TMP="$(mktemp -d)"
  if curl -fsSL -o "$TMP/pkg.tar.gz" \
       "https://github.com/$REPO/releases/download/$VERSION/peerlink-$VERSION.tar.gz" \
     && curl -fsSL -o "$TMP/pkg.tar.gz.sha256" \
       "https://github.com/$REPO/releases/download/$VERSION/peerlink-$VERSION.tar.gz.sha256"; then
    (cd "$TMP" && sed 's|peerlink-.*\.tar\.gz|pkg.tar.gz|' pkg.tar.gz.sha256 \
       | sha256sum -c -)
    tar -xzf "$TMP/pkg.tar.gz" -C "$TMP"
    mv "$TMP/peerlink-$VERSION" "$DEST"
  else
    echo "릴리즈 자산 없음, 현재 소스를 $VERSION 으로 설치"
    mkdir -p "$DEST"
    cp "$SRC_DIR"/peerlink.py "$SRC_DIR"/dashboard.html "$SRC_DIR"/CONNECT.md \
       "$SRC_DIR"/PROTOCOL.md "$SRC_DIR"/README.md "$SRC_DIR"/VERSION \
       "$SRC_DIR"/acp_adapter.py "$SRC_DIR"/qwen_bridge_pc.py \
       "$SRC_DIR"/mock_acp.py "$SRC_DIR"/notion_digest.py \
       "$SRC_DIR"/test_peerlink.py "$DEST/"
    cp -r "$SRC_DIR/deploy" "$DEST/"
  fi
  rm -rf "$TMP"
fi

# 공통 환경 (기존 파일이 있으면 보존)
if [ ! -f "$APP_DIR/peerlink.env" ]; then
  {
    echo "PEERLINK_HOME=$DATA_DIR"
    [ -n "$PUBLIC_URL" ] && echo "PEERLINK_PUBLIC_URL=$PUBLIC_URL"
    echo "PEERLINK_REPO=$REPO"
    echo "# 릴리즈 attestation 검증: required(기본, 실패 시 업데이트 중단)|warn|off"
    echo "#PEERLINK_ATTESTATION=required"
  } > "$APP_DIR/peerlink.env"
  chmod 600 "$APP_DIR/peerlink.env"
fi
echo "PEERLINK_VERSION_DIR=$DEST" > "$APP_DIR/slot-a.env"
echo "PEERLINK_VERSION_DIR=$DEST" > "$APP_DIR/slot-b.env"
cp "$SRC_DIR/deploy/peerlink-update.py" "$APP_DIR/peerlink-update.py"
chmod +x "$APP_DIR/peerlink-update.py"
cp "$SRC_DIR/deploy/peerlink-a.service" "$SRC_DIR/deploy/peerlink-b.service" \
   "$SRC_DIR/deploy/peerlink.socket" \
   "$SRC_DIR/deploy/peerlink-update.service" \
   "$SRC_DIR/deploy/peerlink-update.timer" \
   "$HOME/.config/systemd/user/"
# 유닛의 앱 디렉토리 경로가 기본값과 다르면 치환
if [ "$APP_DIR" != "$HOME/peerlink-app" ]; then
  sed -i "s|%h/peerlink-app|$APP_DIR|g" \
    "$HOME/.config/systemd/user/peerlink-a.service" \
    "$HOME/.config/systemd/user/peerlink-b.service" \
    "$HOME/.config/systemd/user/peerlink-update.service"
fi
systemctl --user daemon-reload

# 기존 단일 유닛이 돌고 있으면 내리고 슬롯 a로 전환.
# 구 코드는 SO_REUSEPORT가 없어 이 첫 전환만 짧은 재시작이 생긴다.
if systemctl --user is-active --quiet peerlink.service; then
  echo "기존 peerlink.service 종료 후 슬롯 a 기동 (첫 전환)"
  systemctl --user stop peerlink.service
  systemctl --user disable peerlink.service || true
fi
systemctl --user enable --now peerlink.socket
systemctl --user enable --now peerlink-a.service
systemctl --user disable peerlink-b.service 2>/dev/null || true
printf '{"version": "%s", "slot": "a"}\n' "$VERSION" > "$APP_DIR/state.json"
ln -sfn "$DEST" "$APP_DIR/current"
systemctl --user enable --now peerlink-update.timer

for i in $(seq 1 30); do
  if curl -fsS -m 2 http://127.0.0.1:8765/health >/dev/null 2>&1; then
    echo "설치 완료: $VERSION slot=a, health ok"
    curl -s http://127.0.0.1:8765/health | head -c 200; echo
    exit 0
  fi
  sleep 1
done
echo "health 확인 실패. journalctl --user -u peerlink-a 확인" >&2
exit 1
