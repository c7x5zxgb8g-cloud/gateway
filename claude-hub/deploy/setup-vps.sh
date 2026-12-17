#!/usr/bin/env bash
set -euo pipefail

CAGE_VERSION="0.2.5"
CAGE_DEB="Cage-${CAGE_VERSION}-linux-amd64.deb"
CAGE_URL="https://github.com/Lee-xeo/Claude-Cage/releases/download/v${CAGE_VERSION}/${CAGE_DEB}"
CAGE_SUMS_URL="https://github.com/Lee-xeo/Claude-Cage/releases/download/v${CAGE_VERSION}/SHA256SUMS"

echo "[1/6] Configuring 4G swapfile..."
if ! swapon --show | grep -q '/swapfile'; then
  if [[ ! -f /swapfile ]]; then
    sudo fallocate -l 4G /swapfile
    sudo chmod 600 /swapfile
    sudo mkswap /swapfile
  fi
  sudo swapon /swapfile
  if ! grep -q '^/swapfile ' /etc/fstab; then
    echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab >/dev/null
  fi
fi
sudo sysctl -w vm.swappiness=10 >/dev/null
if ! grep -q '^vm.swappiness=' /etc/sysctl.conf; then
  echo 'vm.swappiness=10' | sudo tee -a /etc/sysctl.conf >/dev/null
fi

echo "[2/6] Installing base virtualization & Docker packages..."
export DEBIAN_FRONTEND=noninteractive
sudo apt-get update -y
sudo apt-get install -y \
  ca-certificates curl gnupg jq git iproute2 openssh-client \
  qemu-system-x86 qemu-utils ovmf ufw

if ! command -v docker >/dev/null 2>&1; then
  sudo install -m 0755 -d /etc/apt/keyrings
  curl -fsSL https://download.docker.com/linux/ubuntu/gpg | sudo gpg --dearmor -o /etc/apt/keyrings/docker.gpg --yes
  sudo chmod a+r /etc/apt/keyrings/docker.gpg
  echo \
    "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu \
    $(. /etc/os-release && echo "$VERSION_CODENAME") stable" | \
    sudo tee /etc/apt/sources.list.d/docker.list >/dev/null
  sudo apt-get update -y
  sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
fi

echo "[3/6] Configuring user permissions & linger..."
sudo usermod -aG kvm,docker ubuntu
sudo loginctl enable-linger ubuntu

echo "[4/6] Downloading & installing Claude-Cage v${CAGE_VERSION}..."
if ! command -v claude-cage >/dev/null 2>&1; then
  tmpdir="$(mktemp -d)"
  trap 'rm -rf "$tmpdir"' EXIT
  curl -fsSL "${CAGE_URL}" -o "${tmpdir}/${CAGE_DEB}"
  curl -fsSL "${CAGE_SUMS_URL}" -o "${tmpdir}/SHA256SUMS"
  (cd "${tmpdir}" && grep " ${CAGE_DEB}$" SHA256SUMS | sha256sum -c -)
  sudo apt-get install -y "${tmpdir}/${CAGE_DEB}"
fi

echo "[5/6] Configuring UFW firewall..."
sudo ufw default deny incoming
sudo ufw default allow outgoing
sudo ufw allow 22/tcp
sudo ufw allow 80/tcp
sudo ufw allow 443/tcp
sudo ufw --force enable

echo "[6/6] Verification..."
swapon --show
docker --version
docker compose version
ls -la /dev/kvm /usr/share/OVMF
which claude-cage
echo "SETUP_VPS_OK"
