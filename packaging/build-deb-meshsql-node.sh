#!/usr/bin/env bash
# =============================================================================
# PodMesh MeshSQL Node.js SDK v2.6.0 — Debian 13 (Trixie) Package Builder
# Installs zero-dependency ESM SDK into /usr/share/meshsql/node/
# =============================================================================
set -euo pipefail
umask 0022

PKG_NAME="podmesh-meshsql-node"
PKG_VERSION="2.6.0"
PKG_ARCH="all"
ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
BUILD_DIR="$(mktemp -d /tmp/build-${PKG_NAME}.XXXXXX)"
DIST_DIR="${ROOT_DIR}/dist"

trap 'rm -rf "${BUILD_DIR}"' EXIT

chmod 0755 "${BUILD_DIR}"
mkdir -p -m 0755 "${BUILD_DIR}/DEBIAN"
mkdir -p -m 0755 "${BUILD_DIR}/usr" "${BUILD_DIR}/usr/share" \
  "${BUILD_DIR}/usr/share/meshsql" "${BUILD_DIR}/usr/share/meshsql/node" \
  "${BUILD_DIR}/usr/share/meshsql/node/src"

install -m 0644 "${ROOT_DIR}/package.json" "${BUILD_DIR}/usr/share/meshsql/node/package.json"
install -m 0644 "${ROOT_DIR}/README.md" "${BUILD_DIR}/usr/share/meshsql/node/README.md"
install -m 0644 "${ROOT_DIR}/LICENSE" "${BUILD_DIR}/usr/share/meshsql/node/LICENSE"
install -m 0644 "${ROOT_DIR}/src/index.js" "${BUILD_DIR}/usr/share/meshsql/node/src/index.js"
install -m 0644 "${ROOT_DIR}/src/index.d.ts" "${BUILD_DIR}/usr/share/meshsql/node/src/index.d.ts"

INSTALLED_SIZE=$(du -sk "${BUILD_DIR}" | awk '{print $1}')

cat <<EOF > "${BUILD_DIR}/DEBIAN/control"
Package: ${PKG_NAME}
Version: ${PKG_VERSION}
Section: javascript
Priority: optional
Architecture: ${PKG_ARCH}
Installed-Size: ${INSTALLED_SIZE}
Recommends: podmesh-meshsql (>= 2.6.0), nodejs (>= 20)
Maintainer: Xavier de Poorter <xavier@xavdp.pro>
Homepage: https://github.com/xavdp-pro/podmesh-meshsql-node
Description: Official zero-dependency Node.js ESM SDK for PodMesh MeshSQL (v2.6.0)
 Pure Node.js ESM client (@podmesh/meshsql) providing multiplexed MSF1 binary
 framing over persistent 0600 Unix Domain Sockets and TCP_NODELAY channels,
 HTTP multi-node failover, UUIDv4 Raft transaction idempotency, and RANGE/HASH
 partition helpers with zero external dependencies.
EOF
chmod 0644 "${BUILD_DIR}/DEBIAN/control"

mkdir -p "${DIST_DIR}"
DEB_OUT="${DIST_DIR}/${PKG_NAME}_${PKG_VERSION}_${PKG_ARCH}.deb"
SOURCE_DATE_EPOCH="${SOURCE_DATE_EPOCH:-1761609600}" dpkg-deb --root-owner-group -Zxz --build "${BUILD_DIR}" "${DEB_OUT}"

ROOT_PERM=$(dpkg-deb -c "${DEB_OUT}" | awk '$6 == "./" {print $1}')
if [ "${ROOT_PERM}" != "drwxr-xr-x" ]; then
    echo "FATAL: Archive root ./ has permissions ${ROOT_PERM} instead of drwxr-xr-x (0755)!" >&2
    exit 1
fi

echo "[MeshSQL-Node] Debian 13 package built & verified: ${DEB_OUT}"
sha256sum "${DEB_OUT}" | tee "${DIST_DIR}/SHA256SUMS"
