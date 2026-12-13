#!/usr/bin/env bash
set -euo pipefail

SRC_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TARGET_DIR="${HOME}/.gemini/config/plugins/ccswitch"

PYTHON_BIN="$(command -v python3 || command -v python || true)"
if [[ -z "${PYTHON_BIN}" ]]; then
  echo "Error: Python 3.9+ is required but was not found in PATH." >&2
  exit 1
fi

mkdir -p "${TARGET_DIR}"
for item in plugin.json README.md LICENSE assets server ui skills rules agents hooks; do
  if [[ -e "${SRC_DIR}/${item}" ]]; then
    cp -R "${SRC_DIR}/${item}" "${TARGET_DIR}/"
  fi
done

cat > "${TARGET_DIR}/mcp_config.json" <<EOF
{
  "mcpServers": {
    "ccswitch": {
      "command": "${PYTHON_BIN}",
      "args": [
        "${TARGET_DIR}/server/ccswitch_mcp.py",
        "--data-dir=\${PLUGIN_DATA}"
      ],
      "env": {
        "PYTHONUTF8": "1",
        "PYTHONIOENCODING": "utf-8",
        "CCSWITCH_BASE_URL": "http://127.0.0.1:15721/v1",
        "NO_PROXY": "127.0.0.1,localhost",
        "no_proxy": "127.0.0.1,localhost"
      }
    }
  }
}
EOF

cat > "${TARGET_DIR}/hooks.json" <<EOF
{
  "ccswitch-hashtag-status": {
    "PreInvocation": [
      {
        "type": "command",
        "command": "\"${PYTHON_BIN}\" hooks/ccswitch_hook.py",
        "timeout": 5
      }
    ]
  }
}
EOF

echo "Installed CC Switch Router 5-piece plugin bundle (v1.4.0) to: ${TARGET_DIR}"
echo "Using Python interpreter: ${PYTHON_BIN}"
