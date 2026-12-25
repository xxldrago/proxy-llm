#!/bin/bash
# SSH tunnel to the proxy-llm VPS plus the local agent bridge.
#
#   scripts/tunnel.sh install     Install the SSH key, LaunchAgent and start it now
#   scripts/tunnel.sh uninstall   Stop and remove the LaunchAgent
#   scripts/tunnel.sh status      Show whether the tunnel and bridge are alive
#   scripts/tunnel.sh run         Foreground loop (used by the LaunchAgent)
#
# Ports on this Mac:
#   127.0.0.1:8081 -> VPS 127.0.0.1:8081  WebUI (open http://127.0.0.1:8081)
#   127.0.0.1:8080 -> VPS 127.0.0.1:8080  Gateway API (OpenAI / Anthropic)
#   127.0.0.1:8082                        Agent bridge for one-click configs
set -u

VPS_HOST="${VPS_HOST:-179.198.51.38}"
VPS_USER="${VPS_USER:-root}"
VPS_PASSWORD="${VPS_PASSWORD:-}"
SSH_KEY="${SSH_KEY:-$HOME/.ssh/proxy_llm_tunnel}"
KNOWN_HOSTS="${KNOWN_HOSTS:-$HOME/.ssh/known_hosts_proxy_llm}"
API_KEY="${API_KEY:-}"
PUBLIC_BASE_URL="${PUBLIC_BASE_URL:-https://179-198-51-38.sslip.io}"
LOCAL_API_PORT="${LOCAL_API_PORT:-8080}"
LOCAL_WEB_PORT="${LOCAL_WEB_PORT:-8081}"
BRIDGE_PORT="${BRIDGE_PORT:-8082}"

APP_DIR="$HOME/.local/share/proxy-llm"
STATE_DIR="$HOME/.local/state/proxy-llm"
CLIENT_CONFIG="$HOME/.config/proxy-llm/client.json"
PLIST="$HOME/Library/LaunchAgents/com.proxy-llm.tunnel.plist"
LABEL="com.proxy-llm.tunnel"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

log() { printf '[proxy-llm tunnel] %s\n' "$*" >&2; }

ssh_key_auth() {
  mkdir -p "$(dirname "$KNOWN_HOSTS")"
  ssh -i "$SSH_KEY" -o IdentitiesOnly=yes -o BatchMode=yes -o StrictHostKeyChecking=accept-new \
    -o UserKnownHostsFile="$KNOWN_HOSTS" -o ConnectTimeout=10 "$VPS_USER@$VPS_HOST" 'true' >/dev/null 2>&1
}

ensure_key() {
  if [ ! -f "$SSH_KEY" ]; then
    mkdir -p "$(dirname "$SSH_KEY")"
    ssh-keygen -q -t ed25519 -N '' -C 'proxy-llm-tunnel' -f "$SSH_KEY"
    chmod 600 "$SSH_KEY"
    log "created SSH key $SSH_KEY"
  fi
  if ssh_key_auth; then
    return 0
  fi
  if ! command -v sshpass >/dev/null 2>&1 || [ -z "$VPS_PASSWORD" ]; then
    log "SSH key is not authorized on $VPS_USER@$VPS_HOST."
    log "Install it once with either:"
    log "  ssh-copy-id -i $SSH_KEY.pub $VPS_USER@$VPS_HOST"
    log "or rerun with VPS_PASSWORD=... scripts/tunnel.sh install"
    return 1
  fi
  log "installing SSH public key on $VPS_HOST"
  sshpass -p "$VPS_PASSWORD" ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null \
    -o PreferredAuthentications=password -o PubkeyAuthentication=no -o NumberOfPasswordPrompts=1 \
    -o ConnectTimeout=15 "$VPS_USER@$VPS_HOST" \
    'mkdir -p /root/.ssh && chmod 700 /root/.ssh && touch /root/.ssh/authorized_keys && chmod 600 /root/.ssh/authorized_keys && cat >> /root/.ssh/authorized_keys' < "${SSH_KEY}.pub" || return 1
  ssh_key_auth
}

write_client_config() {
  mkdir -p "$(dirname "$CLIENT_CONFIG")"
  local key="$API_KEY"
  if [ -z "$key" ] && [ -f "$CLIENT_CONFIG" ]; then
    key="$(python3 - "$CLIENT_CONFIG" <<'PY'
import json,sys
try:
    print(json.load(open(sys.argv[1])).get("api_key", ""))
except Exception:
    print("")
PY
)"
  fi
  if [ -z "$key" ]; then
    if [ -f "$HOME/.config/opencode/opencode.json" ]; then
      key="$(python3 - "$HOME/.config/opencode/opencode.json" <<'PY'
import json,sys
try:
    data=json.load(open(sys.argv[1]))
    print((data.get("provider",{}).get("ofu-vps",{}).get("options",{}) or {}).get("apiKey",""))
except Exception:
    print("")
PY
)"
    fi
  fi
  if [ -z "$key" ]; then
    log "API_KEY is empty and no existing key was found; pass API_KEY=<gateway key>"
    return 1
  fi
  umask 077
  python3 - "$CLIENT_CONFIG" "$PUBLIC_BASE_URL" "$key" <<'PY'
import json,sys
path, base, key = sys.argv[1], sys.argv[2].rstrip("/"), sys.argv[3]
data = {"base_url": base + "/v1", "api_key": key, "anthropic_base_url": base}
with open(path, "w", encoding="utf-8") as f:
    json.dump(data, f, indent=2)
    f.write("\n")
PY
  chmod 600 "$CLIENT_CONFIG"
  umask 022
}

install_agent() {
  mkdir -p "$APP_DIR" "$STATE_DIR" "$HOME/Library/LaunchAgents"
  cp "$SCRIPT_DIR/tunnel.sh" "$APP_DIR/tunnel.sh"
  cp "$SCRIPT_DIR/agent-bridge.py" "$APP_DIR/agent-bridge.py"
  chmod +x "$APP_DIR/tunnel.sh" "$APP_DIR/agent-bridge.py"
  cat > "$PLIST" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>$LABEL</string>
  <key>ProgramArguments</key>
  <array>
    <string>/bin/bash</string>
    <string>$APP_DIR/tunnel.sh</string>
    <string>run</string>
  </array>
  <key>EnvironmentVariables</key>
  <dict>
    <key>HOME</key>
    <string>$HOME</string>
    <key>PATH</key>
    <string>/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin</string>
    <key>VPS_HOST</key>
    <string>$VPS_HOST</string>
    <key>VPS_USER</key>
    <string>$VPS_USER</string>
    <key>SSH_KEY</key>
    <string>$SSH_KEY</string>
    <key>LOCAL_API_PORT</key>
    <string>$LOCAL_API_PORT</string>
    <key>LOCAL_WEB_PORT</key>
    <string>$LOCAL_WEB_PORT</string>
    <key>BRIDGE_PORT</key>
    <string>$BRIDGE_PORT</string>
  </dict>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>
  <key>StandardOutPath</key>
  <string>$STATE_DIR/tunnel.log</string>
  <key>StandardErrorPath</key>
  <string>$STATE_DIR/tunnel.log</string>
</dict>
</plist>
EOF
  launchctl bootout "gui/$(id -u)/$LABEL" >/dev/null 2>&1 || true
  # Wait for the previous instance to unload and release the forwarded ports.
  for _ in $(seq 1 20); do
    launchctl print "gui/$(id -u)/$LABEL" >/dev/null 2>&1 || break
    sleep 0.5
  done
  local attempt=0
  until launchctl bootstrap "gui/$(id -u)" "$PLIST" 2>/dev/null; do
    attempt=$((attempt + 1))
    if [ "$attempt" -ge 5 ]; then
      log "launchctl bootstrap failed; trying legacy load"
      launchctl load -w "$PLIST" >/dev/null 2>&1 || true
      break
    fi
    sleep 1
  done
  log "LaunchAgent $LABEL installed and started"
}

pick_python() {
  local candidate
  for candidate in "${PYTHON_BIN:-}" "$(command -v python3 2>/dev/null)" /usr/bin/python3 /opt/homebrew/bin/python3 /usr/local/bin/python3; do
    [ -n "$candidate" ] || continue
    if "$candidate" -c 'import yaml' >/dev/null 2>&1; then
      printf '%s\n' "$candidate"
      return 0
    fi
  done
  command -v python3 2>/dev/null || printf '/usr/bin/python3\n'
}

run_loop() {
  mkdir -p "$STATE_DIR"
  BRIDGE_PYTHON="$(pick_python)"
  BRIDGE_PID=""
  SSH_PID=""
  cleanup() {
    [ -n "$SSH_PID" ] && kill "$SSH_PID" 2>/dev/null || true
    [ -n "$BRIDGE_PID" ] && kill "$BRIDGE_PID" 2>/dev/null || true
  }
  trap cleanup EXIT INT TERM

  start_bridge() {
    PROXY_LLM_BRIDGE_PORT="$BRIDGE_PORT" "$BRIDGE_PYTHON" "$APP_DIR/agent-bridge.py" >>"$STATE_DIR/bridge.log" 2>&1 &
    BRIDGE_PID=$!
    log "agent bridge started (pid $BRIDGE_PID) on 127.0.0.1:$BRIDGE_PORT with $BRIDGE_PYTHON"
  }

  start_bridge
  while true; do
    log "connecting to $VPS_USER@$VPS_HOST"
    ssh -N -T \
      -i "$SSH_KEY" -o IdentitiesOnly=yes -o BatchMode=yes \
      -o UserKnownHostsFile="$KNOWN_HOSTS" \
      -o StrictHostKeyChecking=accept-new -o ExitOnForwardFailure=yes \
      -o ServerAliveInterval=15 -o ServerAliveCountMax=3 -o ConnectTimeout=10 \
      -L "127.0.0.1:${LOCAL_API_PORT}:127.0.0.1:8080" \
      -L "127.0.0.1:${LOCAL_WEB_PORT}:127.0.0.1:8081" \
      "$VPS_USER@$VPS_HOST" &
    SSH_PID=$!
    wait "$SSH_PID" 2>/dev/null
    log "tunnel closed; reconnecting in 3s"
    SSH_PID=""
    if ! kill -0 "$BRIDGE_PID" 2>/dev/null; then
      start_bridge
    fi
    sleep 3
  done
}

status() {
  local ok=0
  if curl -fsS -m 3 "http://127.0.0.1:${LOCAL_WEB_PORT}/" >/dev/null 2>&1; then
    echo "tunnel WebUI : OK  http://127.0.0.1:${LOCAL_WEB_PORT}"
  else
    echo "tunnel WebUI : DOWN"
    ok=1
  fi
  if curl -fsS -m 3 "http://127.0.0.1:${BRIDGE_PORT}/health" >/dev/null 2>&1; then
    echo "agent bridge : OK  http://127.0.0.1:${BRIDGE_PORT}"
  else
    echo "agent bridge : DOWN"
    ok=1
  fi
  if launchctl print "gui/$(id -u)/$LABEL" >/dev/null 2>&1; then
    echo "LaunchAgent  : loaded ($LABEL)"
  else
    echo "LaunchAgent  : not loaded"
  fi
  return "$ok"
}

case "${1:-install}" in
  install)
    ensure_key || exit 1
    write_client_config || exit 1
    install_agent || exit 1
    sleep 2
    status || true
    echo
    echo "Open the WebUI: http://127.0.0.1:${LOCAL_WEB_PORT}"
    echo "Logs: $STATE_DIR/tunnel.log and $STATE_DIR/bridge.log"
    ;;
  uninstall)
    launchctl bootout "gui/$(id -u)/$LABEL" >/dev/null 2>&1 || true
    rm -f "$PLIST"
    log "LaunchAgent removed"
    ;;
  status)
    status
    ;;
  run)
    run_loop
    ;;
  *)
    echo "usage: $0 {install|uninstall|status|run}" >&2
    exit 2
    ;;
esac
