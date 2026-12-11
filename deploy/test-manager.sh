#!/usr/bin/env bash
# Runs only on a disposable GitHub-hosted Linux VM with systemd.
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true && ${FC_NODE_TEST_VM:-} == 1 && $EUID == 0 ]] || {
  echo 'This test requires a disposable GitHub Actions VM and root.' >&2
  exit 1
}
bundle=$(realpath "${1:?bundle directory}")
release_version=${2:-}
work=$(mktemp -d)
legacy_id=910001
fresh_id=910002
legacy=catnode-native-$legacy_id
fresh=fc-node-native-$fresh_id
cleanup() {
  set +e
  for unit in "$legacy" "$fresh"; do
    systemctl stop "$unit"
    systemctl disable "$unit"
    rm -f "/etc/systemd/system/$unit.service"
  done
  systemctl daemon-reload
  [[ -z ${panel_pid:-} ]] || kill "$panel_pid"
  rm -rf "/etc/catnode/native-$legacy_id" "/etc/fc-node/native-$fresh_id" "$work"
  rm -f /usr/local/share/ca-certificates/fc-node-manager-test.crt
  update-ca-certificates >/dev/null 2>&1
}
for path in "/etc/catnode/native-$legacy_id" "/etc/fc-node/native-$fresh_id"; do
  [[ ! -e $path ]] || { echo "Test path already exists: $path"; exit 1; }
done
trap cleanup EXIT
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj '/CN=localhost'   -addext 'subjectAltName=IP:127.0.0.1,DNS:localhost'   -keyout "$work/panel.key" -out "$work/panel.crt" >/dev/null 2>&1
install -m 644 "$work/panel.crt" /usr/local/share/ca-certificates/fc-node-manager-test.crt
update-ca-certificates >/dev/null
cat > "$work/panel.py" <<'PY'
import http.server, json, pathlib, socket, ssl, sys
from urllib.parse import parse_qs, urlparse
root = pathlib.Path(sys.argv[1])
ports = {}
for node in ('910001', '910002'):
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        ports[node] = s.getsockname()[1]
class Panel(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        req = urlparse(self.path)
        node = parse_qs(req.query).get('node_id', [''])[0]
        if req.path == '/api/v2/server/config':
            result = dict(protocol='trojan', server_port=ports[node],
                          listen_ip='127.0.0.1',
                          base_config=dict(pull_interval=3600, push_interval=3600))
        elif req.path == '/api/v1/server/UniProxy/user':
            result = dict(users=[dict(id=42, uuid='isolated-ci-account')])
        else:
            result = dict(alive={})
        raw = json.dumps(result).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)
    def do_POST(self):
        self.rfile.read(int(self.headers.get('Content-Length', 0)))
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b'{"data":true}')
    def log_message(self, *args):
        pass
server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Panel)
ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
ctx.load_cert_chain(root/'panel.crt', root/'panel.key')
server.socket = ctx.wrap_socket(server.socket, server_side=True)
(root/'address').write_text('https://127.0.0.1:' + str(server.server_port))
server.serve_forever()
PY
python3 "$work/panel.py" "$work" &
panel_pid=$!
for attempt in {1..30}; do [[ -s $work/address ]] && break; sleep 1; done
host=$(cat "$work/address")

# Start an actual historical release using the legacy installation layout.
old=fc-node-linux-amd64
curl --proto '=https' --proto-redir '=https' -fsSL --retry 3   "https://github.com/fastcat920/FC-Node/releases/download/v0.7.3/$old.tar.gz" -o "$work/old.tar.gz"
tar -xzf "$work/old.tar.gz" -C "$work" "$old/fc-node"
dir=/etc/catnode/native-$legacy_id
install -d -m 700 "$dir"
install -m 755 "$work/$old/fc-node" "$dir/fc-node"
printf '{"Nodes":[{"ApiHost":"%s","NodeID":%s,"ApiKey":"isolated-ci-only"}]}' "$host" "$legacy_id" > "$dir/config.json"
chmod 600 "$dir/config.json"
cat > "/etc/systemd/system/$legacy.service" <<UNIT
[Unit]
Description=Isolated legacy manager test
[Service]
ExecStart=$dir/fc-node server -c $dir/config.json
WorkingDirectory=$dir
Restart=on-failure
RestartSec=3
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl start "$legacy"
sleep 3
systemctl is-active --quiet "$legacy"
"$dir/fc-node" version | grep 'v0.7.3'

# Upgrading installs the menu but retains the legacy service identity and state.
mkdir -p "$dir/traffic/retained"
echo unreported > "$dir/traffic/retained/batch"
bash "$bundle/native-install.sh" --api-host "$host" --node-id "$legacy_id" --api-key isolated-ci-only
fc-node status | grep "$legacy"
fc-node version --all | grep "$legacy"
fc-node check -c "$dir/config.json"
fc-node logs --instance "$legacy" | grep 'FC-Node'
fc-node stop --instance "$legacy"
! systemctl is-active --quiet "$legacy"
fc-node start --instance "$legacy"
fc-node restart --instance "$legacy"
systemctl is-active --quiet "$legacy"
test -s "$dir/traffic/retained/batch"

# An old binary without check can still be restored.
cp "$work/$old/fc-node" "$dir/fc-node.previous"
fc-node rollback --instance "$legacy"
"$dir/fc-node" version | grep 'v0.7.3'
systemctl is-active --quiet "$legacy"
bash "$bundle/native-install.sh" --api-host "$host" --node-id "$legacy_id" --api-key isolated-ci-only
cp "$dir/fc-node" "$work/expected"
# A candidate that passes validation but fails during startup must recover.
cat > "$dir/fc-node.previous" <<'BROKEN'
#!/bin/sh
case "$1" in
  --help) echo check ;;
  check) exit 0 ;;
  server) exit 1 ;;
  *) exit 1 ;;
esac
BROKEN
chmod 755 "$dir/fc-node.previous"
if fc-node rollback --instance "$legacy"; then
  echo 'Broken rollback unexpectedly succeeded' >&2
  exit 1
fi
cmp "$dir/fc-node" "$work/expected"
systemctl is-active --quiet "$legacy"

# Exercise real verified download/update after the release is published.
if [[ -n $release_version ]]; then
  cp "$dir/config.json" "$work/expected-config"
  fc-node update --instance "$legacy" --version "$release_version"
  cmp "$dir/config.json" "$work/expected-config"
  "$dir/fc-node" version | grep "$release_version"
  curl --proto '=https' --proto-redir '=https' -fsSL --retry 3 \
    "https://github.com/fastcat920/FC-Node/releases/download/$release_version/fc-node-install.sh" -o "$work/published-install.sh"
  bash "$work/published-install.sh" --api-host "$host" --node-id "$legacy_id" --api-key isolated-ci-only
  "$dir/fc-node" version | grep "$release_version"
  systemctl is-active --quiet "$legacy"
fi

# Drive the menu through a real pseudo-terminal.
python3 - <<'PY'
import os, pty, select, subprocess, time
master, slave = pty.openpty()
process = subprocess.Popen(['/usr/local/bin/fc-node'], stdin=slave, stdout=slave, stderr=slave)
os.close(slave)
os.write(master, b'0\n')
out = b''
deadline = time.monotonic() + 15
while time.monotonic() < deadline:
    ready, _, _ = select.select([master], [], [], 0.5)
    if ready:
        try:
            out += os.read(master, 65536)
        except OSError:
            break
    if process.poll() is not None:
        break
assert process.wait(timeout=5) == 0, out
assert 'FC-Node 管理'.encode() in out, out
os.close(master)
PY
fc-node </dev/null | grep 'Available Commands'

# New layout, stopped-service rollback, then explicit purge.
bash "$bundle/native-install.sh" --api-host "$host" --node-id "$fresh_id" --api-key isolated-ci-only
fresh_dir=/etc/fc-node/native-$fresh_id
cp "$fresh_dir/fc-node" "$fresh_dir/fc-node.previous"
fc-node stop --instance "$fresh"
fc-node rollback --instance "$fresh"
! systemctl is-active --quiet "$fresh"
printf '%s\n' "$fresh" | fc-node uninstall --instance "$fresh" --purge
test ! -e "$fresh_dir"
# Default uninstall retains the original configuration and pending traffic.
printf '%s\n' "$legacy" | fc-node uninstall --instance "$legacy"
test -s "$dir/config.json"
test -s "$dir/traffic/retained/batch"
test ! -e "$dir/fc-node"
test ! -e "/etc/systemd/system/$legacy.service"
echo 'FC-Node Linux systemd smoke tests passed.'
