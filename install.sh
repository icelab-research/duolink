#!/bin/bash
# installs the relay on user@host over ssh, then the background client on this mac.
set -euo pipefail
target=${1:?usage: ./install.sh user@host}
cd "$(dirname "$0")"

case $(ssh "$target" uname -m) in
  x86_64) arch=amd64 ;;
  aarch64) arch=arm64 ;;
  *) echo "unsupported server architecture" >&2; exit 1 ;;
esac
mkdir -p dist ~/.local/bin ~/.config/duolink ~/Library/LaunchAgents
GOOS=linux GOARCH=$arch CGO_ENABLED=0 go build -o dist/duolink-linux .
go build -o dist/duolink .

ssh "$target" 'mkdir -p ~/.local/bin ~/.config/systemd/user'
scp -q dist/duolink-linux "$target:.local/bin/duolink.new"
scp -q duolink.service "$target:.config/systemd/user/duolink.service"
ssh "$target" 'chmod 755 ~/.local/bin/duolink.new && mv ~/.local/bin/duolink.new ~/.local/bin/duolink
  export XDG_RUNTIME_DIR=/run/user/$(id -u)
  systemctl --user daemon-reload && systemctl --user enable duolink && systemctl --user restart duolink
  [ "$(loginctl show-user "$(id -un)" -p Linger --value)" = yes ] || echo "note: run sudo loginctl enable-linger $(id -un) on the server so the relay survives logout"'

echo "$target" > ~/.config/duolink/server
install -m 755 dist/duolink ~/.local/bin/duolink
plist=~/Library/LaunchAgents/com.duolink.client.plist
cat > "$plist" <<P
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
<key>Label</key><string>com.duolink.client</string>
<key>ProgramArguments</key><array><string>$HOME/.local/bin/duolink</string><string>client</string></array>
<key>RunAtLoad</key><true/><key>KeepAlive</key><true/>
<key>StandardErrorPath</key><string>$HOME/Library/Logs/duolink.log</string>
</dict></plist>
P
launchctl bootout "gui/$(id -u)/com.duolink.client" 2>/dev/null || true
for _ in 1 2 3 4 5; do launchctl bootstrap "gui/$(id -u)" "$plist" 2>/dev/null && break; sleep 1; done
launchctl print "gui/$(id -u)/com.duolink.client" >/dev/null
echo "installed; check with: ~/.local/bin/duolink status"
