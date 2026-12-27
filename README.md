# duolink

Merges a Mac's Wi-Fi and a USB-tethered iPhone into one connection, using your own Linux server as the meeting point. A single upload can use both links at once.

## Status

Early. Tested with real uploads over Wi-Fi + USB-tethered iPhone (single upload merged from 6.1 Mbps Wi-Fi + 6.9 Mbps iPhone to 14.9 Mbps), link failover mid-upload, and `duolink on` / `off` alongside Tailscale.

## How it works

```
apps -> SOCKS proxy on the Mac -> Wi-Fi  (ssh) -\
                               -> iPhone (ssh) --> relay on your server -> internet
```

- Each interface carries three SSH connections, bound to it regardless of the default route.
- Data is split into frames of up to 32 KB. Whichever link has room takes the next one, and the other side restores the order.
- If a link drops, frames it had not confirmed are resent over the remaining links.
- The relay listens on a private unix socket reached through SSH, so no new port is opened. It refuses to connect to private addresses.

## Requirements

- Mac with Go 1.25 or later (`go version`)
- Linux server with systemd and a home directory under `/home`
- `~/.ssh/id_ed25519` without a passphrase, accepted by the server, and the server already in `~/.ssh/known_hosts`

## Install

```sh
./install.sh user@your-server
```

## Use

1. Connect the iPhone by USB with **Personal Hotspot** on and its own Wi-Fi off. Keep the Mac on Wi-Fi.
2. On the Mac, open **System Settings → Network → iPhone USB** and turn off **Disable unless needed** (macOS enables this by default and keeps the iPhone USB interface down whenever Wi-Fi is connected).

| Command | What it does |
|---|---|
| `duolink status` | Shows connected links and current speeds |
| `duolink bench` | Times uploads through the merged connection |
| `duolink on` | Sends the Mac's traffic through duolink |
| `duolink off` | Restores the previous proxy settings |
| `duolink merge`, `wifi`, `phone` | Chooses which links to use |

If the command is not found, use `~/.local/bin/duolink`. Logs are in `~/Library/Logs/duolink.log`.

To keep existing proxy rules while duolink is on, put PAC statements in `~/.config/duolink/rules.js`.

## Limits

- Covers TCP traffic from apps that follow the macOS proxy settings. Live calls (UDP) and many command-line tools bypass it.
- Websites see the server's IP address and country.
- Traffic sent through the iPhone uses its mobile data allowance.

## Test

```sh
go test -race ./...
```

## Licence

[MIT](LICENSE)
