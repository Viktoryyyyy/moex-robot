#!/bin/sh
set -eu
umask 077
cd "$(dirname "$0")"
app="$HOME/.local/share/moex-vwap10"
units="$HOME/.config/systemd/user"
py="$HOME/moex_bot/venv/bin/python"
"$py" -B test_monitor.py
"$py" -B monitor.py >/dev/null
mkdir -p "$app" "$units"
for file in monitor.py test_monitor.py README.md; do
    install -m 600 "$file" "$app/$file"
done
for file in moex-vwap10.service moex-vwap10.timer; do
    install -m 600 "$file" "$units/$file"
done
systemctl --user daemon-reload
systemctl --user start moex-vwap10.service
systemctl --user enable --now moex-vwap10.timer
systemctl --user list-timers moex-vwap10.timer
loginctl show-user "$(id -un)" -p Linger || true
