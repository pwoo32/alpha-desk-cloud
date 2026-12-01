#!/usr/bin/env bash
# One-time setup of the weekday runner (auto/weekday.py) on an always-on Linux server (Ubuntu/Debian), replacing the PC.
# PAPER ONLY: the runner reads Robinhood with GET requests only (auto/rh.py refuses anything else); it cannot trade.
#
#   curl -fsSL <raw url of this file> -o setup_linux.sh && bash setup_linux.sh
#
# 1. installs git + Python, makes an SSH deploy key for pushing to pwoo32/alpha-desk (you or Claude add the PUBLIC half to
#    the repo with write access; the private half never leaves this server)
# 2. clones the repo to ~/alpha-desk-runner, installs the Python packages in a venv
# 3. Robinhood login: YOU type it once (`python auto/rh.py login`); only OAuth tokens are saved, in ~/.tokens (mode 600)
# 4. installs a systemd timer: weekdays 08:50 America/New_York (handles daylight saving; catches up after a reboot)
set -euo pipefail
REPO=pwoo32/alpha-desk; DIR="$HOME/alpha-desk-runner"; KEY="$HOME/.ssh/alpha_desk_deploy"

sudo apt-get update -qq && sudo apt-get install -y -qq git python3-venv python3-pip tzdata >/dev/null
mkdir -p "$HOME/.ssh" && chmod 700 "$HOME/.ssh"
if [ ! -f "$KEY" ]; then ssh-keygen -q -t ed25519 -N "" -C "alpha-desk runner $(hostname)" -f "$KEY"; fi
grep -q "Host github-alpha" "$HOME/.ssh/config" 2>/dev/null || cat >> "$HOME/.ssh/config" <<CFG
Host github-alpha
  HostName github.com
  User git
  IdentityFile $KEY
  IdentitiesOnly yes
  StrictHostKeyChecking accept-new
CFG
chmod 600 "$HOME/.ssh/config"
echo; echo "Deploy key (public half) - add it to https://github.com/$REPO/settings/keys with 'Allow write access':"
cat "$KEY.pub"; echo
until ssh -T github-alpha 2>&1 | grep -q "successfully authenticated"; do read -rp "Press Enter once the key is added ... "; done

[ -d "$DIR/.git" ] || git clone -q "github-alpha:$REPO.git" "$DIR"
cd "$DIR"; git config user.name "alpha-desk runner"; git config user.email "runner@alpha-desk.invalid"
python3 -m venv "$HOME/.venv-alpha" && "$HOME/.venv-alpha/bin/pip" install -q -r auto/requirements.txt numpy pandas
PY="$HOME/.venv-alpha/bin/python"

[ -f "$HOME/.tokens/alpha_desk_rh.json" ] || "$PY" auto/rh.py login
"$PY" auto/rh.py selftest || true

sudo tee /etc/systemd/system/alpha-desk.service >/dev/null <<UNIT
[Unit]
Description=alpha-desk weekday paper run, data capture and replays (read-only on Robinhood)
Wants=network-online.target
After=network-online.target
[Service]
Type=simple
User=$USER
WorkingDirectory=$DIR
ExecStart=$PY $DIR/auto/weekday.py
TimeoutStartSec=0
RuntimeMaxSec=10h
UNIT
sudo tee /etc/systemd/system/alpha-desk.timer >/dev/null <<UNIT
[Unit]
Description=Start the alpha-desk weekday run at 08:50 New York time
[Timer]
OnCalendar=Mon..Fri *-*-* 08:50:00 America/New_York
Persistent=true
[Install]
WantedBy=timers.target
UNIT
sudo systemctl daemon-reload && sudo systemctl enable --now alpha-desk.timer
systemctl list-timers alpha-desk.timer --no-pager
echo "Done. Logs: $DIR/runs/auto_<day>.log (pushed to GitHub) and 'journalctl -u alpha-desk'."
