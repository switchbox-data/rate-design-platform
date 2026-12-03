#!/usr/bin/env bash
# Install the idle auto-stop check on the dev server. Run as root; idempotent.
#   - first boot:       embedded into user-data.sh by Terraform
#   - existing server:  pushed over SSM by infra/dev-setup.sh
#
# The server stops itself after IDLE_MINUTES without activity. Activity is any of:
#   - an SSH connection: Positron / VS Code Remote SSH (and so Claude Code and
#     editing in them), or a plain `ssh rate-design-platform`
#   - an SSM session: the `just dev-login` terminal
#   - CPU at or above IDLE_CPU_THRESHOLD percent of the whole machine, averaged
#     since the last check: CAIRO runs and data jobs left running in tmux after
#     everyone has disconnected
# A laptop that sleeps or closes drops its SSH connection within ~10 minutes
# (sshd ClientAliveInterval 60 x ClientAliveCountMax 10, set in user-data.sh),
# so the idle clock starts soon after people walk away.
#
# This replaces a CloudWatch CPU alarm, which could not see sessions: editing and
# Claude Code use well under 5% of the machine, so the alarm stopped the server
# mid-session, then again minutes after each restart (CloudWatch kept counting
# the low-CPU datapoints from before the stop).
#
# A timer runs the check every minute. The idle clock lives in /run, so it resets
# on every boot and a freshly started server gets the full IDLE_MINUTES. Shutting
# down from inside the instance stops it (EC2's default instance-initiated
# shutdown behavior); `just dev-login` or `just dev-start` starts it again.
#
# Environment:
#   IDLE_MINUTES         minutes without activity before stopping (default 120)
#   IDLE_CPU_THRESHOLD   whole-machine CPU % that counts as activity (default 5)
#
# Status on the server: `journalctl -u idle-shutdown` logs each idle minute.

set -euo pipefail

if [ "$(id -u)" -ne 0 ]; then
  echo "install-idle-shutdown.sh must run as root" >&2
  exit 1
fi

IDLE_MINUTES="${IDLE_MINUTES:-120}"
IDLE_CPU_THRESHOLD="${IDLE_CPU_THRESHOLD:-5}"
for value in "$IDLE_MINUTES" "$IDLE_CPU_THRESHOLD"; do
  if ! [[ "$value" =~ ^[0-9]+$ ]]; then
    echo "IDLE_MINUTES and IDLE_CPU_THRESHOLD must be whole numbers (got '$value')" >&2
    exit 1
  fi
done

cat >/etc/default/idle-shutdown <<EOF
# Written by install-idle-shutdown.sh; re-run it (or \`just dev-setup\`) to change.
IDLE_MINUTES=$IDLE_MINUTES
IDLE_CPU_THRESHOLD=$IDLE_CPU_THRESHOLD
EOF

cat >/usr/local/sbin/idle-shutdown-check <<'CHECK_SCRIPT'
#!/usr/bin/env bash
# Run every minute by idle-shutdown.timer; see infra/install-idle-shutdown.sh.
set -euo pipefail

IDLE_MINUTES=120
IDLE_CPU_THRESHOLD=5
# shellcheck source=/dev/null
[ -f /etc/default/idle-shutdown ] && . /etc/default/idle-shutdown

STATE_DIR=/run/idle-shutdown
LAST_ACTIVE="$STATE_DIR/last-active"
CPU_SAMPLE="$STATE_DIR/cpu"
mkdir -p "$STATE_DIR"

# Whole-machine CPU % since the previous check, from the aggregate /proc/stat line.
read -r _ user nice system idle iowait irq softirq steal _ </proc/stat
total=$((user + nice + system + idle + iowait + irq + softirq + steal))
busy=$((total - idle - iowait))
cpu_pct=0
if [ -f "$CPU_SAMPLE" ]; then
  read -r prev_total prev_busy <"$CPU_SAMPLE"
  if [ "$total" -gt "$prev_total" ]; then
    cpu_pct=$((100 * (busy - prev_busy) / (total - prev_total)))
  fi
fi
echo "$total $busy" >"$CPU_SAMPLE"

# Inbound SSH (the editors' Remote SSH arrives through the SSM tunnel on port 22).
ssh_connections=$(ss -Htn state established '( sport = :22 )' | wc -l)
# Interactive SSM sessions (`just dev-login` terminal, SSH tunnels).
ssm_sessions=$(pgrep -c -f '^/[^ ]*/ssm-session-worker' || true)

if [ "$ssh_connections" -gt 0 ] || [ "$ssm_sessions" -gt 0 ] ||
  [ "$cpu_pct" -ge "$IDLE_CPU_THRESHOLD" ] || [ ! -f "$LAST_ACTIVE" ]; then
  touch "$LAST_ACTIVE"
  exit 0
fi

idle_minutes=$((($(date +%s) - $(stat -c %Y "$LAST_ACTIVE")) / 60))
if [ "$idle_minutes" -ge "$IDLE_MINUTES" ]; then
  echo "Idle for $idle_minutes min (no SSH or SSM sessions, CPU under $IDLE_CPU_THRESHOLD%); stopping the instance"
  systemctl poweroff
else
  echo "Idle for $idle_minutes of $IDLE_MINUTES min (no SSH or SSM sessions, CPU $cpu_pct%)"
fi
CHECK_SCRIPT
chmod 755 /usr/local/sbin/idle-shutdown-check

cat >/etc/systemd/system/idle-shutdown.service <<'SERVICE'
[Unit]
Description=Stop the instance after a period with no sessions and low CPU

[Service]
Type=oneshot
ExecStart=/usr/local/sbin/idle-shutdown-check
SERVICE

cat >/etc/systemd/system/idle-shutdown.timer <<'TIMER'
[Unit]
Description=Check every minute whether the instance is idle

[Timer]
OnBootSec=1min
OnUnitActiveSec=1min
AccuracySec=10s

[Install]
WantedBy=timers.target
TIMER

systemctl daemon-reload
systemctl enable --now idle-shutdown.timer
echo "Idle auto-stop installed: stops after $IDLE_MINUTES min with no SSH/SSM sessions and CPU under $IDLE_CPU_THRESHOLD%"
