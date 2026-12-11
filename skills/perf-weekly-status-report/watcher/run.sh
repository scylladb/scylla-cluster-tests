#!/bin/bash
# Perf weekly watcher entry point, called from crontab:
#   run.sh SUNDAY|MONITOR|WEDNESDAY [config.env]
# Starts an interactive Claude Code session in a detached tmux session, because `claude -p`
# started from cron loads no claude.ai connectors (Slack, Gmail) and no Artifact tool.
# Watch a run live: tmux attach -t perf-watcher
set -u
MODE="${1:?usage: run.sh SUNDAY|MONITOR|WEDNESDAY [config.env]}"
CONFIG="${2:-$HOME/perf-watcher/config.env}"
HERE="$(cd "$(dirname "$0")" && pwd)"

case "$MODE" in SUNDAY|MONITOR|WEDNESDAY) ;; *) echo "unknown mode: $MODE" >&2; exit 2 ;; esac
[ -r "$CONFIG" ] || { echo "config not found: $CONFIG (copy config.example.env)" >&2; exit 2; }
# shellcheck source=/dev/null
. "$CONFIG"
mkdir -p "$WATCHER_HOME/logs" "$WATCHER_HOME/work"

# A config still holding the example values would DM nobody and address drafts to placeholders.
if [ "$SLACK_USER_ID" = "U00000000" ] || [[ "$EMAIL_TO" == *name1@scylladb.com* ]]; then
    echo "$(date -Is) FAILED to start $MODE: $CONFIG still has example SLACK_USER_ID or EMAIL_TO" >>"$WATCHER_HOME/logs/cron.log"
    WATCHER_HOME="$WATCHER_HOME" "$HERE/notify.sh" "Perf watcher did not start" "Fill in SLACK_USER_ID and EMAIL_TO in $CONFIG." critical
    exit 2
fi

# Plain `tmux` (no -S): it uses the default server and creates its socket directory if missing.
if tmux has-session -t perf-watcher 2>/dev/null; then
    # The previous run is still inside its time limit; never run two at once.
    echo "$(date -Is) previous run still active, skipping $MODE" >>"$WATCHER_HOME/logs/cron.log"
    exit 0
fi

# An expired Claude sign-in stops the session at "Please run /login" before it can send any alert,
# so a whole run is lost silently. Check it here, where a failure can still notify.
LOGIN_LEFT="$(timeout 60 claude auth status 2>&1 | python3 -c '
import datetime, json, sys
try:
    d = json.load(sys.stdin)
except ValueError:
    sys.exit(print("unknown"))
if not d.get("loggedIn"):
    sys.exit(print("expired"))
exp = d.get("loginExpiresAt")
if not exp:
    sys.exit(print("ok"))
left = datetime.datetime.fromisoformat(exp.replace("Z", "+00:00")) - datetime.datetime.now(datetime.timezone.utc)
print("expired" if left.total_seconds() <= 0 else f"{left.total_seconds() / 86400:.1f}")
')"
case "$LOGIN_LEFT" in
    expired|unknown)
        echo "$(date -Is) NOT starting $MODE: Claude sign-in $LOGIN_LEFT (run /login)" >>"$WATCHER_HOME/logs/cron.log"
        WATCHER_HOME="$WATCHER_HOME" "$HERE/notify.sh" "Perf watcher did not start" "Claude sign-in $LOGIN_LEFT: run /login in Claude Code, then rerun $MODE." critical
        exit 1 ;;
    ok) ;;
    *)
        if python3 -c "import sys; sys.exit(0 if float('$LOGIN_LEFT') < 3 else 1)"; then
            WATCHER_HOME="$WATCHER_HOME" "$HERE/notify.sh" "Perf watcher: Claude sign-in expires soon" "$LOGIN_LEFT days left; run /login in Claude Code." normal
        fi ;;
esac

# tmux runs this string through a shell, so quote each part (paths may contain spaces).
CMD="$(printf '%q %q %q' "$HERE/inner.sh" "$MODE" "$CONFIG")"
if tmux new-session -d -s perf-watcher -x 220 -y 60 "$CMD" 2>>"$WATCHER_HOME/logs/cron.log"; then
    echo "$(date -Is) started $MODE" >>"$WATCHER_HOME/logs/cron.log"
else
    echo "$(date -Is) FAILED to start $MODE (tmux exit $?)" >>"$WATCHER_HOME/logs/cron.log"
    WATCHER_HOME="$WATCHER_HOME" "$HERE/notify.sh" "Perf watcher did not start" "tmux could not start the $MODE run; see cron.log." critical
    exit 1
fi
