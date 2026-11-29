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

# tmux runs this string through a shell, so quote each part (paths may contain spaces).
CMD="$(printf '%q %q %q' "$HERE/inner.sh" "$MODE" "$CONFIG")"
if tmux new-session -d -s perf-watcher -x 220 -y 60 "$CMD" 2>>"$WATCHER_HOME/logs/cron.log"; then
    echo "$(date -Is) started $MODE" >>"$WATCHER_HOME/logs/cron.log"
else
    echo "$(date -Is) FAILED to start $MODE (tmux exit $?)" >>"$WATCHER_HOME/logs/cron.log"
    WATCHER_HOME="$WATCHER_HOME" "$HERE/notify.sh" "Perf watcher did not start" "tmux could not start the $MODE run; see cron.log." critical
    exit 1
fi
