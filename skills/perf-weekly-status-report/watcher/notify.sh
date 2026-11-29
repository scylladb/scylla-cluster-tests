#!/bin/bash
# Desktop pop-up for the perf watcher: notify.sh "title" "body" [critical|normal]
# The watcher's Slack DMs go to your own DM, and Slack never notifies you about messages you
# send yourself, so the watcher calls this next to every Slack message. The session bus is set
# explicitly because cron and tmux may not pass it on. Without notify-send it logs and exits 0.
LOG="${WATCHER_HOME:-$HOME/perf-watcher}/logs/cron.log"
export DBUS_SESSION_BUS_ADDRESS="${DBUS_SESSION_BUS_ADDRESS:-unix:path=/run/user/$(id -u)/bus}"
export DISPLAY="${DISPLAY:-:0}"
if ! command -v notify-send >/dev/null; then
    echo "$(date -Is) notify-send not installed, no pop-up: $1" >>"$LOG"
    exit 0
fi
if ERR="$(notify-send --app-name="Perf watcher" --urgency="${3:-normal}" --expire-time=0 "$1" "$2" 2>&1)"; then
    echo "$(date -Is) notified: $1" >>"$LOG"
else
    echo "$(date -Is) pop-up failed ($ERR): $1" >>"$LOG"
    exit 1
fi
