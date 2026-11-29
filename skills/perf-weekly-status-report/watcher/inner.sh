#!/bin/bash
# Runs inside the perf-watcher tmux session: fills prompt.md from the config and starts Claude.
# An interactive session never exits by itself, so `timeout` closes it:
# 4 hours for WEDNESDAY (three reports), 90 minutes for the other modes.
set -u
MODE="$1"
CONFIG="$2"
HERE="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=/dev/null
. "$CONFIG"
# notify.sh logs its pop-ups next to the other watcher logs.
export WATCHER_HOME
LIMIT=90m
[ "$MODE" = "WEDNESDAY" ] && LIMIT=4h

ALLOWED="Bash,Read,Write,Edit,Glob,Grep,Skill,ToolSearch,Artifact,ArtifactData"
ALLOWED+=",mcp__claude_ai_Slack__slack_send_message"
ALLOWED+=",mcp__claude_ai_Gmail__create_draft,mcp__claude_ai_Gmail__list_drafts,mcp__claude_ai_Gmail__get_draft"
ALLOWED+=",mcp__claude_ai_Atlassian_MCP__getJiraIssue,mcp__claude_ai_Atlassian_MCP__searchJiraIssuesUsingJql"

# Refused outright, whatever the prompt says, for the actions the prompt forbids. Bash itself
# stays open: the reports are built with python3 scripts, loops and heredocs, and an allowlist
# that blocked one of them would leave the unattended run waiting at a permission prompt until
# the timer closes it. Tools that are neither allowed nor denied also wait at a prompt, so the
# risky ones are named here to fail at once instead.
DENIED="Bash(argus test execute:*),Bash(git push:*),Bash(git commit:*),Bash(gh:*)"
# A PreToolUse hook that rewrites commands (rtk: `git push` -> `rtk git push`) runs before this
# check, so the rewritten forms are denied too.
DENIED+=",Bash(rtk git push:*),Bash(rtk git commit:*),Bash(rtk gh:*)"
DENIED+=",mcp__claude_ai_Gmail__send_message,mcp__claude_ai_Gmail__delete_draft,mcp__claude_ai_Gmail__update_draft"
DENIED+=",mcp__claude_ai_Atlassian_MCP__addOrEditJiraIssueComment,mcp__claude_ai_Atlassian_MCP__editJiraIssue"
DENIED+=",mcp__claude_ai_Atlassian_MCP__transitionJiraIssue"
# The checkout is read-only for the file tools; state, logs, scratch and reports live outside it.
# An Edit(path) rule covers every file-editing tool, Write included ("//" = absolute path).
DENIED+=",Edit(/$SCT_DIR/**)"

PROMPT_BODY="$(
    OWNER_NAME="$OWNER_NAME" SLACK_USER_ID="$SLACK_USER_ID" REPORTS_DIR="$REPORTS_DIR" \
    WATCHER_HOME="$WATCHER_HOME" SCT_PYTHON="$SCT_PYTHON" DASHBOARD_URL="${DASHBOARD_URL:-}" \
    DASHBOARD_SHARE_URL="${DASHBOARD_SHARE_URL:-}" EMAIL_TO="$EMAIL_TO" SIGNATURE="$SIGNATURE" \
    NOTIFY_SH="$HERE/notify.sh" \
    python3 -c '
import os, re, sys
text = open(sys.argv[1], encoding="utf-8").read()
print(re.sub(r"\{\{(\w+)\}\}", lambda m: os.environ.get(m.group(1)) or "(not set)", text))
' "$HERE/prompt.md"
)" || PROMPT_BODY=""
if [ -z "$PROMPT_BODY" ]; then
    # Never start Claude without the watcher rules.
    echo "$(date -Is) $MODE: could not build the prompt from $HERE/prompt.md" >>"$WATCHER_HOME/logs/cron.log"
    "$HERE/notify.sh" "Perf watcher did not start" "Could not read prompt.md; see cron.log." critical
    exit 1
fi
PROMPT="$PROMPT_BODY

MODE: $MODE
NOW: $(date -Is)
When everything for this mode is done, write the summary file and stop; a timer closes the session."

cd "$SCT_DIR" || { echo "$(date -Is) SCT_DIR missing: $SCT_DIR" >>"$WATCHER_HOME/logs/cron.log"; exit 1; }
# The prompt must come before --allowedTools, or it is read as one more tool rule.
# --foreground keeps Claude in the terminal's foreground; without it the terminal stops the
# process (state T) the moment it draws its screen, and the run hangs doing nothing.
timeout --foreground "$LIMIT" claude "$PROMPT" --allowedTools "$ALLOWED" --disallowedTools "$DENIED"
echo "$(date -Is) $MODE session ended (exit $?)" >>"$WATCHER_HOME/logs/cron.log"
