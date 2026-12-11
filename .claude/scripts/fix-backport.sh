#!/usr/bin/env bash
# fix-backport.sh — Scoped automation script for the fix-backport-conflicts skill.
# Each subcommand performs one step of the backport fix workflow.
# This script exists so that .claude/settings.json can allow ONLY this script,
# keeping dangerous git operations (reset, force-push, commit --no-verify)
# out of the blanket permission list.

set -euo pipefail

SCRIPT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"

# Where prepare-recommit keeps the resolved tree. Refs under refs/worktree/ are
# private to each worktree; a tag is shared by all of them, so parallel runs
# (one subagent per backport PR) overwrote each other's resolved tree.
RESOLVED_REF="refs/worktree/fix-backport-resolved"

usage() {
    cat <<'EOF'
Usage: fix-backport.sh <command> [args...]

Commands:
  checkout <PR_NUMBER>              Checkout the PR branch and print base branch info
  rebase <BASE_REF>                 Fetch base branch and rebase PR onto it
  resolve-commit                    Stage all changes and create a temporary commit
  prepare-recommit <BASE_REF>       Hard-reset to base, keeping resolved tree accessible via a per-worktree ref
  recommit <ORIGINAL_HASH>          Apply one commit's file changes from the resolved tree and commit
  push <REMOTE> <BRANCH>            Force-push the fixed branch (--force-with-lease)
  update-pr <PR_NUMBER>             Remove 'conflicts' label and mark PR ready
  verify                            Check no conflict markers remain in any tracked file
                                    (documentation included; diff3 base marker aware)
EOF
    exit 1
}

cmd_checkout() {
    local pr_number="${1:?PR number required}"

    # Get metadata first (before checkout, which may fail)
    local metadata
    metadata="$(gh pr view "$pr_number" --json baseRefName,headRefName,headRepositoryOwner \
        --jq '{base: .baseRefName, head: .headRefName, headRepoOwner: .headRepositoryOwner.login}')"

    local head_ref head_repo_owner
    head_ref="$(echo "$metadata" | jq -r '.head')"
    head_repo_owner="$(echo "$metadata" | jq -r '.headRepoOwner')"

    # Try normal checkout first. If it fails (diverged branch from a previous
    # worktree), fetch the remote branch and hard-reset to it.
    if ! gh pr checkout "$pr_number" 2>/dev/null; then
        echo "Normal checkout failed (branch likely diverged). Fetching and resetting..."
        git fetch "$head_repo_owner" "$head_ref"
        # If branch exists locally, reset it; otherwise create it
        if git show-ref --verify --quiet "refs/heads/$head_ref"; then
            git checkout "$head_ref"
            git reset --hard "$head_repo_owner/$head_ref"
        else
            git checkout -b "$head_ref" "$head_repo_owner/$head_ref"
        fi
    fi

    # Print metadata for the caller to parse
    echo "$metadata"
    echo ""
    echo "=== PUSH INSTRUCTIONS ==="
    echo "Remote: ${head_repo_owner}"
    echo "Branch: ${head_ref}"
    echo "Command: ${SCRIPT} push ${head_repo_owner} ${head_ref}"
}

cmd_rebase() {
    local base_ref="${1:?Base ref required (e.g. upstream/branch-2026.1)}"

    # Extract remote and branch from ref like "upstream/branch-2026.1"
    local remote branch
    remote="${base_ref%%/*}"
    branch="${base_ref#*/}"

    # Fetch latest state of the base branch
    echo "Fetching ${remote} ${branch}..."
    git fetch "$remote" "$branch"

    # Count commits ahead of base — these are the backported commits
    local commit_count
    commit_count="$(git rev-list --count "$base_ref"..HEAD)"

    # Sanity check: backport PRs should have very few commits (typically 1-5).
    # If we see >50, the branch likely doesn't share recent ancestry with the base,
    # meaning the rebase would replay thousands of commits incorrectly.
    if [ "$commit_count" -gt 50 ]; then
        echo "ERROR: Found ${commit_count} commits ahead of ${base_ref}."
        echo "This likely means the branch doesn't share recent ancestry with the base."
        echo "Expected: 1-10 commits for a backport PR."
        echo ""
        echo "Debug info:"
        echo "  HEAD:     $(git rev-parse --short HEAD)"
        echo "  Base ref: $(git rev-parse --short "$base_ref" 2>/dev/null || echo 'NOT FOUND')"
        echo "  Merge base: $(git merge-base HEAD "$base_ref" 2>/dev/null | head -c 12 || echo 'NONE')"
        echo ""
        echo "Try: git log --oneline ${base_ref}..HEAD | tail -5"
        exit 1
    fi

    echo "Rebasing ${commit_count} commit(s) onto ${base_ref}..."

    # Rebase onto the base branch. Use --no-verify because pre-commit hooks
    # may not work in worktrees. The rebase may stop with conflicts — that's
    # expected and the caller (the agent) will resolve them.
    if git rebase --no-verify "$base_ref" 2>&1; then
        echo "REBASE_OK"
    else
        # Rebase stopped due to conflicts. The agent needs to resolve them
        # and then run: git add <files> && git rebase --continue
        echo "REBASE_CONFLICTS"
        echo "Resolve the conflicts, then run:"
        echo "  git add <resolved-files>"
        echo "  $SCRIPT rebase-continue"
    fi
}

cmd_rebase_continue() {
    GIT_EDITOR=true git rebase --continue
}

cmd_resolve_commit() {
    git add -u
    git commit --no-verify -m "TEMP: resolved conflicts"
}

cmd_prepare_recommit() {
    local base_ref="${1:?Base ref required (e.g. upstream/branch-2026.1)}"

    # Save the current HEAD (which has the resolved tree) so we can reference it after reset
    git update-ref "$RESOLVED_REF" HEAD

    # Hard reset to base — working tree is now clean and matches the base branch exactly
    git reset --hard "$base_ref"

    echo "Ready to recommit. Resolved tree saved as ${RESOLVED_REF}."
    echo "Commits to recommit:"
    # Show what was between base and resolved (excluding TEMP)
    git log --oneline "$base_ref".."$RESOLVED_REF" -- | grep -v "^.* TEMP: resolved conflicts$" || true
}

cmd_recommit() {
    local original_hash="${1:?Original commit hash required}"

    # Get original author info and message
    local author_name author_email message
    author_name="$(git show --format="%an" --no-patch "$original_hash")"
    author_email="$(git show --format="%ae" --no-patch "$original_hash")"
    message="$(git show --format="%B" --no-patch "$original_hash")"

    # Get the list of files this commit touched
    local files
    files="$(git show --format="" --name-only "$original_hash" | grep -v '^$')"

    # For each file, copy the resolved version from $RESOLVED_REF
    # This ensures we get ONLY the resolved content, not stale working-tree diffs
    echo "$files" | while IFS= read -r f; do
        [ -z "$f" ] && continue
        # Check if the file exists in the resolved tree
        if git cat-file -e "$RESOLVED_REF:$f" 2>/dev/null; then
            # File exists in resolved tree — extract it
            git show "$RESOLVED_REF:$f" > "$f"
            git add "$f"
        else
            # File was deleted in the resolved tree
            git rm -f "$f" 2>/dev/null || true
        fi
    done

    # Commit with original authorship
    GIT_AUTHOR_NAME="$author_name" GIT_AUTHOR_EMAIL="$author_email" \
        git commit --no-verify -m "$message"

    echo "Recommitted: $(echo "$message" | head -1)"
}

cmd_push() {
    local remote="${1:?Remote required (e.g. origin)}"
    local branch="${2:?Branch name required}"
    # GitHub sometimes answers "! [remote rejected] ... (failed)" with no reason, seen when
    # two parallel runs pushed to the bot fork within 100 ms. Retry once; the lease still
    # guards the branch, and a push that did land reports "up to date" on the retry.
    git push --force-with-lease "$remote" "HEAD:$branch" && return
    echo "Push failed; retrying once in 5s..."
    sleep 5
    git push --force-with-lease "$remote" "HEAD:$branch"
}

cmd_update_pr() {
    local pr_number="${1:?PR number required}"
    gh pr edit "$pr_number" --remove-label "conflicts" 2>/dev/null || true
    gh pr ready "$pr_number" 2>/dev/null || true
}

cmd_verify() {
    # Search ALL tracked files — no path exclusions. Backport branches routinely
    # carry committed conflict markers in documentation, so excluding *.md hid
    # real breakage (see PRs 16024/16025/16026 and 15594/15596/15597/15598).
    #
    # The pattern covers the three side markers, including the diff3 base marker
    # '|||||||' (this repo sets merge.conflictstyle=diff3). Requiring exactly
    # 7 marker characters followed by a space or end-of-line is what makes
    # scanning documentation safe: it will not match markdown blockquote runs
    # such as '>>>>>>>>'.
    #
    # '=======' is deliberately NOT matched: a bare '=======' line is a valid
    # Markdown setext H1 underline. Every real conflict region contains both a
    # '<<<<<<<' and a '>>>>>>>' line, so detection does not depend on it.
    local markers
    markers="$(git grep -l -E '^(<<<<<<<|>>>>>>>|\|\|\|\|\|\|\|)( |$)' 2>/dev/null || true)"
    if [ -n "$markers" ]; then
        echo "CONFLICT MARKERS FOUND in:"
        echo "$markers"
        exit 1
    else
        echo "CLEAN"
        exit 0
    fi
}

[ $# -lt 1 ] && usage

command="$1"
shift

case "$command" in
    checkout)          cmd_checkout "$@" ;;
    rebase)            cmd_rebase "$@" ;;
    rebase-continue)   cmd_rebase_continue "$@" ;;
    resolve-commit)    cmd_resolve_commit "$@" ;;
    prepare-recommit)  cmd_prepare_recommit "$@" ;;
    recommit)          cmd_recommit "$@" ;;
    push)              cmd_push "$@" ;;
    update-pr)         cmd_update_pr "$@" ;;
    verify)            cmd_verify "$@" ;;
    *)                 echo "Unknown command: $command" >&2; usage ;;
esac
