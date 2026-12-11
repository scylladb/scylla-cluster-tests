#!/usr/bin/env python3
# This program is free software; you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as published by
# the Free Software Foundation; either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
#
# See LICENSE for more details.
#
# Copyright (c) 2026 ScyllaDB

"""Format the output of ``git range-diff`` as a pull request comment.

The ``pr-range-diff`` workflow runs this script from ``master``. It reads
``range-diff.txt``, writes ``comment.md``, and writes the full text to the job
summary when the comment is cut. Environment: ``REPO_URL``, ``RUN_URL``,
``OLD_HEAD``, ``NEW_HEAD``, ``GITHUB_STEP_SUMMARY``.
"""

import html
import os
import re
import subprocess
import sys
from collections.abc import Callable
from dataclasses import dataclass, field

# A comment is capped at 65536 characters. A longer comment is cut and links
# to the job summary, which is capped at 1 MiB.
COMMENT_LIMIT = 60000
SUMMARY_LIMIT = 1000000

# Commit pair lines look like "1:  abc1234 ! 1:  def5678 title", with the
# numbers padded to a common width. Each other line is the diff of the pair
# above, indented by four spaces, so a line quoted in it (say, from a commit
# message) cannot pass for a pair line.
PAIR = re.compile(r"^ {0,3}(-|\d+):\s+(-+|[0-9a-f]+) ([<>=!])\s+(-|\d+):\s+(-+|[0-9a-f]+) (.*)$")

LABEL = {"!": "**modified**", ">": "**new**", "<": "**dropped**"}


@dataclass
class Commit:
    pos: str
    sha: str
    status: str
    title: str
    diff: list[str] = field(default_factory=list)


@dataclass
class Block:
    """Lines of the comment. Only a section has a body, which is what gets cut."""

    head: list[str]
    body: list[str] = field(default_factory=list)
    tail: list[str] = field(default_factory=list)


def git_title(sha: str) -> str:
    return subprocess.run(
        ["git", "-C", "repo", "log", "-1", "--format=%s", sha], capture_output=True, text=True, check=True
    ).stdout.strip()


def parse(text: str, title_of: Callable[[str], str]) -> list[Commit]:
    commits = []
    for line in text.splitlines():
        if m := PAIR.match(line):
            dropped = m[3] == "<"
            sha = m[2] if dropped else m[5]
            # The title on a pair line is the title of the old commit. A
            # modified commit shows the title of its new version.
            title = title_of(sha) if m[3] == "!" else m[6]
            commits.append(Commit(pos=m[1] if dropped else m[4], sha=sha, status=m[3], title=title))
        elif commits:
            # Without the indent, the outer +/- is in the first column, where
            # the diff highlighting of GitHub looks for it.
            commits[-1].diff.append(line[4:])
    return commits


def md(text: str) -> str:
    """Escape Markdown in a title of the PR author, so it adds no link, image, or mention."""
    return re.sub(r"([\\`*_\[\]()<>#!|~])", r"\\\1", text).replace("@", "@\u200b")


def fence(lines: list[str]) -> str:
    """Return a fence longer than each backtick run in the lines, so no line closes it."""
    return "`" * max([3] + [len(run) + 1 for line in lines for run in re.findall(r"`+", line)])


def blocks_of(commits: list[Commit], repo: str) -> list[Block]:
    total = sum(c.status != "<" for c in commits)
    # Only the commits that changed are listed. Their positions still tell
    # where they are in the series.
    blocks = []
    for c in commits:
        if c.status == "=":
            continue
        pos = "–" if c.status == "<" else f"{c.pos}/{total}"
        blocks.append(Block([f"- `{pos}` {LABEL[c.status]}: [{md(c.title)}]({repo}/commit/{c.sha})"]))
    if not blocks:
        blocks.append(Block(["Rebased only; no commit changed."]))
    blocks.append(Block([""]))
    for c in commits:
        if c.status != "!":
            continue
        # Code lines of the patch added or removed between the two versions,
        # not the context lines that come and go with a hunk.
        changed = sum(line[:2] in ("++", "+-", "-+", "--") for line in c.diff)
        title = html.escape(c.title).replace("@", "@\u200b").replace("#", "#\u200b")
        f = fence(c.diff)
        # Collapsed, so the comment stays short. The heading tells how much is inside.
        blocks.append(
            Block(
                [
                    f"<details><summary><b>{c.pos}/{total} {title}</b> ({changed} lines changed)</summary>",
                    "",
                    f + "diff",
                ],
                c.diff,
                [f, "</details>", ""],
            )
        )
    return blocks


def size(lines: list[str]) -> int:
    return sum(len(line.encode()) + 1 for line in lines)


def render(header: list[str], blocks: list[Block], limit: int, notice: str) -> str:
    """Render up to limit bytes, with room for the notice.

    The block that does not fit is cut. A section keeps as much of its diff as
    fits, and still closes its fence and <details>. A list entry is dropped.
    """
    lines, room = list(header), limit - size(header) - size([notice])
    for block in blocks:
        whole = block.head + block.body + block.tail
        if size(whole) <= room:
            lines += whole
            room -= size(whole)
            continue
        room -= size(block.head + block.tail)
        if block.body and room > 0:
            kept = []
            for line in block.body:
                room -= len(line.encode()) + 1
                if room < 0:
                    break
                kept.append(line)
            lines += block.head + kept + block.tail
        lines.append(notice)
        break
    return "\n".join(lines) + "\n"


def format_comment(
    range_diff: str, repo: str, old: str, new: str, run_url: str, title_of: Callable[[str], str]
) -> tuple[str, str | None]:
    """Return the comment and, when the comment is cut, the full text for the job summary."""
    header = [
        f"### Changes since previous version ([`{old[:10]}`]({repo}/commit/{old}) → [`{new[:10]}`]({repo}/commit/{new}))",
        "",
    ]
    blocks = blocks_of(parse(range_diff, title_of), repo)
    full = render(header, blocks, SUMMARY_LIMIT, "_Truncated; the full range-diff is in the workflow log._")
    if len(full.encode()) <= COMMENT_LIMIT:
        return full, None
    cut = render(header, blocks, COMMENT_LIMIT, f"_Truncated; the full range-diff is in the [job summary]({run_url})._")
    return cut, full


def main() -> int:
    with open("range-diff.txt", encoding="utf-8") as f:
        range_diff = f.read()
    env = os.environ
    comment, summary = format_comment(
        range_diff, env["REPO_URL"], env["OLD_HEAD"], env["NEW_HEAD"], env["RUN_URL"], git_title
    )
    if summary is not None:
        with open(env["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as f:
            f.write(summary)
    with open("comment.md", "w", encoding="utf-8") as f:
        f.write(comment)
    return 0


if __name__ == "__main__":
    sys.exit(main())
