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

"""Tests for the range-diff comment formatter of .github/workflows/pr-range-diff.yaml."""

import importlib.util
import subprocess
from pathlib import Path

import pytest

SCRIPT_PATH = Path(__file__).parents[2] / ".github" / "scripts" / "pr_range_diff_comment.py"

spec = importlib.util.spec_from_file_location("pr_range_diff_comment", SCRIPT_PATH)
rdc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rdc)

REPO = "https://github.com/o/r"
OLD = "a" * 40
NEW = "b" * 40
RUN = "https://github.com/o/r/actions/runs/7"
HEADER = (
    f"### Changes since previous version ([`{OLD[:10]}`]({REPO}/commit/{OLD}) → [`{NEW[:10]}`]({REPO}/commit/{NEW}))"
)

MODIFIED = """\
1:  1111111 = 1:  2222222 fix(a): keep this commit
2:  3333333 ! 2:  4444444 fix(b): old title
    @@ sdcm/b.py: def f():
     -    return 1
     +    return 2
    -+    pass
    ++    raise ValueError
3:  5555555 < -:  ------- fix(c): drop this commit
-:  ------- > 3:  6666666 fix(d): add this commit
"""


def new_titles(sha):
    """Return the title of the new version of a modified commit."""
    return {"4444444": "fix(b): new title"}[sha]


def comment_of(range_diff, title_of=new_titles):
    """Format a range-diff with the test heads."""
    return rdc.format_comment(range_diff, REPO, OLD, NEW, RUN, title_of)


def test_lists_only_changed_commits_with_the_new_title_of_a_modified_commit():
    """The list skips equal commits, and a modified commit shows its new title."""
    comment, summary = comment_of(MODIFIED)

    assert summary is None
    assert comment.splitlines()[:6] == [
        HEADER,
        "",
        f"- `2/3` **modified**: [fix\\(b\\): new title]({REPO}/commit/4444444)",
        f"- `–` **dropped**: [fix\\(c\\): drop this commit]({REPO}/commit/5555555)",
        f"- `3/3` **new**: [fix\\(d\\): add this commit]({REPO}/commit/6666666)",
        "",
    ]
    assert "keep this commit" not in comment


def test_collapses_the_diff_of_a_modified_commit_without_its_indent():
    """A modified commit gets a collapsed diff with the outer +/- in the first column."""
    comment, _ = comment_of(MODIFIED)

    assert "<details><summary><b>2/3 fix(b): new title</b> (2 lines changed)</summary>" in comment
    assert (
        "```diff\n@@ sdcm/b.py: def f():\n -    return 1\n +    return 2\n-+    pass\n++    raise ValueError\n```\n</details>"
        in comment
    )


def test_says_rebased_only_when_no_commit_changed():
    """A force-push that only rebases gets one line."""
    comment, summary = comment_of("1:  1111111 = 1:  2222222 fix(a): same\n")

    assert comment == f"{HEADER}\n\nRebased only; no commit changed.\n\n"
    assert summary is None


def test_reads_the_title_only_of_modified_commits():
    """Only a modified commit needs its title from git."""
    asked = []

    def title_of(sha):
        asked.append(sha)
        return "fix(b): new title"

    comment_of(MODIFIED, title_of)

    assert asked == ["4444444"]


def test_a_quoted_pair_line_in_a_diff_is_not_a_commit():
    """An indented line that looks like a pair line stays in the diff."""
    range_diff = MODIFIED.replace("    ++    raise ValueError\n", "    ++1:  7777777 ! 1:  8888888 fix(x): quoted\n")

    comment, _ = comment_of(range_diff)

    assert "8888888)" not in comment
    assert comment.count("**modified**") == 1


@pytest.mark.parametrize(
    "title, listed, summary",
    [
        pytest.param(
            "fix: [link](https://e.vil) ![img](x)",
            r"fix: \[link\]\(https://e.vil\) \!\[img\]\(x\)",
            "fix: [link](https://e.vil) ![img](x)",
            id="link-image",
        ),
        pytest.param("fix: ping @someone", "fix: ping @\u200bsomeone", "fix: ping @\u200bsomeone", id="mention"),
        pytest.param(
            "fix: <img src=x> #123",
            r"fix: \<img src=x\> \#123",
            "fix: &lt;img src=x&gt; #\u200b123",
            id="html-issue-ref",
        ),
    ],
)
def test_escapes_titles_of_the_author(title, listed, summary):
    """A title adds no link, image, HTML, mention, or issue link."""
    comment, _ = comment_of(MODIFIED, lambda sha: title)

    assert f"**modified**: [{listed}]({REPO}/commit/4444444)" in comment
    assert f"<summary><b>2/3 {summary}</b>" in comment


def test_fence_is_longer_than_each_backtick_run_in_the_diff():
    """A backtick run in the diff does not close the fence."""
    range_diff = MODIFIED.replace("raise ValueError", "x = '````'")

    comment, _ = comment_of(range_diff)

    assert "`````diff\n" in comment
    assert "\n`````\n</details>" in comment


LONG = "1:  3333333 ! 1:  4444444 fix(b): old title\n    @@ sdcm/b.py\n" + "".join(
    f"    ++    line_{i} = {'x' * 80}\n" for i in range(1000)
)


def test_cuts_a_long_comment_and_keeps_the_full_text_for_the_job_summary():
    """A long comment is cut, closes its blocks, and links to the job summary."""
    comment, summary = comment_of(LONG)

    assert len(comment.encode()) <= rdc.COMMENT_LIMIT
    assert comment.endswith(f"```\n</details>\n\n_Truncated; the full range-diff is in the [job summary]({RUN})._\n")
    assert "line_999 " in summary
    assert "line_999 " not in comment


@pytest.mark.parametrize(
    "blocks, limit",
    [
        pytest.param([rdc.Block(["- one"]), rdc.Block(["- two"]), rdc.Block([""])], 13, id="list-entry-dropped"),
        pytest.param([rdc.Block(["- one"]), rdc.Block(["<d>"], ["body"], ["</d>"])], 14, id="section-without-room"),
    ],
)
def test_render_ends_at_the_first_block_that_does_not_fit(blocks, limit):
    """A block with no room is left out, and the notice follows the last block that fits."""
    assert rdc.render(["H"], blocks, limit, "N") == "H\n- one\nN\n"


def set_env(monkeypatch, tmp_path, old, new):
    """Set the environment of the Format step."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("REPO_URL", REPO)
    monkeypatch.setenv("RUN_URL", RUN)
    monkeypatch.setenv("OLD_HEAD", old)
    monkeypatch.setenv("NEW_HEAD", new)
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(tmp_path / "summary.md"))


def test_main_appends_the_full_text_of_a_cut_comment_to_the_job_summary(tmp_path, monkeypatch):
    """main() writes the cut comment, and appends the full text to the job summary."""
    (tmp_path / "range-diff.txt").write_text(LONG)
    (tmp_path / "summary.md").write_text("earlier step\n")
    monkeypatch.setattr(rdc, "git_title", new_titles)
    set_env(monkeypatch, tmp_path, OLD, NEW)

    assert rdc.main() == 0

    comment = (tmp_path / "comment.md").read_text()
    summary = (tmp_path / "summary.md").read_text()
    assert comment.endswith(f"[job summary]({RUN})._\n")
    assert summary.startswith(f"earlier step\n{HEADER}\n")
    assert "line_999 " in summary


def test_main_writes_the_comment_from_a_real_range_diff(tmp_path, monkeypatch):
    """main() formats the output of git range-diff and reads the new title from the repo."""
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", "/dev/null")
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    git = ["git", "-C", str(tmp_path / "repo"), "-c", "user.name=t", "-c", "user.email=t@t"]
    subprocess.run(["git", "init", "-q", str(tmp_path / "repo")], check=True)
    (tmp_path / "repo" / "f.py").write_text("a = 1\n")
    subprocess.run([*git, "add", "f.py"], check=True)
    subprocess.run([*git, "commit", "-qm", "base"], check=True)
    (tmp_path / "repo" / "f.py").write_text("a = 1\nb = 2\n")
    subprocess.run([*git, "commit", "-qam", "fix(f): old title"], check=True)
    old = subprocess.run([*git, "rev-parse", "HEAD"], capture_output=True, text=True, check=True).stdout.strip()
    subprocess.run([*git, "reset", "-q", "--hard", "HEAD~1"], check=True)
    (tmp_path / "repo" / "f.py").write_text("a = 1\nb = 3\n")
    subprocess.run([*git, "commit", "-qam", "fix(f): new title"], check=True)
    new = subprocess.run([*git, "rev-parse", "HEAD"], capture_output=True, text=True, check=True).stdout.strip()
    range_diff = subprocess.run(
        [*git, "range-diff", "--no-color", "--creation-factor=1000", f"{old}~1..{old}", f"{new}~1..{new}"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    (tmp_path / "range-diff.txt").write_text(range_diff)
    set_env(monkeypatch, tmp_path, old, new)

    assert rdc.main() == 0

    comment = (tmp_path / "comment.md").read_text()
    assert f"**modified**: [fix\\(f\\): new title]({REPO}/commit/{new[:7]}" in comment
    assert "-+b = 2\n++b = 3" in comment
    assert not (tmp_path / "summary.md").exists()
