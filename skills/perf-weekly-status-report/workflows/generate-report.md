# Generate Weekly Performance Status Report

Step-by-step process for generating the Gmail-compatible HTML performance report.

## Input Parameters

| Parameter | Default | Description |
|-----------|---------|-------------|
| `DAYS` | 7 | Number of days to look back for runs |

## Phase 1: Collect Run Data

**Entry criteria:** Argus CLI is available and authenticated.

0. Resolve and authenticate the CLI first. Use `argus` from `PATH` (`which argus`) -- never a
   hardcoded path under someone's home directory. Then make one cheap call so the interactive
   browser login happens once, up front, rather than in the middle of the fan-out:
   ```bash
   argus run list --test-id d6ebf1a5-135f-43fc-a7ba-0716b60dfa94 --limit 1 --url https://argus.scylladb.com
   ```
   If the output says `Waiting for login...`, tell the user a browser login is needed and wait.

1. Calculate the time window (default 7 days, user can override):
   ```bash
   DAYS=${DAYS:-7}
   AFTER=$(date -d "${DAYS} days ago" +%s)
   ```

2. For each test in the registry, list runs:
   ```bash
   argus run list \
     --test-id <TEST_ID> \
     --after $AFTER \
     --limit 200 \
     --full \
     --no-cache \
     --url https://argus.scylladb.com
   ```

   Use `--no-cache` to ensure fresh data. Run status and issue linkage can change between
   refreshes (e.g., a run status updated from `failed` to `passed`, or an issue linked to a
   previously uninvestigated run).

3. Parse the JSON output. Each run object contains:
   - `id` (run UUID)
   - `scylla_version` (version string)
   - `status` (passed/failed/test_error)
   - `build_number`
   - `packages[]` (installed packages)

**Exit criteria:** JSON data collected for all 20 tests.

## Phase 1a: Ask Build Type (if not specified)

**Entry criteria:** Raw run data collected (Phase 1 complete).

If the user has not specified the build type in their prompt, ask them to choose:
1. **Master (~dev)** -- dev builds from master branch
2. **Release** -- stable release builds

Use the interactive question tool. If the user already said "release" or "master" in their prompt, skip this step.

**Exit criteria:** Build type is determined (master or release).

## Phase 2: Filter by Build Type

**Entry criteria:** Raw run data collected, build type determined.

Apply the version regex filter based on the chosen build type:

- **Master mode:** `^\d{4}\.\d+\.\d+.+dev$` -- matches `2026.3.0~dev`, `2025.2.0~dev`
- **Release mode:** `^\d{4}\.\d+\.\d+(~rc\d+)?$` -- matches `2026.2.3`, `2026.1.10` and release
  candidates such as `2026.4.0~rc3`

Example filter logic:
```python
import re

MASTER_RE = re.compile(r"^\d{4}\.\d+\.\d+.+dev$")
RELEASE_RE = re.compile(r"^\d{4}\.\d+\.\d+(~rc\d+)?$")

version_re = MASTER_RE if build_type == "master" else RELEASE_RE
filtered_runs = [run for run in all_runs if version_re.match(run.get("scylla_version") or "")]
```

Also include runs with status `"running"`.

**Exit criteria:** Only runs matching the chosen build type remain per test.

## Phase 3: Fetch Results Per Run

**Entry criteria:** Filtered runs identified (master or release).

1. For each filtered run, fetch results:
   ```bash
   argus run results \
     --run-id <RUN_ID> \
     --url https://argus.scylladb.com
   ```

2. Parse result tables. Each table has structure:
   ```json
   {
     "name": "write - 350000 - latencies",
     "status": "PASS",
     "rows": [{
       "name": "Cycle #1",
       "cells": {
         "P90 write": {"value": 1.59, "status": "PASS"},
         "P99 write": {"value": 2.21, "status": "PASS"},
         "Throughput write": {"value": 349772, "status": "UNSET"}
       }
     }]
   }
   ```

3. Skip "stalls" tables (name contains "stalls - REACTOR_STALLED") for the latency section.

**Exit criteria:** Results fetched for all master runs with non-empty data.

## Phase 4: Group and Aggregate Data

**Entry criteria:** All results fetched.

1. Parse table names into components:
   - `"write - 350000 - latencies"` -> workload=write, step=350000, type=latencies
   - `"mixed - Steady State - latencies"` -> workload=mixed, step=Steady State, type=latencies
   - `"mixed - _mgmt_repair_cli - latencies"` -> workload=mixed, step=_mgmt_repair_cli, type=latencies

2. Group by test category. The Category column of the Test Registry in SKILL.md is authoritative --
   look the test up there; the name patterns below are only a fallback:
   - **i8g Tablets** -- tests with "i8g-tablets" or "i8g-elasticity" in name
   - **i8g Vnodes** -- tests with "i8g-vnodes" in name
   - **Microbenchmarks** -- tests with "microbenchmark" in name

3. Compute full version with build date and revision hash for display:
   ```python
   def get_full_version(run):
       """e.g. 2026.3.0.dev.20260612.91ada5517d59"""
       for pkg in run.get("packages", []):
           if pkg.get("name") == "scylla-server-target":
               ver = pkg["version"].replace("~", ".")
               date = pkg.get("date", "")
               rev = pkg.get("revision_id", "")
               parts = [ver]
               if date:
                   parts.append(date)
               if rev:
                   parts.append(rev)
               return ".".join(parts)
       return run.get("scylla_version", "").replace("~", ".")
   ```

4. Important: Each run covers a single workload. Build a mapping of test_name -> workload -> [run entries].
   This means the Argus link for each workload points to the run that produced that workload's results.

5. **Runs with an empty results array still need a workload.** A `test_error` run that died during
   provisioning has no tables, so step 1 cannot classify it -- and skipping it would hide most of a
   bad week. Recover the workload from Jenkins:

   ```bash
   # run object carries build_id + build_number
   # Jenkins MCP: get_build_parameters(fullname=<build_id>, number=<build_number>)
   # -> sub_tests = ["test_read_gradual_increase_load", "test_write_gradual_increase_load"]
   ```

   Sub-tests run sequentially, one Argus run each. Sort that build's runs by `start_time` and zip
   positionally against `sub_tests`. Validate against the runs in the same build that *do* have
   tables -- their table-name workload must match their assigned position; if not, report the
   ambiguity instead of guessing.

   Then find the failure cause using `argus run events`:

   ```bash
   argus run events --run-id <RUN_UUID> --url https://argus.scylladb.com
   ```

   This returns CRITICAL/ERROR events. Look for `CapacityReservationError` in the message text.
   This is more reliable than Jenkins console output, which often requires authentication (403).

6. **Drop every manually triggered re-run.** Exclude runs whose `started_by` (from
   `argus run get --full`, not `run list`) is `avi` -- ad-hoc re-runs kicked off during an
   investigation, not the scheduled weekly result. Confirm the classification against Jenkins
   build causes before relying on it:

   ```bash
   curl -s -u "$JENKINS_USER:$JENKINS_TOKEN" \
     "https://jenkins.scylladb.com/<job path>/<build>/api/json?tree=actions[causes[shortDescription,userId,userName]]"
   ```

   `Started by user Avi Kivity` -> manual; `Started by upstream project ".../perf-regression-trigger"`
   -> scheduled. Credentials: `KeyStore().get_json("jenkins.json")` -> `username` / `password`.

7. **Drop every CapacityReservationError run.**

   Any run whose `argus run events` output contains `CapacityReservationError` is excluded from the
   report entirely -- from the Overview and from the Summary counts. It does not matter whether it was re-run, or whether the re-run also failed:
   these runs died in AWS provisioning and say nothing about ScyllaDB.

   Drop `aborted` runs the same way when the same workload was re-run in a later build (a cancelled
   sub-test that was retried). Keep a count of everything excluded -- you report it to the user in
   Phase 5a, but the report itself stays silent about it.

8. **Resolve the error threshold for every failed metric.** See "Error Thresholds" in SKILL.md.
   For each run with a failed table, read `config_files` + `scm_revision_id` from
   `argus run get --full`, then at that revision (`git show <sha>:<path>` -- the perf jobs run
   `branch-perf-v17`, not the checked-out branch):

   - load `latency_decorator_error_thresholds` from `defaults/test_default.yaml` (this is where the
     per-workload `default` block with `P99 <op>: fixed_limit: 10` lives),
   - deep-merge each `latency-decorator-error-thresholds-*.yaml` from `config_files` on top,
   - resolve the step as `merged[workload]["default"] | merged[workload].get(step, {})` and read
     `[metric]["fixed_limit"]`.

   Reading only the test-specific file is the classic mistake -- steps it does not mention
   (e.g. the i8g `1500000` read step) then look like they have no threshold, when they inherit 10 ms.

9. **Badge the run's real Argus status; let the run status, not the tables, decide it.** Map
   `passed` -> PASSED, `failed` -> FAILED, `test_error` -> ERROR (orange -- never folded into
   FAILED; the two mean different things), `running` -> RUNNING (its own Summary line), `aborted` ->
   excluded when the workload was re-run later, otherwise ABORTED. A run Argus marks `passed` stays
   PASSED even if one of its result tables reports FAIL/ERROR -- those were reviewed and dismissed.

10. **Keep only the latest run per (version, test, workload)** for the Overview. Earlier attempts are
    neither shown nor counted; the Summary's note line -- how many scheduled runs actually ran and
    how many of those failed -- is the only place they are accounted for.

**Exit criteria:** Data organized by category > test > workload > step. Every run in the window is
accounted for -- including those with zero result tables. CapacityReservationError runs are marked
for exclusion, thresholds are resolved, and each workload has one latest run selected.

## Phase 4a: Collect Issues

**Entry criteria:** Filtered runs identified (from Phase 2).

1. For each run with status `failed` or `test_error`, fetch linked issues. **Collect from every such
   run that survived the exclusions, including ones superseded by a later attempt** -- an issue
   linked to a failure a later run cleared is still an issue the week hit, and the New / Reproduced
   tables are the week's issue ledger rather than a per-row index. They may therefore name a ticket
   with no matching FAILED row in the Overview; say so in your summary to the user instead of
   dropping it.
   ```bash
   argus issue list \
     --run-id <RUN_ID> \
     --url https://argus.scylladb.com
   ```

2. Each issue object contains:
   ```json
   {
     "key": "<PROJECT>-<NUMBER>",
     "subtype": "jira",
     "title": "<issue summary text>",
     "state": "<state>",
     "url": "https://scylladb.atlassian.net/browse/<PROJECT>-<NUMBER>"
   }
   ```
   The array may contain zero, one, or many issues of any Jira project.

3. De-duplicate issues by `key` (same issue may appear on multiple runs).

4. **Classification: New vs Reproduced -- look it up, don't ask**

   Fetch each issue from Jira via the Atlassian MCP `getJiraIssue` tool with
   `fields: ["summary","status","created","updated","resolution"]`, then compare `created` to the
   report window:
   - `created` **inside** the window -> **New Issues - Regression**
   - `created` **before** the window -> **Reproduced Issues**

   `status` / `resolution` fill the State column. `updated` supports any "no progress since last
   week" claim -- verify it rather than asserting it. Only fall back to asking the user if Jira is
   unreachable.

5. **If `argus issue list` returns `[]` for every failed run** -- which is common, since linking runs
   to tickets is manual -- do not report "no issues". Ask the user whether a known ticket covers the
   failure, then confirm that ticket's `created` date via Jira as above. State in your summary that
   the attribution came from the user, not from Argus.

6. Store the classification for use in the HTML report generation.

7. **Mark unlinked failures in the Overview.** A FAILED run (run status `failed` or `test_error`)
   with no linked issue gets `Investigation in progress` in its Issues column instead of a Jira
   link -- italic amber (`#fd7e14`). There is no separate section for these; the marker sits in the
   row so the reader sees linked and unlinked failures side by side.

   Only rows that reach the Overview can be marked, i.e. the latest run per version/test/workload,
   so a failure already superseded by a later run is never marked. Still print the full list of
   unlinked failures to the user in Phase 5a.

   **Important:** Issue linkage in Argus is manual and may change between data refreshes. When
   re-collecting data, always use `--no-cache` on `argus issue list` calls. A run that was previously
   unlinked may now have an issue -- drop the marker for it.

**Exit criteria:** Issues collected and classified as new vs reproduced from Jira creation dates
(user consulted only for unlinked failures or if Jira is unreachable).

## Phase 5: Generate HTML Report

**Entry criteria:** Data grouped and aggregated.

1. Generate the HTML file with these sections:
   - Header (solid navy background `#1a237e`, title, date range). Subtitle text varies by build type: "Master (~dev) builds only" or "Release builds only".
   - Summary box. **Counts follow the Overview rows: the latest run per version, test and workload.** Total must equal Passed + Failed/Error + Running. Exclude manual re-runs, CapacityReservationError runs and aborted-then-re-run runs from the counts. List only the versions whose results are reported, one per line, each with its test count -- these add up to Total Tests. Add a note line giving the number of scheduled runs actually executed and how many failed.
   - "Issues Found in the Runs" (warning banner; optional hierarchical summary. Previously called "Conclusion")
   - New Issues - Regression (issues created during the period, if any)
   - Reproduced Issues (pre-existing issues seen again this week)
   - Test Overview, one table per version (Cause and Issues columns, Argus link per row)

   The report ends after the Test Overview. There is no Detailed Results section.

   **"Issues Found in the Runs" section** (between Summary and Overview):
   - Heading "Issues Found in the Runs" must use same style as "Summary" heading: `font-size:16px;font-weight:bold;padding-bottom:10px;`
   - **Warning banner** (optional): After collecting all issues from failed runs, present the
     de-duplicated list to the user and ask which issues (if any) should be highlighted in a
     warning banner. If the user selects issues, render a banner stating those issues had no
     updates during the report period. If the user selects none, omit the banner entirely.
     Banner markup:
     ```html
     <table width="100%" cellpadding="0" cellspacing="0" border="0" style="margin-bottom:10px;"><tr>
     <td bgcolor="#fff3cd" style="background-color:#fff3cd;border:2px solid #dc3545;padding:8px 12px;font-family:Arial,Helvetica,sans-serif;font-size:13px;color:#dc3545;font-weight:bold;">
     &#9888; No updates on {issue_keys} during last week.
     </td></tr></table>
     ```
     This banner uses yellow background with red border and red bold text to stand out visually.
   - The warning banner is the required content. The **hierarchical bullet-point summary is optional**
     and usually omitted -- both reference renderings are banner-only, since the Cause and Issues
     columns already carry the per-test detail. Add bullets only when the week needs narrative the
     table cannot express. When you do:
   - Structure uses two levels:
     - **Top-level items**: Test name in bold, prefixed with `- ` (indented 15px from left)
     - **Sub-items**: Specific observations, prefixed with `&#8226;` bullet (indented 30px from left)
   - Each top-level item and sub-item is rendered as its own table row
   - **Version numbers must be bold** in sub-items (e.g., `<b>2026.2.3</b>`)
   - Include: which workloads failed/passed for each test, specific failure details (metric, value)
   - Do NOT mention CapacityReservationError runs -- they are excluded from the report entirely. If a test only had CapacityReservationError runs, omit it from this section too.
   - Do NOT mention registered tests with no runs
   - Example output structure:
     ```
     - predefined-throughput-steps-i8g-tablets:
       * write workload failed with P99 latency regression at 600K op/s step (225.44ms).
       * Read workload failed with P99 spike at 1.5M op/s step (8933.87ms).
       * Mixed and read_disk_only workloads passed.
     - Microbenchmark:
       * write tests (arm64 and x86_64) both failed with ERROR on instructions_per_op (~8% regression).
       * Read tests passed on both architectures.
     ```
   - Render in a white-background box with border
   - **CRITICAL: Before saving the report, print the generated section text to the user and ask them to confirm or provide edits.** Wait for user response. If the user provides changes, incorporate them. Only then write the final HTML file.

2. **Test Overview table structure:**
   - Columns: Category | Test | Workload | Status | Cause | Issues | Link (NO version column, NO Runs column)
   - Group by category first, then test, then workload
   - Category shown only on first row of that category (empty on subsequent)
   - Test shown only on first workload row for that test (empty on subsequent)
   - Each run covers a single workload; show **one row per workload -- the latest run**
   - **Microbenchmarks**: Use "-" as workload since they don't have separate workload results
   - Status column: just the status badge (PASSED/FAILED/ERROR) -- no counts
   - Cause column: the failed metric, step, measured value and configured threshold, e.g.
     `Throughput read ERROR at unthrottled step (571,128 op/s, threshold 580,000 op/s)`.
     **Several failed metrics -> one per line, `<br>`-separated, never joined with `;`.**
     Empty on PASSED rows.
   - Issues column: linked Jira keys as clickable links, comma-separated. A FAILED row with no
     linked issue shows `<i style="color:#fd7e14;">Investigation in progress</i>` instead. PASSED
     rows with no issue stay empty.
   - Link column: Argus link to the specific run for that workload
   - Full Scylla version is displayed in the Summary and above each per-version table. Group by the
     FULL version -- on master too, where one `~dev` version spans several builds a week. No Version
     column: the per-version heading carries it.

   **Important**: When fetching results for microbenchmark runs, if no workload-specific tables are found (e.g., no "workload - step - latencies" tables), treat the entire results array as belonging to workload="-". This ensures microbenchmarks appear in the overview table.

3. **No "Detailed Results" section.** The Cause column carries the failure detail and each row's
   Argus link carries the rest, so the report ends after the Test Overview tables. Do not emit
   Failed Results or Max Throughput tables.

4. Key HTML rules for Gmail compatibility:
   - **Copy the table markup from [references/html-template.md](../references/html-template.md) -- do not invent your own.**
     Data tables there use `border="1"` on the table plus an explicit `border:1px solid #dee2e6` on
     every `<th>`/`<td>`. CSS-only borders (e.g. `border-bottom` on a cell of a `border="0"` table)
     get stripped, and the table renders as unaligned floating text with no gridlines.
   - All styles inline: `style="..."` on each element
   - Use `<table>` for layout, not CSS grid/flex
   - Badges: one-cell table with `bgcolor` on the `<td>` (see rule 5) -- not a bare `<span>`
   - Dark header row (`bgcolor="#343a40"`, white bold text), alternating row backgrounds
     (`#ffffff` / `#f8f9fa`) with `bgcolor` set on each cell
   - No `<style>` tags, no `class` attributes, no `border-radius`
   - Content table width: `width="950"`; inner tables at `width="100%"`
   - Font-family: Arial,Helvetica,sans-serif on each cell
   - Always use `bgcolor` attribute alongside `background-color` style

5. Status badge format -- `bgcolor` on a real `<td>`, so white text can never land on a
   white background if the CSS background is stripped:
   ```html
   <table cellpadding="0" cellspacing="0" border="0" style="border-collapse:collapse;"><tr>
     <td bgcolor="#28a745" align="center" style="background-color:#28a745;padding:3px 10px;font-size:11px;font-weight:bold;color:#ffffff;font-family:Arial,Helvetica,sans-serif;">PASSED</td>
   </tr></table>
   ```

6. Color scheme:
   - Passed: `#28a745` (green)
   - Failed: `#dc3545` (red)
   - Error: `#fd7e14` (orange)
   - No runs: `#6c757d` (gray)

**Exit criteria:** "Issues Found in the Runs" text printed to user and confirmed/edited. Issues classified (from Jira `created` dates; user asked only if Jira is unreachable). File `perf-weekly-status-report.html` written outside the SCT repo and renderable in a browser.

### Verify the rendering, don't assume it

Open the generated file in a browser and look at it before drafting any email. A `file://` URL may be
blocked by browser-automation tooling; serve it over loopback instead:

```bash
cd <output-dir> && python3 -m http.server 8791 --bind 127.0.0.1
# then screenshot http://127.0.0.1:8791/perf-weekly-status-report.html and stop the server
```

Check specifically that every data table shows gridlines and that each status badge shows coloured
fill behind white text -- these are the two things that break when the markup drifts from
`references/html-template.md`.

## Phase 5b: Email Draft (Optional)

Only when the user asks for an email draft.

1. Find the previous week's message to reuse its audience -- search Gmail for
   `subject:"Weekly performance status"` and take the most recent thread.
2. Reuse that message's recipients exactly (check `cc`/`bcc` too, not just `to`).
3. Subject follows the series format: `Weekly performance status, MM/DD/YYYY` (the report end date).
4. Match the established header wording so the series stays consistent:
   `ScyllaDB Enterprise - Performance Weekly Status` / `Period: YYYY-MM-DD to YYYY-MM-DD | Master (~dev) builds only`.
5. Pass the report HTML as the draft's `htmlBody`, **and** supply a plain-text `body` that carries the
   same Summary / Issues / Overview content -- some clients show only the text alternative.
6. **Create a draft only. Never send.** Sending on the user's behalf needs explicit per-message
   consent, and this report goes to a wide internal audience.

> **Cost note:** the draft tool takes inline content only, so the whole HTML is retyped as a tool
> argument. Keep the generated HTML lean -- set `font-family` once on the outer table rather than
> repeating it on all ~80 cells -- or the draft call becomes slow and expensive.

## Phase 5a: Issues Review (Interactive)

**Entry criteria:** HTML report content is ready to be generated (all data collected and processed, issues collected from Phase 4a).

Before writing the final HTML file, the agent MUST perform THREE interactive steps:

### Step 1: "Issues Found in the Runs" Review

1. Print the auto-generated bullet points to the user in plain text format (hierarchical structure)
2. Also print the list of **unlinked failures** (FAILED runs with no linked issue, including cause) -- these are the rows that will carry the `Investigation in progress` marker
3. Report how many runs were excluded as manual re-runs (`started_by = avi`), CapacityReservationError
   or aborted-and-re-run, and name any test whose `argus run results` endpoint errored out
4. Ask the user to confirm the wording or provide edits, and to investigate the unlinked failures
5. Wait for user response
6. If the user approves: proceed to Step 2
7. If the user provides changes: incorporate the edits

Example interaction:
```
Here is the generated "Issues Found in the Runs" section for the report:

- predefined-throughput-steps-i8g-tablets:
  * write workload failed with P99 latency regression at 600K op/s step (225.44ms).
  * Read workload failed with P99 spike at 1.5M op/s step (8933.87ms).
  * Mixed and read_disk_only workloads passed.
- Microbenchmark:
  * write tests (arm64 and x86_64) both failed with ERROR on instructions_per_op (~8% regression).
  * Read tests passed on both architectures.

Unlinked failures -- these will show "Investigation in progress" in the Issues column:

| Test | Workload | Version | Status | Cause | Link |
|------|----------|---------|--------|-------|------|
| predefined-throughput-steps-i8g-tablets | mixed | 2026.1.10 | FAILED | P99 read ERROR at 750,000 op/s step (812.40 ms, threshold 50 ms) | Argus |

Excluded from the report: 16 manual re-runs (started_by = avi), 7 CapacityReservationError runs, 1 aborted run that was re-run.

Would you like to use this section as-is, or would you like to edit it?
```

### Step 2: Warning Banner Selection

1. Present the de-duplicated list of all issues found on failed/errored runs
2. Ask the user which issues (if any) should be highlighted in a warning banner at the top of the section
3. Wait for user response
4. If the user selects issues: generate a warning banner stating those issues had no updates during the report period
5. If the user selects none (or there are no issues): omit the warning banner entirely

Example interaction:
```
I found the following issues linked to failed runs:

1. SCYLLADB-2353: Tablet load-balancer oscillation causes P99 latency explosion...
2. SCYLLADB-3459: Oversized allocation (262144 bytes) in circular_buffer...

Which of these issues (if any) should be highlighted in a warning banner
stating they had no updates this week? Provide the keys (e.g., "SCYLLADB-2353, SCYLLADB-3459"),
or "none" to skip the banner.
```

### Step 3: Issue Classification

1. Present the de-duplicated list of all issues found on failed/errored runs
2. Ask the user to identify which issues are **new** (Jira ticket created during the report period)
3. Wait for user response
4. Classify accordingly:
   - Issues identified as new → "New Issues - Regression" section
   - Remaining issues → "Reproduced Issues" section

Example interaction:
```
I found the following issues linked to failed runs:

1. PROJECT-123: <issue title>
2. PROJECT-456: <issue title>
3. PROJECT-789: <issue title>

Which of these are NEW issues (Jira ticket created this week)?
Please provide the keys (e.g., "PROJECT-789"), or "none" if all are reproduced.
```

This ensures the user has final control over the section wording, warning banner, and issue classification before they appear in the report.

## Phase 6: Verify Output

**Entry criteria:** HTML file generated.

1. Check file exists and has reasonable size (>5KB for a real report)
2. Verify no `<style>` tags present (Gmail would strip them)
3. Verify no `class=` attributes present
4. Verify no `border-radius` (Gmail strips it)
5. Verify `width="950"` is used for the main content table
6. Verify `bgcolor` attributes present alongside `background-color`
7. Verify overview table DOES contain Argus links in Link column
8. Verify overview table has columns: Category | Test | Workload | Status | Cause | Issues | Link (no Runs column, no Version column)
9. Verify overview Status column shows just badge (PASSED/FAILED/ERROR) -- no counts
10. Verify each Cause cell states value AND threshold, with multiple metrics on separate lines (`<br>`), and is empty on PASSED rows
11. Verify no Cause reads "no threshold" -- an unlisted step inherits the 10 ms P99 default from `defaults/test_default.yaml`
12. Verify microbenchmarks appear in overview with "-" as workload
13. Verify Summary lists the full version(s) with build date and revision hash
14. Verify per-workload Argus links use `/test/` (singular), not `/tests/` (plural)
15. Verify the report contains NO "Detailed Results" section (`grep -c 'Detailed Results'` must be 0)
16. Verify every badge matches the run's real Argus status -- no `test_error` rendered as FAILED, no
     `passed` run shown as FAILED, no `running`/`aborted` run silently shown as PASSED
17. Verify "Issues Found in the Runs" text was shown to user before final save
18. Verify it uses hierarchical format (bold test names + indented sub-bullets)
19. Verify issues are split into "New Issues - Regression" and "Reproduced Issues" sections
20. Verify issues were classified from Jira `created` dates (user asked only for unlinked failures)
21. Verify report is NOT placed inside the SCT repository
22. Verify every data table has `border="1"` plus per-cell `border:1px solid #dee2e6` (no CSS-only borders)
23. Verify status badges use `bgcolor` on a `<td>`, not a bare `<span>` (`grep -c '<span[^>]*background-color'` must be 0)
24. Verify the page was actually opened in a browser and the tables/badges checked visually
25. Verify every run in the window is accounted for, including runs with zero result tables
26. Verify no CapacityReservationError run appears anywhere, including in the counts
     (`grep -ci capacityreservation` must be 0)
27. Verify FAILED rows with no linked issue show `Investigation in progress` in the Issues column,
     and that the report has NO separate "Failed, investigation in progress" section
28. Verify no run whose `started_by` is `avi` appears anywhere, including in the counts
29. Verify test_error causes are determined via `argus run events`, not Jenkins console
30. Verify the list of unlinked failures was printed to user during the review step
31. Compare the rendering against the matching example --
     [release](../references/perf-weekly-status-report-release-example.html) or
     [master](../references/perf-weekly-status-report-master-example.html). Treat them as references
     for markup and section order, not for which conditional sections a given week has: the release
     example carries no `Investigation in progress` marker because every failure there was linked,
     and a week with no new tickets carries no "New Issues - Regression" table.

**Exit criteria:** Report is ready for email distribution.

## Phase 7: Refresh the Trends Dashboard

**Entry criteria:** Phase 6 passed. Claude Code only; on other agents skip this phase and say so.

Follow [update-trends-dashboard.md](update-trends-dashboard.md). It reuses the `argus` login and the
`$OUT` directory from this run and refreshes one dashboard holding both master and release views,
whichever build type this email covered.

**Exit criteria:** the dashboard shows today's fetch date, and its link is in the summary to the user.

## Complete Example Command Sequence

```bash
# OUT = any directory outside the repo (agent scratchpad, or $HOME)
OUT=${OUT:-$HOME/perf-weekly}
mkdir -p "$OUT"

# 0. Resolve + authenticate the CLI (one cheap call, so the browser login happens up front)
which argus
argus run list --test-id d6ebf1a5-135f-43fc-a7ba-0716b60dfa94 --limit 1 \
  --url https://argus.scylladb.com >/dev/null

# 1. Set time window (default 7 days, override with DAYS=14 etc.)
DAYS=${DAYS:-7}
AFTER=$(date -d "${DAYS} days ago" +%s)

# 2. Collect data for one test (repeat for all 20)
argus run list \
  --test-id d6ebf1a5-135f-43fc-a7ba-0716b60dfa94 \
  --after $AFTER \
  --limit 200 \
  --full \
  --url https://argus.scylladb.com > "$OUT/runs.json"

# 3. Filter master (~dev) versions (in Python/jq)
# Keep only runs where scylla_version matches ^\d{4}\.\d+\.\d+.+dev$
# Expect most of the 20 tests to yield zero master runs -- that is normal.

# 4. Fetch results per filtered run
argus run results \
  --run-id <RUN_ID> \
  --url https://argus.scylladb.com > "$OUT/results.json"

# 4b. For runs whose results are empty (test_error), recover the workload from Jenkins
#     sub_tests order (build_id + build_number on the run object).
#     Determine error cause via argus run events (not Jenkins console):
argus run events \
  --run-id <RUN_ID> \
  --url https://argus.scylladb.com
#     Look for CapacityReservationError in event messages -- any run that has it is
#     dropped from the report entirely (all sections AND the counts).
#     A FailedResultEvent names the failing table, which also gives the workload when
#     `argus run results` errors out server-side for that test.

# 4c. Resolve error thresholds at the run's own SCT revision (jobs run branch-perf-v17):
argus run get --run-id <RUN_ID> --full --url https://argus.scylladb.com   # config_files + scm_revision_id
git -C <sct-repo> show <scm_revision_id>:defaults/test_default.yaml    # per-workload `default` block (P99 = 10 ms)
git -C <sct-repo> show <scm_revision_id>:configurations/performance/latency-decorator-error-thresholds-<...>.yaml
#     Effective limit = merged[workload]["default"] | merged[workload].get(step, {})

# 5. Fetch issues for failed/errored runs (often returns [] -- linking is manual)
argus issue list \
  --run-id <RUN_ID> \
  --url https://argus.scylladb.com

# 6. Generate HTML report (output to $OUT, NOT to repo)
# - Ask user to confirm "Issues Found in the Runs" text + the list of unlinked failures
# - Report how many runs were excluded (manual avi re-runs / CapacityReservationError / aborted-and-re-run)
# - Classify issues from Jira `created` dates (Atlassian MCP getJiraIssue)
# - Write "$OUT/perf-weekly-status-report.html"

# 7. Verify rendering before drafting any email
cd "$OUT" && python3 -m http.server 8791 --bind 127.0.0.1   # screenshot, then stop
```
