import pytest

from sdcm.utils.issues import SkipPerIssues

pytestmark = pytest.mark.integration


def test_no_existing_issue(events, params):
    """An unparsable issue reference is treated as no skip and publishes a WARNING event."""
    params.artifact_scylla_version = "2023.1.3"
    assert not SkipPerIssues(["ABC"], params)

    events_list = events.published_events

    assert events_list[-1]["message"] == "couldn't parse issue: ABC"
    assert events_list[-1]["severity"] == "WARNING"


def test_open_issues(params):
    """An open GitHub issue, given as URL or short ref, triggers a skip."""
    params.artifact_scylla_version = "2023.1.3"
    assert SkipPerIssues(
        [
            "https://github.com/scylladb/qa-tasks/issues/1613",
            "scylladb/qa-tasks#1613",
        ],
        params,
    )


def test_closed_issues(params):
    """A closed GitHub issue without a version skip label leaves the test running."""
    params.artifact_scylla_version = "2023.1.3"
    assert not SkipPerIssues(["https://github.com/scylladb/qa-tasks/issues/1614", "scylladb/qa-tasks#1614"], params)


def test_closed_issues_with_skip_tag(params):
    """A closed issue labeled sct-<branch>-skip for the running version triggers a skip."""
    params.artifact_scylla_version = "2023.1.3"
    assert SkipPerIssues(["https://github.com/scylladb/qa-tasks/issues/1615", "scylladb/qa-tasks#1615"], params)


def test_no_version(params):
    """An open issue triggers a skip when the Scylla version is unknown."""
    params.artifact_scylla_version = None
    assert SkipPerIssues(["https://github.com/scylladb/qa-tasks/issues/1613", "scylladb/qa-tasks#1613"], params)


def test_opened_issue_with_closed_issue(params):
    """An open issue triggers a skip regardless of its order next to a closed one."""
    params.artifact_scylla_version = "2023.1.3"
    assert SkipPerIssues(["scylladb/qa-tasks#1613", "scylladb/qa-tasks#1614"], params)

    assert SkipPerIssues(["scylladb/qa-tasks#1614", "scylladb/qa-tasks#1613"], params)


def test_closed_issue_with_tag_not_matching_version(params):
    """An open issue triggers a skip next to a closed issue whose skip label is for another version."""
    params.artifact_scylla_version = "2019.1.3"
    assert SkipPerIssues(["scylladb/qa-tasks#1613", "scylladb/qa-tasks#1615"], params)

    assert SkipPerIssues(["scylladb/qa-tasks#1615", "scylladb/qa-tasks#1613"], params)


def test_opened_issue_tag_not_matching_version_tag(params):
    """A closed issue whose skip label is for another version leaves the test running."""
    params.artifact_scylla_version = "2019.1.3"

    assert not SkipPerIssues(["scylladb/qa-tasks#1615"], params)


def test_closed_pull_request(params):
    """A closed pull request reference leaves the test running."""
    params.artifact_scylla_version = "2019.1.3"

    assert not SkipPerIssues(["scylladb/scylla-cluster-tests#7832"], params)


@pytest.mark.integration
@pytest.mark.parametrize(
    "issue, opened",
    [
        pytest.param("https://scylladb.atlassian.net/browse/STAG-399", True, id="open-issue-url"),  # open JIRA issue
        pytest.param("jira:STAG-399", True, id="open-issue-id"),  # open JIRA issue
        pytest.param("jira:STAG-585", False, id="closed-issue-id"),  # closed JIRA issue
        pytest.param(
            "https://scylladb.atlassian.net/browse/STAG-100000", False, id="non-existing-issue-url"
        ),  # non-existing JIRA issue
    ],
)
def test_jira_issues(params, issue, opened):
    """Test that JIRA issues are correctly identified as closed or open based on their state."""
    result = SkipPerIssues([issue], params)

    assert bool(result) == opened, (
        f"Issue state mismatch for issue {issue}, should be {'opened' if opened else 'closed'}."
    )
