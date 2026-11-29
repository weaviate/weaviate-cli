"""Command admission checks. No connection or mutation is needed."""

import json
from unittest.mock import patch

import pytest
from click.testing import CliRunner

from cli import main


@pytest.mark.parametrize(
    "argv",
    [
        ["collection", "delete", "two names", "--yes"],
        ["collection", "delete-vector", "Books", "", "--yes"],
        [
            "collection",
            "delete-property-index",
            "Books",
            "two names",
            "--index-type",
            "searchable",
            "--yes",
        ],
        ["alias", "delete", "two names"],
        ["backup", "cancel", "two names"],
        ["backup", "create", "bk", "--include", ""],
        ["backup", "create", "bk", "--include-users", " , "],
        ["backup", "create", "bk", "--include-roles", ""],
        ["backup", "restore", "bk", "--yes", "--include", " , "],
        ["backup", "restore", "bk", "--yes", "--exclude", ""],
        ["backup", "restore", "bk", "--yes", "--exclude", "ns1:Articles"],
        ["export", "cancel", "two names"],
        ["replication", "delete", "not-a-uuid"],
        ["role", "delete", "two names", "--yes"],
        ["tenant", "update", "a,b", "--state", "cold", "--collection", "Books"],
        ["tenant", "update", " a ", "--state", "cold", "--collection", "Books"],
        ["tenant", "update", "a", "", "--state", "cold", "--collection", "Books"],
        ["user", "create", "two names", "--include-key"],
        ["user", "delete", "two names", "--yes"],
    ],
)
def test_invalid_literal_target_rejected_before_connection(argv):
    with patch("cli.ConfigManager") as config:
        result = CliRunner(mix_stderr=False).invoke(main, argv)
    assert result.exit_code == 2, result.stdout
    assert json.loads(result.stdout)["error"]["code"] == "USAGE_ERROR"
    config.return_value.get_client.assert_not_called()


@pytest.mark.parametrize(
    "argv",
    [
        ["group", "assign-role", "group:engineering"],
        ["role", "assign", "--group", "group:engineering"],
    ],
)
def test_grant_rejects_internal_group_subject(argv):
    with patch("cli.ConfigManager") as config:
        result = CliRunner(mix_stderr=False).invoke(main, [*argv, "--role", "reader"])
    assert result.exit_code == 2
    assert "reserved" in result.stdout
    config.return_value.get_client.assert_not_called()
