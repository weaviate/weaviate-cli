"""Discovery must work in a fresh interpreter, outside pytest's SDK import cache."""

import json
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import click
import pytest

from weaviate_cli.commands.collection import collection_group
from weaviate_cli.commands.role import role_group
from weaviate_cli.specs.collection import (
    VALID_DISTANCE_METRICS,
    VALID_FILTER_STRATEGIES,
    VALID_TOKENIZATIONS,
    VALID_VECTOR_INDEX_TYPES,
)

_DISCOVER = """\
import sys

class RejectSDK:
    def find_spec(self, fullname, path=None, target=None):
        if fullname == 'weaviate' or fullname.startswith('weaviate.'):
            sys.exit(f'Discovery attempted to import {fullname}')

sys.meta_path.insert(0, RejectSDK())
from cli import main
main(prog_name='weaviate-cli')
"""


@pytest.fixture
def malformed_profile_env(tmp_path):
    profile = tmp_path / ".config/weaviate/config.json"
    profile.parent.mkdir(parents=True)
    profile.write_text("{", encoding="utf-8")
    return {
        **{k: v for k, v in os.environ.items() if not k.startswith("WEAVIATE_")},
        "HOME": str(tmp_path),
    }


@pytest.mark.parametrize(
    ("args", "expected"),
    [
        (["--help"], "Usage: weaviate-cli"),
        (["--version"], "Weaviate CLI version"),
        (["collection", "-h"], "Usage: weaviate-cli collection"),
        (["collection", "add-vector", "--help"], "--filter-strategy"),
        (["guide"], "# weaviate-cli guide"),
        (["guide", "role"], "# weaviate-cli guide: role"),
        (["guide", "--schema"], '"path": "weaviate-cli collection add-vector"'),
        (["guide", "--schema", "backup"], '"path": "weaviate-cli backup restore"'),
    ],
)
def test_cli_discovery_without_sdk_or_profile(malformed_profile_env, args, expected):
    result = subprocess.run(
        [sys.executable, "-c", _DISCOVER, *args],
        cwd=Path(__file__).resolve().parents[2],
        env=malformed_profile_env,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert result.stderr == ""
    assert expected in result.stdout


@pytest.mark.parametrize(
    ("argv", "error_code", "command"),
    [
        (["config", "show"], "INVALID_CONFIG", "weaviate-cli"),
        (["collection", "get"], "USAGE_ERROR", "collection get"),
    ],
)
def test_cli_parses_command_before_loading_profile(
    malformed_profile_env, argv, error_code, command
):
    result = subprocess.run(
        [sys.executable, "-m", "cli", "--json", *argv],
        cwd=Path(__file__).resolve().parents[2],
        env=malformed_profile_env,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert result.returncode == 2
    assert result.stderr == ""
    payload = json.loads(result.stdout)
    assert payload["data"] is None
    assert payload["error"]["code"] == error_code
    assert payload["metadata"] == {"command": command, "exit_code": 2}


@pytest.mark.parametrize(
    "group", [collection_group, role_group], ids=["collection", "role"]
)
def test_dynamic_name_completion(monkeypatch, group):
    command = group.commands["get"]
    name = next(p for p in command.params if isinstance(p, click.Argument))
    monkeypatch.setenv("COMP_WORDS", f"weaviate-cli {group.name} get rea")
    with (
        patch("weaviate_cli.completion.complete.ConfigManager") as config,
        patch("weaviate_cli.completion.complete.prepare_sdk") as prepare,
    ):
        client = config.return_value.get_client.return_value
        if group is collection_group:
            client.collections.list_all.return_value = {"Readers": None, "Books": None}
        else:
            client.roles.list_all.return_value = {
                n: SimpleNamespace(name=n) for n in ("Readers", "Editors")
            }
        matches = name.shell_complete(click.Context(command), "rea")

    assert [m.value for m in matches] == ["Readers"]
    prepare.assert_called_once_with()
    client.close.assert_called_once_with()


@pytest.mark.parametrize(
    ("command", "flag", "sdk_values"),
    [
        ("add-property", "--tokenization", VALID_TOKENIZATIONS),
        ("add-vector", "--vector-index", VALID_VECTOR_INDEX_TYPES),
        ("add-vector", "--distance", VALID_DISTANCE_METRICS),
        ("add-vector", "--filter-strategy", VALID_FILTER_STRATEGIES),
        ("update", "--filter-strategy", VALID_FILTER_STRATEGIES),
    ],
)
def test_collection_flag_choices_match_sdk(command, flag, sdk_values):
    opt = next(p for p in collection_group.commands[command].params if flag in p.opts)
    assert isinstance(opt.type, click.Choice)
    assert list(opt.type.choices) == sorted(sdk_values)
