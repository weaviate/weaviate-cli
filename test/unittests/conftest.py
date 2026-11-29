from unittest.mock import MagicMock, patch

import pytest
import weaviate

from weaviate_cli.managers.config_manager import ConfigManager


@pytest.fixture
def mock_client():
    client = MagicMock(spec=weaviate.WeaviateClient)
    return client


@pytest.fixture
def cli_stdout():
    """Invoke the real command with a mocked SDK client and return successful stdout."""
    from click.testing import CliRunner

    from cli import main

    def invoke(client, args: str) -> str:
        with patch("cli.ConfigManager") as config:
            config.return_value.get_client.return_value = client
            result = CliRunner(mix_stderr=False).invoke(main, args)
        assert result.exit_code == 0, (result.stdout, result.stderr, result.exception)
        assert result.stderr == ""
        return result.stdout

    return invoke


@pytest.fixture
def mock_config():
    config = MagicMock(spec=ConfigManager)
    return config


@pytest.fixture
def mock_click_context(mock_config):
    ctx = MagicMock()
    ctx.obj = {"config": mock_config}
    return ctx
