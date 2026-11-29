"""Unit tests for `weaviate-cli local` Docker lifecycle manager and commands."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from click.testing import CliRunner

from cli import main
from weaviate_cli.errors import CLIError, ExitCode
from weaviate_cli.managers.local_manager import (
    COMPOSE_CONFIG_FILES_LABEL,
    COMPOSE_PROJECT_LABEL,
    COMPOSE_SERVICE_LABEL,
    LOCAL_PROJECT_NAME,
    MANAGED_LABEL,
    MODE_LABEL,
    SOURCE_FILE_LABEL,
    TRANSFORMERS_IMAGE,
    VECTORIZER_LABEL,
    WEAVIATE_LATEST_IMAGE,
    WEAVIATE_PINNED_IMAGE,
    CommandResult,
    LocalManager,
    redact_env,
    render_default_compose_yaml,
    render_template_compose_yaml,
)


def _container_inspect_entry(
    *,
    name: str,
    service: str,
    image: str,
    running: bool = True,
    http_port: int | None = None,
    grpc_port: int | None = None,
    mode: str = "default",
    vectorizer: str | None = "transformers",
    compose_file: str | None = None,
    env: list[str] | None = None,
) -> dict[str, Any]:
    labels: dict[str, str] = {
        COMPOSE_PROJECT_LABEL: LOCAL_PROJECT_NAME,
        COMPOSE_SERVICE_LABEL: service,
        MANAGED_LABEL: "true",
    }
    if mode == "default":
        labels[MODE_LABEL] = "default"
        if vectorizer is not None:
            labels[VECTORIZER_LABEL] = vectorizer
    if compose_file is not None:
        labels[COMPOSE_CONFIG_FILES_LABEL] = compose_file

    ports: dict[str, Any] = {}
    if http_port is not None:
        ports["8080/tcp"] = [{"HostIp": "127.0.0.1", "HostPort": str(http_port)}]
    if grpc_port is not None:
        ports["50051/tcp"] = [{"HostIp": "127.0.0.1", "HostPort": str(grpc_port)}]

    return {
        "Id": hashlib.sha256(name.encode()).hexdigest(),
        "Name": f"/{name}",
        "Config": {"Image": image, "Labels": labels, "Env": env or []},
        "State": {"Status": "running" if running else "exited", "Running": running},
        "NetworkSettings": {"Ports": ports},
    }


@pytest.fixture
def cli_runner() -> CliRunner:
    return CliRunner(mix_stderr=False)


@pytest.fixture(autouse=True)
def isolate_docker_context(monkeypatch):
    monkeypatch.delenv("DOCKER_CONTEXT", raising=False)
    monkeypatch.delenv("DOCKER_HOST", raising=False)


def _local_socket(runner, *, empty_storage=True):
    host = "unix:///fixture/docker.sock"

    def pinned(args, stdin_text):
        if args[:3] == ["docker", "context", "inspect"]:
            return CommandResult(0, host, "")
        assert args[:3] == ["docker", "--host", host]
        if empty_storage and args[3:5] in (["network", "ls"], ["volume", "ls"]):
            return CommandResult(0, "", "")
        return runner(["docker", *args[3:]], stdin_text)

    return pinned


@pytest.mark.parametrize("source", ["active-context", "DOCKER_CONTEXT", "DOCKER_HOST"])
def test_start_refuses_remote_daemon_without_mutation(monkeypatch, source):
    remote = "ssh://fixture.test"
    if source == "DOCKER_HOST":
        monkeypatch.setenv(source, remote)
    elif source == "DOCKER_CONTEXT":
        monkeypatch.setenv("DOCKER_HOST", "unix:///fixture/docker.sock")
        monkeypatch.setenv(source, "remote")

    def runner(args, stdin_text):
        assert source != "DOCKER_HOST" and args[:3] == ["docker", "context", "inspect"]
        if source == "DOCKER_CONTEXT":
            assert args[-1] == "remote"
        return CommandResult(0, remote, "")

    with pytest.raises(CLIError, match="local Docker socket"):
        LocalManager(runner=runner).start()


def test_template_and_default_compose_yaml_contents():
    tpl = render_template_compose_yaml()
    assert f"image: {WEAVIATE_PINNED_IMAGE}" in tpl
    assert f"image: {TRANSFORMERS_IMAGE}" in tpl
    assert 'MCP_SERVER_ENABLED: "true"' in tpl
    assert 'MCP_SERVER_WRITE_ACCESS_ENABLED: "true"' in tpl
    assert 'ENABLE_API_BASED_MODULES: "true"' in tpl
    assert '# AUTHENTICATION_APIKEY_ENABLED: "true"' in tpl
    assert '# AUTHENTICATION_DB_USERS_ENABLED: "true"' in tpl
    assert '# AUTHORIZATION_RBAC_ENABLED: "true"' in tpl
    assert '# AUTHORIZATION_RBAC_ROOT_USERS: "admin"' in tpl

    default_tf = render_default_compose_yaml(vectorizer="transformers")
    assert f"image: {WEAVIATE_LATEST_IMAGE}" in default_tf
    assert f"image: {TRANSFORMERS_IMAGE}" in default_tf
    assert f'{VECTORIZER_LABEL}: "transformers"' in default_tf
    assert "depends_on:" in default_tf

    default_none = render_default_compose_yaml(vectorizer="none")
    assert f"image: {WEAVIATE_LATEST_IMAGE}" in default_none
    assert TRANSFORMERS_IMAGE not in default_none
    assert "  vectorizer:" not in default_none
    assert f'{VECTORIZER_LABEL}: "none"' in default_none
    assert (
        f'networks:\n  default:\n    labels:\n      {MANAGED_LABEL}: "true"'
        in default_none
    )
    assert (
        f'volumes:\n  weaviate_data:\n    labels:\n      {MANAGED_LABEL}: "true"'
        in default_none
    )


def test_local_start_fresh_default_pulls_missing_images_and_waits():
    calls: list[tuple[list[str], str | None]] = []
    progress: list[str] = []
    created = False

    def runner(args: Sequence[str], stdin_text: str | None) -> CommandResult:
        nonlocal created
        cmd = list(args)
        calls.append((cmd, stdin_text))
        if cmd[:2] == ["docker", "info"]:
            return CommandResult(0, "29.5.2\n", "")
        if cmd[:3] == ["docker", "compose", "version"]:
            return CommandResult(0, "Docker Compose version 5.6.0\n", "")
        if cmd[:2] == ["docker", "ps"] and "--filter" in cmd:
            if any(a.startswith("publish=") for a in cmd):
                return CommandResult(0, "", "")
            if created:
                return CommandResult(0, "c1\nc2\n", "")
            return CommandResult(0, "", "")
        if cmd[:3] == ["docker", "image", "inspect"]:
            # Simulate weaviate cached, transformers missing
            if cmd[3] == WEAVIATE_LATEST_IMAGE:
                return CommandResult(0, "[]", "")
            return CommandResult(1, "", "No such image")
        if cmd[:2] == ["docker", "pull"]:
            return CommandResult(0, "Pulled\n", "")
        if cmd[:2] == ["docker", "compose"] and "up" in cmd:
            created = True
            assert stdin_text is not None
            assert WEAVIATE_LATEST_IMAGE in stdin_text
            assert TRANSFORMERS_IMAGE in stdin_text
            return CommandResult(0, "", "")
        if cmd[:2] == ["docker", "inspect"]:
            entries = [
                _container_inspect_entry(
                    name="weaviate-cli-local-weaviate-1",
                    service="weaviate",
                    image=WEAVIATE_LATEST_IMAGE,
                    http_port=8080,
                    grpc_port=50051,
                ),
                _container_inspect_entry(
                    name="weaviate-cli-local-vectorizer-1",
                    service="vectorizer",
                    image=TRANSFORMERS_IMAGE,
                ),
            ]
            return CommandResult(0, json.dumps(entries), "")
        raise AssertionError(f"Unexpected docker call: {cmd}")

    ready_attempts = iter([None, 503, 200, 200])
    manager = LocalManager(
        runner=_local_socket(runner),
        port_checker=lambda _: False,
        http_ready_checker=lambda _: next(ready_attempts),
        mcp_probe=lambda url, _: {"endpoint": f"{url}/v1/mcp", "available": True},
        progress_callback=progress.append,
        sleep_fn=lambda _: None,
    )
    result = manager.start(vectorizer="transformers")

    assert result["state"] == "running"
    assert result["action"] == "created"
    assert result["mode"] == "default"
    assert result["vectorizer"] == "transformers"
    assert result["url"] == "http://127.0.0.1:8080"
    assert result["grpc_url"] == "127.0.0.1:50051"
    assert result["ready"] is True
    assert result["mcp"]["available"] is True
    assert len(result["services"]) == 2
    assert any("Pulling" in msg and TRANSFORMERS_IMAGE in msg for msg in progress)
    # Weaviate was cached so only transformers should have been pulled
    pull_cmds = [c for c, _ in calls if c[:2] == ["docker", "pull"]]
    assert pull_cmds == [["docker", "pull", TRANSFORMERS_IMAGE]]


def test_local_start_vectorizer_none_skips_sidecar():
    created = False

    def runner(args: Sequence[str], stdin_text: str | None) -> CommandResult:
        nonlocal created
        cmd = list(args)
        if cmd[:2] == ["docker", "info"]:
            return CommandResult(0, "29.5.2\n", "")
        if cmd[:3] == ["docker", "compose", "version"]:
            return CommandResult(0, "v5\n", "")
        if cmd[:2] == ["docker", "ps"]:
            if any(a.startswith("publish=") for a in cmd):
                return CommandResult(0, "", "")
            return CommandResult(0, "c1\n" if created else "", "")
        if cmd[:3] == ["docker", "image", "inspect"]:
            assert cmd[3] == WEAVIATE_LATEST_IMAGE
            return CommandResult(0, "[]", "")
        if cmd[:2] == ["docker", "compose"] and "up" in cmd:
            created = True
            assert stdin_text is not None
            assert TRANSFORMERS_IMAGE not in stdin_text
            return CommandResult(0, "", "")
        if cmd[:2] == ["docker", "inspect"]:
            entries = [
                _container_inspect_entry(
                    name="weaviate-cli-local-weaviate-1",
                    service="weaviate",
                    image=WEAVIATE_LATEST_IMAGE,
                    http_port=8080,
                    grpc_port=50051,
                    vectorizer="none",
                )
            ]
            return CommandResult(0, json.dumps(entries), "")
        raise AssertionError(f"Unexpected docker call: {cmd}")

    manager = LocalManager(
        runner=_local_socket(runner),
        port_checker=lambda _: False,
        http_ready_checker=lambda _: 200,
        mcp_probe=lambda url, _: {"endpoint": f"{url}/v1/mcp", "available": True},
        sleep_fn=lambda _: None,
    )
    result = manager.start(vectorizer="none")
    assert result["vectorizer"] == "none"
    assert len(result["services"]) == 1


def test_local_start_idempotent_when_already_running_and_restarts_when_stopped():
    running_flag = True
    docker_start_called = False

    def runner(args: Sequence[str], stdin_text: str | None) -> CommandResult:
        nonlocal running_flag, docker_start_called
        cmd = list(args)
        if cmd[:2] == ["docker", "info"]:
            return CommandResult(0, "29.5.2\n", "")
        if cmd[:3] == ["docker", "compose", "version"]:
            return CommandResult(0, "v5\n", "")
        if cmd[:2] == ["docker", "ps"]:
            if any(a.startswith("publish=") for a in cmd):
                return CommandResult(0, "", "")
            return CommandResult(0, "c1\n", "")
        if cmd[:2] == ["docker", "inspect"]:
            return CommandResult(
                0,
                json.dumps(
                    [
                        _container_inspect_entry(
                            name="weaviate-cli-local-weaviate-1",
                            service="weaviate",
                            image=WEAVIATE_LATEST_IMAGE,
                            running=running_flag,
                            http_port=8080,
                            grpc_port=50051,
                            vectorizer="none",
                        )
                    ]
                ),
                "",
            )
        if cmd[:2] == ["docker", "start"]:
            docker_start_called = True
            running_flag = True
            return CommandResult(0, "weaviate-cli-local-weaviate-1\n", "")
        raise AssertionError(f"Unexpected docker call: {cmd}")

    manager = LocalManager(
        runner=_local_socket(runner),
        port_checker=lambda _: False,
        http_ready_checker=lambda _: 200,
        mcp_probe=lambda url, _: {"endpoint": f"{url}/v1/mcp", "available": True},
        sleep_fn=lambda _: None,
    )

    res_running = manager.start(vectorizer="none")
    assert res_running["action"] == "already_running"
    assert not docker_start_called

    running_flag = False
    res_restarted = manager.start(vectorizer="none")
    assert res_restarted["action"] == "started"
    assert docker_start_called


def test_degraded_default_start_only_restarts_stopped_vectorizer():
    sidecar_running = False

    def runner(args, stdin_text):
        nonlocal sidecar_running
        if args[1] in ("info", "compose"):
            return CommandResult(0, "ok", "")
        if args[1] == "ps":
            return CommandResult(0, "c1\nc2", "")
        if args[1] == "inspect":
            entries = [
                _container_inspect_entry(
                    name="db",
                    service="weaviate",
                    image=WEAVIATE_LATEST_IMAGE,
                    http_port=8080,
                    grpc_port=50051,
                ),
                _container_inspect_entry(
                    name="vectorizer",
                    service="transformers",
                    image=TRANSFORMERS_IMAGE,
                    running=sidecar_running,
                ),
            ]
            return CommandResult(0, json.dumps(entries), "")
        assert list(args) == ["docker", "start", "vectorizer"]
        sidecar_running = True
        return CommandResult(0, "vectorizer", "")

    manager = LocalManager(
        runner=_local_socket(runner),
        port_checker=lambda _: True,
        http_ready_checker=lambda _: 200,
        mcp_probe=lambda *_: {},
    )
    result = manager.start()
    assert result["action"] == "started" and result["state"] == "running"


def test_local_start_detects_config_mismatch_across_modes_and_vectorizers(tmp_path):
    compose_path = tmp_path / "docker-compose.yml"
    compose_path.write_text("services: {}\n", encoding="utf-8")

    def runner(args: Sequence[str], stdin_text: str | None) -> CommandResult:
        cmd = list(args)
        if cmd[:2] == ["docker", "info"]:
            return CommandResult(0, "29.5.2\n", "")
        if cmd[:3] == ["docker", "compose", "version"]:
            return CommandResult(0, "v5\n", "")
        if cmd[:2] == ["docker", "ps"]:
            return CommandResult(0, "c1\n", "")
        if cmd[:2] == ["docker", "inspect"]:
            return CommandResult(
                0,
                json.dumps(
                    [
                        _container_inspect_entry(
                            name="weaviate-cli-local-weaviate-1",
                            service="weaviate",
                            image=WEAVIATE_LATEST_IMAGE,
                            vectorizer="transformers",
                        )
                    ]
                ),
                "",
            )
        raise AssertionError(f"Unexpected docker call: {cmd}")

    manager = LocalManager(runner=_local_socket(runner), port_checker=lambda _: False)

    with pytest.raises(CLIError) as vec_err:
        manager.start(vectorizer="none")
    assert vec_err.value.code == "LOCAL_CONFIG_MISMATCH"
    assert vec_err.value.exit_code == ExitCode.NOT_FOUND

    with pytest.raises(CLIError) as mode_err:
        manager.start(compose_file=str(compose_path))
    assert mode_err.value.code == "LOCAL_CONFIG_MISMATCH"
    assert mode_err.value.exit_code == ExitCode.NOT_FOUND


def test_local_start_custom_compose_discovers_custom_ports(tmp_path):
    compose_path = tmp_path / "custom.yml"
    compose_path.write_text(render_template_compose_yaml(), encoding="utf-8")
    created = False
    checked_urls: list[str] = []
    overlay: dict[str, Any] = {}
    removals = []

    def runner(args: Sequence[str], stdin_text: str | None) -> CommandResult:
        nonlocal created, overlay
        cmd = list(args)
        if cmd[:2] == ["docker", "info"]:
            return CommandResult(0, "29.5.2\n", "")
        if cmd[:3] == ["docker", "compose", "version"]:
            return CommandResult(0, "v5\n", "")
        if cmd[:2] == ["docker", "ps"]:
            return CommandResult(0, "c1\n" if created else "", "")
        if cmd[-3:] == ["config", "--format", "json"]:
            return CommandResult(
                0,
                json.dumps(
                    {
                        "services": {"weaviate": {}, "vectorizer": {}},
                        "networks": {"default": {}, "shared": {"external": True}},
                        "volumes": {"weaviate_data": {}, "shared": {"external": True}},
                    }
                ),
                "",
            )
        if cmd[:2] == ["docker", "compose"] and "up" in cmd:
            created = True
            assert cmd[-6:] == [
                "-f",
                str(compose_path.resolve()),
                "-f",
                "-",
                "up",
                "-d",
            ]
            assert stdin_text is not None
            overlay = json.loads(stdin_text)
            assert set(overlay["services"]) == {"weaviate", "vectorizer"}
            for service in overlay["services"].values():
                assert service["labels"][MANAGED_LABEL] == "true"
                assert service["labels"][SOURCE_FILE_LABEL] == str(
                    compose_path.resolve()
                )
            assert overlay["networks"] == {
                "default": {"labels": {MANAGED_LABEL: "true"}}
            }
            assert overlay["volumes"] == {
                "weaviate_data": {"labels": {MANAGED_LABEL: "true"}}
            }
            return CommandResult(0, "", "")
        if cmd[:2] == ["docker", "inspect"]:
            entry = _container_inspect_entry(
                name="weaviate-cli-local-weaviate-1",
                service="weaviate",
                image=WEAVIATE_PINNED_IMAGE,
                http_port=8099,
                grpc_port=50099,
                mode="compose",
            )
            entry["Config"]["Labels"] = {
                COMPOSE_PROJECT_LABEL: LOCAL_PROJECT_NAME,
                COMPOSE_SERVICE_LABEL: "weaviate",
                COMPOSE_CONFIG_FILES_LABEL: f"{compose_path},-",
                **overlay["services"]["weaviate"]["labels"],
            }
            return CommandResult(0, json.dumps([entry]), "")
        if cmd[1] in ("network", "volume"):
            kind, op = cmd[1:3]
            name = "default" if kind == "network" else "weaviate_data"
            if op == "ls":
                resource_id = "e" * 64 if kind == "network" else name
                return CommandResult(0, resource_id if created else "", "")
            if op == "inspect":
                labels = {
                    COMPOSE_PROJECT_LABEL: LOCAL_PROJECT_NAME,
                    **overlay[kind + "s"][name]["labels"],
                }
                return CommandResult(
                    0,
                    json.dumps([{"Name": name, "Id": "e" * 64, "Labels": labels}]),
                    "",
                )
        if "rm" in cmd:
            removals.append(cmd)
            return CommandResult(0, "", "")
        raise AssertionError(f"Unexpected docker call: {cmd}")

    def ready_check(url: str) -> int:
        checked_urls.append(url)
        return 200

    manager = LocalManager(
        runner=_local_socket(runner, empty_storage=False),
        port_checker=lambda _: False,
        http_ready_checker=ready_check,
        mcp_probe=lambda url, _: {
            "endpoint": f"{url}/v1/mcp",
            "available": True,
            "auth_required": True,
        },
        sleep_fn=lambda _: None,
    )
    res = manager.start(compose_file=str(compose_path))
    assert res["mode"] == "compose"
    assert res["url"] == "http://127.0.0.1:8099"
    assert res["grpc_url"] == "127.0.0.1:50099"
    assert res["compose_file"] == str(compose_path.resolve())
    assert "http://127.0.0.1:8099/v1/.well-known/ready" in checked_urls
    assert manager.destroy()["destroyed"] is True
    assert len(removals) == 3
    assert removals[-1] == ["docker", "volume", "rm", "--", "weaviate_data"]


def test_local_start_fails_fast_on_unmanaged_port_conflict_without_touching_it():
    def runner(args: Sequence[str], stdin_text: str | None) -> CommandResult:
        cmd = list(args)
        if cmd[:2] == ["docker", "info"]:
            return CommandResult(0, "29.5.2\n", "")
        if cmd[:3] == ["docker", "compose", "version"]:
            return CommandResult(0, "v5\n", "")
        if cmd[:2] == ["docker", "ps"]:
            if "publish=8080" in cmd:
                return CommandResult(0, "sandpit-weaviate-1\tsandpit\n", "")
            return CommandResult(0, "", "")
        raise AssertionError(f"Should not run further docker commands: {cmd}")

    manager = LocalManager(
        runner=_local_socket(runner), port_checker=lambda p: p == 8080
    )
    with pytest.raises(CLIError) as exc:
        manager.start()
    assert exc.value.code == "PORT_IN_USE"
    assert exc.value.exit_code == ExitCode.CONNECTIVITY
    assert "sandpit-weaviate-1" in exc.value.message
    assert "local template" in (exc.value.hint or "")


def test_local_start_docker_unavailable_and_compose_missing():
    def missing_docker(args: Sequence[str], stdin_text: str | None) -> CommandResult:
        raise FileNotFoundError("docker")

    manager_missing = LocalManager(runner=missing_docker)
    with pytest.raises(CLIError) as err1:
        manager_missing.status()
    assert err1.value.code == "DOCKER_UNAVAILABLE"
    assert err1.value.exit_code == ExitCode.CONNECTIVITY

    def no_compose(args: Sequence[str], stdin_text: str | None) -> CommandResult:
        cmd = list(args)
        if cmd[:2] == ["docker", "info"]:
            return CommandResult(0, "29.5.2\n", "")
        if cmd[:3] == ["docker", "compose", "version"]:
            return CommandResult(1, "", "unknown command: compose")
        raise AssertionError(cmd)

    manager_no_compose = LocalManager(runner=_local_socket(no_compose))
    with pytest.raises(CLIError) as err2:
        manager_no_compose.start()
    assert err2.value.code == "DOCKER_COMPOSE_UNAVAILABLE"
    assert err2.value.exit_code == ExitCode.CONNECTIVITY


def test_local_start_attaches_logs_on_timeout():
    created = False
    now = 0.0

    def fake_monotonic() -> float:
        nonlocal now
        now += 5.0
        return now

    def runner(args: Sequence[str], stdin_text: str | None) -> CommandResult:
        nonlocal created
        cmd = list(args)
        if cmd[:2] == ["docker", "info"]:
            return CommandResult(0, "29.5.2\n", "")
        if cmd[:3] == ["docker", "compose", "version"]:
            return CommandResult(0, "v5\n", "")
        if cmd[:2] == ["docker", "ps"]:
            if any(a.startswith("publish=") for a in cmd):
                return CommandResult(0, "", "")
            return CommandResult(0, "c1\n" if created else "", "")
        if cmd[:3] == ["docker", "image", "inspect"]:
            return CommandResult(0, "[]", "")
        if cmd[:2] == ["docker", "compose"] and "up" in cmd:
            created = True
            return CommandResult(0, "", "")
        if cmd[:2] == ["docker", "inspect"]:
            return CommandResult(
                0,
                json.dumps(
                    [
                        _container_inspect_entry(
                            name="weaviate-cli-local-weaviate-1",
                            service="weaviate",
                            image=WEAVIATE_LATEST_IMAGE,
                            http_port=8080,
                            grpc_port=50051,
                            vectorizer="none",
                        )
                    ]
                ),
                "",
            )
        if cmd[:2] == ["docker", "logs"]:
            return CommandResult(0, "", "booting weaviate...")
        raise AssertionError(cmd)

    manager = LocalManager(
        runner=_local_socket(runner),
        port_checker=lambda _: False,
        http_ready_checker=lambda _: None,
        ready_timeout=10.0,
        sleep_fn=lambda _: None,
        monotonic_fn=fake_monotonic,
    )
    with pytest.raises(CLIError) as exc:
        manager.start(vectorizer="none")
    assert exc.value.code == "LOCAL_STARTUP_TIMEOUT"
    assert exc.value.exit_code == ExitCode.CONNECTIVITY
    assert exc.value.details == {"logs": {"weaviate": "booting weaviate..."}}


def test_local_status_warns_about_unmanaged_container_without_touching_it():
    def runner(args: Sequence[str], stdin_text: str | None) -> CommandResult:
        cmd = list(args)
        if cmd[:2] == ["docker", "info"]:
            return CommandResult(0, "29.5.2\n", "")
        if cmd[:2] == ["docker", "ps"]:
            if "publish=8080" in cmd:
                return CommandResult(0, "sandpit-weaviate-1\tsandpit\n", "")
            return CommandResult(0, "", "")
        raise AssertionError(cmd)

    manager = LocalManager(runner=runner, port_checker=lambda _: True)
    res = manager.status()
    assert res["state"] == "not_created"
    assert res["services"] == []
    assert any("sandpit-weaviate-1" in w for w in res["warnings"])


def test_local_stop_logs_and_destroy_only_target_managed_project():
    removed_calls: list[list[str]] = []

    def runner(args: Sequence[str], stdin_text: str | None) -> CommandResult:
        cmd = list(args)
        if cmd[:2] == ["docker", "info"]:
            return CommandResult(0, "29.5.2\n", "")
        if cmd[:2] == ["docker", "ps"]:
            assert f"label={COMPOSE_PROJECT_LABEL}={LOCAL_PROJECT_NAME}" in cmd
            return CommandResult(0, "c1\n", "")
        if cmd[:2] == ["docker", "inspect"]:
            return CommandResult(
                0,
                json.dumps(
                    [
                        _container_inspect_entry(
                            name="weaviate-cli-local-weaviate-1",
                            service="weaviate",
                            image=WEAVIATE_LATEST_IMAGE,
                            http_port=8080,
                            grpc_port=50051,
                            vectorizer="none",
                        )
                    ]
                ),
                "",
            )
        if cmd[:2] == ["docker", "stop"]:
            return CommandResult(0, "weaviate-cli-local-weaviate-1\n", "")
        if cmd[:2] == ["docker", "logs"]:
            return CommandResult(0, "ready\n", "")
        if cmd[:3] == ["docker", "network", "ls"]:
            assert f"label={COMPOSE_PROJECT_LABEL}={LOCAL_PROJECT_NAME}" in cmd
            assert "--no-trunc" in cmd and cmd[-1] == "{{.ID}}"
            return CommandResult(0, "e" * 64, "")
        if cmd[:3] == ["docker", "volume", "ls"]:
            assert f"label={COMPOSE_PROJECT_LABEL}={LOCAL_PROJECT_NAME}" in cmd
            return CommandResult(0, "weaviate-cli-local_weaviate_data\n", "")
        if cmd[1:3] in (["network", "inspect"], ["volume", "inspect"]):
            entry = {
                "Name": "weaviate-cli-local_default"
                if cmd[1] == "network"
                else cmd[-1],
                "Id": "e" * 64,
                "Labels": {
                    COMPOSE_PROJECT_LABEL: LOCAL_PROJECT_NAME,
                    MANAGED_LABEL: "true",
                },
            }
            return CommandResult(0, json.dumps([entry]), "")
        if cmd[:2] in (["docker", "rm"], ["docker", "network"], ["docker", "volume"]):
            removed_calls.append(cmd)
            return CommandResult(0, "", "")
        raise AssertionError(cmd)

    manager = LocalManager(runner=runner)

    stop_res = manager.stop()
    assert stop_res["action"] == "stopped"
    assert stop_res["stopped_services"] == ["weaviate"]

    log_res = manager.logs(service="weaviate", tail=50)
    assert log_res["logs"] == "ready"

    with pytest.raises(CLIError) as bad_svc:
        manager.logs(service="missing")
    assert bad_svc.value.code == "LOCAL_SERVICE_NOT_FOUND"
    assert bad_svc.value.exit_code == ExitCode.NOT_FOUND

    destroy_res = LocalManager(
        runner=_local_socket(runner, empty_storage=False)
    ).destroy()
    assert destroy_res["destroyed"] is True
    assert destroy_res["removed_containers"] == ["weaviate-cli-local-weaviate-1"]
    assert destroy_res["removed_networks"] == ["weaviate-cli-local_default"]
    assert destroy_res["removed_volumes"] == ["weaviate-cli-local_weaviate_data"]
    container_id = hashlib.sha256(b"weaviate-cli-local-weaviate-1").hexdigest()
    assert removed_calls[0] == ["docker", "rm", "-f", container_id]
    assert removed_calls[1:] == [
        ["docker", "network", "rm", "--", "e" * 64],
        ["docker", "volume", "rm", "--", "weaviate-cli-local_weaviate_data"],
    ]


@pytest.mark.parametrize(
    ("failure", "message"),
    [
        (("network", "ls"), "list local networks"),
        (("volume", "ls"), "list local volumes"),
        (("network", "rm"), "remove local networks"),
    ],
)
def test_destroy_reports_discovery_and_cleanup_failures(failure, message):
    def runner(args, stdin_text):
        if tuple(args[1:3]) == failure:
            return CommandResult(1, "", "docker refused")
        if args[1] in ("info", "ps"):
            return CommandResult(0, "", "")
        if args[1:3] == ["network", "inspect"]:
            return CommandResult(
                0,
                json.dumps(
                    [
                        {
                            "Name": "managed-net",
                            "Id": "e" * 64,
                            "Labels": {
                                COMPOSE_PROJECT_LABEL: LOCAL_PROJECT_NAME,
                                MANAGED_LABEL: "true",
                            },
                        }
                    ]
                ),
                "",
            )
        assert (
            args[2] == "ls"
            and f"label={COMPOSE_PROJECT_LABEL}={LOCAL_PROJECT_NAME}" in args
        )
        return CommandResult(0, "e" * 64 if args[1] == "network" else "", "")

    with pytest.raises(CLIError, match=message) as err:
        LocalManager(runner=_local_socket(runner, empty_storage=False)).destroy()
    assert err.value.code == "DOCKER_ERROR" and err.value.exit_code == ExitCode.RUNTIME
    assert "docker refused" in err.value.message


@pytest.mark.parametrize("action", ["start", "destroy"])
@pytest.mark.parametrize("unmarked", ["container", "network", "volume"])
def test_unmarked_project_resource_blocks_all_mutation(action, unmarked, tmp_path):
    path = tmp_path / "custom.yml"
    path.write_text("services: {}")
    owner = {COMPOSE_PROJECT_LABEL: LOCAL_PROJECT_NAME, MANAGED_LABEL: "true"}

    def runner(args, stdin_text):
        if args[1] == "info" or args[1:] == ["compose", "version"]:
            return CommandResult(0, "ok", "")
        if args[1] == "ps":
            return CommandResult(0, "c1\nc2", "")
        if args[1] == "inspect":
            entries = [
                _container_inspect_entry(
                    name=name, service=name, image="fixture", mode="compose"
                )
                for name in ("one", "two")
            ]
            if unmarked == "container":
                del entries[1]["Config"]["Labels"][MANAGED_LABEL]
            return CommandResult(0, json.dumps(entries), "")
        if args[1] in ("network", "volume"):
            kind = args[1]
            if args[2] == "ls":
                assert f"label={COMPOSE_PROJECT_LABEL}={LOCAL_PROJECT_NAME}" in args
                return CommandResult(0, "a" * 64 if kind == "network" else kind, "")
            if args[2] == "inspect":
                labels = (
                    {COMPOSE_PROJECT_LABEL: LOCAL_PROJECT_NAME}
                    if kind == unmarked
                    else owner
                )
                return CommandResult(
                    0,
                    json.dumps([{"Name": kind, "Id": "a" * 64, "Labels": labels}]),
                    "",
                )
        pytest.fail(f"Unexpected Docker call before ownership was established: {args}")

    manager = LocalManager(runner=_local_socket(runner, empty_storage=False))
    with pytest.raises(CLIError) as error:
        if action == "start":
            manager.start(compose_file=str(path))
        else:
            manager.destroy()
    assert error.value.code == "LOCAL_OWNERSHIP_UNVERIFIED"
    assert error.value.exit_code == ExitCode.NOT_FOUND
    assert unmarked in error.value.message
    assert "manually" in (error.value.hint or "")


def test_local_cli_template_outputs_raw_yaml_without_docker(cli_runner: CliRunner):
    with patch("weaviate_cli.commands.local.LocalManager") as mock_mgr:
        result = cli_runner.invoke(main, ["local", "template"])
        assert result.exit_code == 0, result.stderr
        assert result.stderr == ""
        assert f"image: {WEAVIATE_PINNED_IMAGE}" in result.stdout
        assert "# AUTHORIZATION_RBAC_ENABLED" in result.stdout

        json_res = cli_runner.invoke(main, ["local", "template", "--json"])
        assert json_res.exit_code == 0, json_res.stderr
        payload = json.loads(json_res.stdout)
        assert payload["data"]["pinned_version"] == "1.41.0"
        assert f"image: {WEAVIATE_PINNED_IMAGE}" in payload["data"]["template"]
        mock_mgr.assert_not_called()


def test_local_cli_start_rejects_conflicting_compose_and_vectorizer(
    cli_runner: CliRunner, tmp_path
):
    compose = tmp_path / "compose.yml"
    compose.write_text("services: {}\n", encoding="utf-8")

    result = cli_runner.invoke(
        main,
        [
            "local",
            "start",
            "--compose-file",
            str(compose),
            "--vectorizer",
            "none",
        ],
    )
    assert result.exit_code == 2
    payload = json.loads(result.stdout)
    assert payload["error"]["code"] == "CONFLICTING_OPTIONS"


def test_local_cli_destroy_requires_yes_and_emits_envelope(cli_runner: CliRunner):
    with patch("weaviate_cli.commands.local.LocalManager") as mock_cls:
        blocked = cli_runner.invoke(main, ["local", "destroy"])
        assert blocked.exit_code == 2
        assert json.loads(blocked.stdout)["error"]["code"] == "CONFIRMATION_REQUIRED"
        mock_cls.assert_not_called()

        mock_mgr = MagicMock()
        mock_mgr.destroy.return_value = {
            "project": LOCAL_PROJECT_NAME,
            "destroyed": True,
            "already_absent": False,
            "removed_containers": ["weaviate-cli-local-weaviate-1"],
            "removed_networks": ["weaviate-cli-local_default"],
            "removed_volumes": ["weaviate-cli-local_weaviate_data"],
            "warnings": [],
        }
        mock_cls.return_value = mock_mgr

        allowed = cli_runner.invoke(main, ["local", "destroy", "--yes"])
        assert allowed.exit_code == 0, allowed.stdout
        payload = json.loads(allowed.stdout)
        assert payload["data"]["destroyed"] is True
        assert payload["metadata"]["command"] == "local destroy"

        text_res = cli_runner.invoke(main, ["--no-json", "local", "destroy", "--yes"])
        assert text_res.exit_code == 0
        assert "Destroyed local Weaviate cluster" in text_res.stdout


def test_redact_env_masks_secrets_but_preserves_toggles_and_users():
    raw = {
        "AUTHENTICATION_APIKEY_ENABLED": "true",
        "AUTHENTICATION_APIKEY_ALLOWED_KEYS": "super-secret-key",
        "AUTHENTICATION_APIKEY_USERS": "admin",
        "AUTHENTICATION_DB_USERS_ENABLED": "true",
        "AUTHORIZATION_RBAC_ENABLED": "true",
        "OPENAI_APIKEY": "sk-1234",
        "AWS_SECRET_ACCESS_KEY": "aws-secret",
        "AZURE_STORAGE_CONNECTION_STRING": "storage-sentinel",
        "CUSTOM_ENDPOINT": "storage-sentinel",
        "CUSTOM_AUTH_TOKEN": "tok-xyz",
        "DB_PASSWORD": "pw",
        "CLUSTER_HOSTNAME": "node1",
    }
    redacted = redact_env(raw)
    assert redacted["AUTHENTICATION_APIKEY_ENABLED"] == "true"
    assert redacted["AUTHENTICATION_APIKEY_USERS"] == "admin"
    assert redacted["AUTHENTICATION_DB_USERS_ENABLED"] == "true"
    assert redacted["AUTHORIZATION_RBAC_ENABLED"] == "true"
    assert redacted["CLUSTER_HOSTNAME"] == "node1"
    assert redacted["AUTHENTICATION_APIKEY_ALLOWED_KEYS"] == "***REDACTED***"
    assert redacted["OPENAI_APIKEY"] == "***REDACTED***"
    assert redacted["AWS_SECRET_ACCESS_KEY"] == "***REDACTED***"
    assert redacted["CUSTOM_AUTH_TOKEN"] == "***REDACTED***"
    assert redacted["DB_PASSWORD"] == "***REDACTED***"
    assert "storage-sentinel" not in redacted.values()


def test_local_status_extracts_config_summary_and_optional_redacted_env():
    def runner(args: Sequence[str], stdin_text: str | None) -> CommandResult:
        cmd = list(args)
        if cmd[:2] == ["docker", "info"]:
            return CommandResult(0, "29.5.2\n", "")
        if cmd[:2] == ["docker", "ps"]:
            return CommandResult(0, "c1\n", "")
        if cmd[:2] == ["docker", "inspect"]:
            return CommandResult(
                0,
                json.dumps(
                    [
                        _container_inspect_entry(
                            name="weaviate-cli-local-weaviate-1",
                            service="weaviate",
                            image=WEAVIATE_PINNED_IMAGE,
                            http_port=8080,
                            grpc_port=50051,
                            mode="compose",
                            vectorizer=None,
                            env=[
                                "AUTHENTICATION_ANONYMOUS_ACCESS_ENABLED=false",
                                "AUTHENTICATION_APIKEY_ENABLED=true",
                                "AUTHENTICATION_APIKEY_ALLOWED_KEYS=top-secret",
                                "AUTHENTICATION_APIKEY_USERS=admin",
                                "AUTHENTICATION_DB_USERS_ENABLED=true",
                                "AUTHORIZATION_RBAC_ENABLED=true",
                                "MCP_SERVER_ENABLED=true",
                                "MCP_SERVER_WRITE_ACCESS_ENABLED=false",
                                "ENABLE_API_BASED_MODULES=true",
                                "ENABLE_MODULES=text2vec-transformers,reranker-transformers",
                                "DEFAULT_VECTORIZER_MODULE=text2vec-transformers",
                            ],
                        )
                    ]
                ),
                "",
            )
        raise AssertionError(cmd)

    manager = LocalManager(
        runner=runner,
        http_ready_checker=lambda _: 200,
        mcp_probe=lambda url, _: {"endpoint": f"{url}/v1/mcp", "available": True},
    )

    res_default = manager.status()
    assert res_default["config"] == {
        "anonymous_access": False,
        "apikey_auth": True,
        "db_users": True,
        "rbac": True,
        "mcp_enabled": True,
        "mcp_write_access": False,
        "api_based_modules": True,
        "default_vectorizer": "text2vec-transformers",
        "enable_modules": ["text2vec-transformers", "reranker-transformers"],
    }
    assert "env" not in res_default["services"][0]

    res_env = manager.status(show_env=True)
    svc_env = res_env["services"][0]["env"]
    assert svc_env["AUTHENTICATION_DB_USERS_ENABLED"] == "true"
    assert svc_env["AUTHENTICATION_APIKEY_ENABLED"] == "true"
    assert svc_env["AUTHENTICATION_APIKEY_ALLOWED_KEYS"] == "***REDACTED***"


def test_local_cli_status_and_logs_json_and_text(cli_runner: CliRunner):
    mock_mgr = MagicMock()
    mock_mgr.status.return_value = {
        "project": LOCAL_PROJECT_NAME,
        "state": "running",
        "mode": "default",
        "vectorizer": "transformers",
        "compose_file": None,
        "url": "http://127.0.0.1:8080",
        "grpc_url": "127.0.0.1:50051",
        "ready": True,
        "mcp": {"endpoint": "http://127.0.0.1:8080/v1/mcp", "available": True},
        "config": {
            "anonymous_access": True,
            "apikey_auth": False,
            "db_users": False,
            "rbac": False,
            "mcp_enabled": True,
            "mcp_write_access": True,
            "api_based_modules": True,
            "default_vectorizer": "text2vec-transformers",
            "enable_modules": ["text2vec-transformers"],
        },
        "services": [
            {
                "service": "weaviate",
                "container": "weaviate-cli-local-weaviate-1",
                "image": WEAVIATE_LATEST_IMAGE,
                "state": "running",
                "ports": {"8080/tcp": 8080, "50051/tcp": 50051},
                "env": {"AUTHENTICATION_ANONYMOUS_ACCESS_ENABLED": "true"},
            }
        ],
        "warnings": [],
    }
    mock_mgr.logs.return_value = {
        "project": LOCAL_PROJECT_NAME,
        "service": "weaviate",
        "container": "weaviate-cli-local-weaviate-1",
        "tail": 50,
        "logs": "line1\nline2",
    }

    with patch("weaviate_cli.commands.local.LocalManager", return_value=mock_mgr):
        st_json = cli_runner.invoke(main, ["local", "status", "--show-env"])
        assert st_json.exit_code == 0
        mock_mgr.status.assert_called_with(show_env=True)
        payload = json.loads(st_json.stdout)["data"]
        assert payload["url"] == "http://127.0.0.1:8080"
        assert payload["config"]["db_users"] is False

        st_text = cli_runner.invoke(
            main, ["--no-json", "local", "status", "--show-env"]
        )
        assert st_text.exit_code == 0
        assert "State:       running" in st_text.stdout
        assert (
            "Auth/RBAC:   anonymous=true, api_key=false, db_users=false, rbac=false"
            in st_text.stdout
        )
        assert "AUTHENTICATION_ANONYMOUS_ACCESS_ENABLED=true" in st_text.stdout
        assert "Native MCP:  available" in st_text.stdout

        lg_json = cli_runner.invoke(main, ["local", "logs", "--tail", "50"])
        assert lg_json.exit_code == 0
        assert json.loads(lg_json.stdout)["data"]["logs"] == "line1\nline2"

        lg_text = cli_runner.invoke(
            main, ["--no-json", "local", "logs", "--tail", "50"]
        )
        assert lg_text.exit_code == 0
        assert "line1\nline2" in lg_text.stdout
