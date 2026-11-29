"""Click commands for the 'export' resource group."""

from __future__ import annotations

from typing import TYPE_CHECKING

import click

from weaviate_cli.defaults import (
    CancelExportCollectionDefaults,
    CreateExportCollectionDefaults,
    GetExportCollectionDefaults,
)
from weaviate_cli.identifiers import BACKUP_OR_EXPORT_ID
from weaviate_cli.runtime import (
    DEFAULT_CONTEXT_SETTINGS,
    AXGroup,
    emit_success,
    emit_success_message,
    get_runtime,
    handle_command_error,
)
from weaviate_cli.utils import get_client_from_context

if TYPE_CHECKING:
    from weaviate import WeaviateClient


def _render_export_status(result: dict) -> None:
    click.echo(f"Export ID: {result['export_id']}")
    click.echo(f"Backend: {result['backend']}")
    click.echo(f"Path: {result['path']}")
    click.echo(f"Status: {result['status']}")
    if result["collections"]:
        click.echo(f"Collections: {', '.join(result['collections'])}")
    if result.get("started_at"):
        click.echo(f"Started at: {result.get('started_at')}")
    if result.get("error"):
        click.echo(f"Error: {result.get('error')}")
    if result.get("took_in_ms") is not None:
        click.echo(f"Took: {result.get('took_in_ms')}ms")
    if "shard_status" in result:
        click.echo("Shard Status:")
        for collection, shards in result["shard_status"].items():
            click.echo(f"  {collection}:")
            for shard, progress in shards.items():
                status_line = f"    {shard}: {progress['status']} ({progress['objects_exported']} objects)"
                if progress.get("error"):
                    status_line += f" - Error: {progress.get('error')}"
                if progress.get("skip_reason"):
                    status_line += f" - Skipped: {progress.get('skip_reason')}"
                click.echo(status_line)


def _render_export_created(export_id: str, result: dict) -> None:
    click.echo(
        f"Export '{export_id}' created successfully with status '{result['status']}'."
    )
    if result["collections"]:
        click.echo(f"Collections: {', '.join(result['collections'])}")


@click.group("export", cls=AXGroup)
def export_group() -> None:
    """Manage collection exports in Weaviate."""


@export_group.command("create", context_settings=DEFAULT_CONTEXT_SETTINGS)
@click.argument("export_id")
@click.option(
    "--backend",
    default=CreateExportCollectionDefaults.backend,
    type=click.Choice(["filesystem", "s3", "gcs", "azure"]),
    help=f"Export storage backend (default: '{CreateExportCollectionDefaults.backend}').",
)
@click.option(
    "--file-format",
    default=CreateExportCollectionDefaults.file_format,
    type=click.Choice(["parquet"]),
    help=f"Export file format (default: '{CreateExportCollectionDefaults.file_format}').",
)
@click.option(
    "--include",
    default=CreateExportCollectionDefaults.include,
    help="Comma separated list of collections to include in the export.",
)
@click.option(
    "--exclude",
    default=CreateExportCollectionDefaults.exclude,
    help="Comma separated list of collections to exclude from the export.",
)
@click.option(
    "--wait",
    is_flag=True,
    default=CreateExportCollectionDefaults.wait,
    help="Wait for the export to complete before returning.",
)
@click.option(
    "--json/--no-json",
    "json_output",
    default=None,
    help="Output JSON envelope (auto-enabled when stdout is not a TTY).",
)
@click.pass_context
def create_export_cli(
    ctx: click.Context,
    export_id: str,
    backend: str,
    file_format: str,
    include: str | None,
    exclude: str | None,
    wait: bool,
    json_output: bool | None,
) -> None:
    """Create a collection export in Weaviate."""
    from weaviate_cli.managers.export_manager import ExportManager

    runtime = get_runtime(ctx, json_override=json_output)
    command = "export create"
    client: WeaviateClient | None = None
    try:
        client = get_client_from_context(ctx)
        export_manager = ExportManager(client)
        result = export_manager.create_export(
            export_id=export_id,
            backend=backend,
            file_format=file_format,
            include=include,
            exclude=exclude,
            wait=wait,
        )
        emit_success(
            runtime,
            result,
            command=command,
            text_renderer=lambda: _render_export_created(export_id, result),
        )
    except Exception as exc:
        handle_command_error(ctx, runtime, exc, command=command)
    finally:
        if client is not None:
            client.close()


@export_group.command("get", context_settings=DEFAULT_CONTEXT_SETTINGS)
@click.argument("export_id")
@click.option(
    "--backend",
    default=GetExportCollectionDefaults.backend,
    type=click.Choice(["filesystem", "s3", "gcs", "azure"]),
    help=f"Export storage backend (default: '{GetExportCollectionDefaults.backend}').",
)
@click.option(
    "--json/--no-json",
    "json_output",
    default=None,
    help="Output JSON envelope (auto-enabled when stdout is not a TTY).",
)
@click.pass_context
def get_export_cli(
    ctx: click.Context,
    export_id: str,
    backend: str,
    json_output: bool | None,
) -> None:
    """Get the status of a collection export."""
    from weaviate_cli.managers.export_manager import ExportManager

    runtime = get_runtime(ctx, json_override=json_output)
    command = "export get"
    client: WeaviateClient | None = None
    try:
        client = get_client_from_context(ctx)
        export_manager = ExportManager(client)
        result = export_manager.get_export_status(export_id=export_id, backend=backend)
        emit_success(
            runtime,
            result,
            command=command,
            text_renderer=lambda: _render_export_status(result),
        )
    except Exception as exc:
        handle_command_error(ctx, runtime, exc, command=command)
    finally:
        if client is not None:
            client.close()


@export_group.command("cancel", context_settings=DEFAULT_CONTEXT_SETTINGS)
@click.argument("export_id", type=BACKUP_OR_EXPORT_ID)
@click.option(
    "--backend",
    default=CancelExportCollectionDefaults.backend,
    type=click.Choice(["filesystem", "s3", "gcs", "azure"]),
    help=f"Export storage backend (default: '{CancelExportCollectionDefaults.backend}').",
)
@click.option(
    "--json/--no-json",
    "json_output",
    default=None,
    help="Output JSON envelope (auto-enabled when stdout is not a TTY).",
)
@click.pass_context
def cancel_export_cli(
    ctx: click.Context,
    export_id: str,
    backend: str,
    json_output: bool | None,
) -> None:
    """Cancel an in-progress collection export."""
    from weaviate_cli.managers.export_manager import ExportManager

    runtime = get_runtime(ctx, json_override=json_output)
    command = "export cancel"
    client: WeaviateClient | None = None
    try:
        client = get_client_from_context(ctx)
        export_manager = ExportManager(client)
        export_manager.cancel_export(export_id=export_id, backend=backend)
        emit_success_message(
            runtime, command, f"Export '{export_id}' canceled successfully."
        )
    except Exception as exc:
        handle_command_error(ctx, runtime, exc, command=command)
    finally:
        if client is not None:
            client.close()
