"""Click commands for the 'shard' resource group."""

from __future__ import annotations

from typing import TYPE_CHECKING

import click

from weaviate_cli.completion.complete import collection_name_complete
from weaviate_cli.defaults import GetShardsDefaults, UpdateShardsDefaults
from weaviate_cli.errors import CLIError, ExitCode
from weaviate_cli.runtime import (
    CONFIRMATION_HINT,
    DEFAULT_CONTEXT_SETTINGS,
    AXGroup,
    emit_success,
    get_runtime,
    handle_command_error,
    require_confirmation,
)
from weaviate_cli.utils import get_client_from_context

if TYPE_CHECKING:
    from weaviate import WeaviateClient


@click.group("shard", cls=AXGroup)
def shard_group() -> None:
    """Inspect and manage collection shards."""


@shard_group.command("list", context_settings=DEFAULT_CONTEXT_SETTINGS)
@click.option(
    "--collection",
    default=GetShardsDefaults.collection,
    help="Filter shards to a specific collection.",
    shell_complete=collection_name_complete,
)
@click.option(
    "--json/--no-json",
    "json_output",
    default=None,
    help="Output JSON envelope (auto-enabled when stdout is not a TTY).",
)
@click.pass_context
def list_shards_cli(
    ctx: click.Context, collection: str | None, json_output: bool | None
) -> None:
    """List shards for all collections or a specific collection."""
    from weaviate_cli.managers.shard_manager import ShardManager

    runtime = get_runtime(ctx, json_override=json_output)
    command = "shard list"
    client: WeaviateClient | None = None
    try:
        client = get_client_from_context(ctx)
        groups = ShardManager(client).iter_shards(collection)
        if runtime.json_output:
            rows = [
                {
                    "collection": name,
                    "shards": [
                        {
                            "name": getattr(s, "name", "N/A"),
                            "status": str(getattr(s, "status", "N/A")),
                            "vector_queue_length": getattr(
                                s, "vector_queue_size", None
                            ),
                        }
                        for s in shards
                    ],
                    "total_shards": len(shards),
                }
                for name, shards in groups
            ]
            data = (
                rows[0]
                if collection is not None
                else {"collections": rows, "total_collections": len(rows)}
            )
            emit_success(runtime, data, command=command)
        else:
            total = 0
            for name, shards in groups:
                total += 1
                click.echo(f"Collection {name:<29}: Shards {len(shards):<15}")
                for shard in shards:
                    click.echo(
                        f"Shard Name: {getattr(shard, 'name', 'N/A')}, Status: {getattr(shard, 'status', 'N/A')}, Queue Length: {getattr(shard, 'vector_queue_size', 'N/A')}"
                    )
            if collection is None:
                click.echo(f"{'':<30}{'':<16}")
                click.echo(f"Total: {total} collections")
    except Exception as exc:
        handle_command_error(ctx, runtime, exc, command=command)
    finally:
        if client is not None:
            client.close()


@shard_group.command("update", context_settings=DEFAULT_CONTEXT_SETTINGS)
@click.option(
    "--collection",
    default=UpdateShardsDefaults.collection,
    help="The name of the collection to update shards for.",
    shell_complete=collection_name_complete,
)
@click.option(
    "--status",
    default=UpdateShardsDefaults.status,
    type=click.Choice(["READY", "READONLY"]),
    help=f"Target shard status (default: '{UpdateShardsDefaults.status}').",
)
@click.option(
    "--shards",
    default=UpdateShardsDefaults.shards,
    help="Comma separated list of shard names to update.",
)
@click.option(
    "--all",
    "update_all",
    is_flag=True,
    help="Update shards across all collections (requires --yes).",
)
@click.option(
    "-y",
    "--yes",
    is_flag=True,
    default=False,
    help="Confirm updates to multiple shards, all shards in a collection, or all collections.",
)
@click.option(
    "--json/--no-json",
    "json_output",
    default=None,
    help="Output JSON envelope (auto-enabled when stdout is not a TTY).",
)
@click.pass_context
def update_shards_cli(
    ctx: click.Context,
    status: str,
    collection: str | None,
    shards: str | None,
    update_all: bool,
    yes: bool,
    json_output: bool | None,
) -> None:
    """Update shard statuses."""
    from weaviate_cli.managers.shard_manager import ShardManager

    runtime = get_runtime(ctx, json_override=json_output)
    command = "shard update"

    if not update_all and collection is None:
        handle_command_error(
            ctx,
            runtime,
            CLIError(
                code="MISSING_TARGET",
                message="Either --collection or --all must be specified.",
                exit_code=ExitCode.USAGE,
                hint="Specify --collection and a shard selector, or --all.",
            ),
            command=command,
        )
    if shards is not None and any(not name.strip() for name in shards.split(",")):
        handle_command_error(
            ctx,
            runtime,
            ValueError("--shards cannot contain an empty name."),
            command=command,
        )
    if update_all or shards is None or "," in shards:
        require_confirmation(
            runtime,
            yes=yes,
            command=command,
            message="Updating multiple or all shards requires --yes.",
            hint=CONFIRMATION_HINT,
        )

    client: WeaviateClient | None = None
    try:
        client = get_client_from_context(ctx)
        updates = ShardManager(client).iter_shard_updates(
            status=status, collection=collection, shards=shards, all=update_all
        )
        if runtime.json_output:
            rows = [
                {"collection": name, "shards_updated": selected}
                for name, selected in updates
            ]
            data = {
                "status": "success",
                **(
                    {"state": status, "collections": rows}
                    if update_all
                    else {**rows[0], "state": status}
                ),
            }
            emit_success(runtime, data, command=command)
        else:
            for name, selected in updates:
                click.echo(
                    f"Shards '{selected}' updated to state '{status}' for collection '{name}'"
                )
    except Exception as exc:
        handle_command_error(ctx, runtime, exc, command=command)
    finally:
        if client is not None:
            client.close()


@shard_group.command("state", context_settings=DEFAULT_CONTEXT_SETTINGS)
@click.argument("collection", shell_complete=collection_name_complete)
@click.option(
    "--shard",
    default=None,
    help="Filter sharding state to a specific shard.",
)
@click.option(
    "--json/--no-json",
    "json_output",
    default=None,
    help="Output JSON envelope (auto-enabled when stdout is not a TTY).",
)
@click.pass_context
def shard_state_cli(
    ctx: click.Context,
    collection: str,
    shard: str | None,
    json_output: bool | None,
) -> None:
    """Inspect sharding state for a collection."""
    from weaviate.exceptions import UnexpectedStatusCodeError

    from weaviate_cli.managers.cluster_manager import ClusterManager

    runtime = get_runtime(ctx, json_override=json_output)
    command = "shard state"
    client: WeaviateClient | None = None
    try:
        client = get_client_from_context(ctx)
        manager = ClusterManager(client, click.echo)
        try:
            state = manager.query_sharding_state(collection, shard)
        except Exception as exc:
            status_code = getattr(exc, "status_code", None)
            if status_code is None and isinstance(
                exc.__cause__, UnexpectedStatusCodeError
            ):
                status_code = getattr(exc.__cause__, "status_code", None)
            if status_code == 501:
                raise CLIError(
                    code="SHARDING_STATE_UNSUPPORTED",
                    message=(
                        f"Sharding state endpoint returned HTTP 501 Not Implemented for "
                        f"collection '{collection}'."
                    ),
                    exit_code=ExitCode.RUNTIME,
                    hint=(
                        "The sharding-state endpoint requires a cluster with replication "
                        "enabled. Use 'weaviate-cli shard list --collection "
                        f"{collection}' or 'weaviate-cli node list --collection "
                        f"{collection}' to inspect shard status."
                    ),
                    details={"status_code": 501},
                ) from exc
            raise
        if not state:
            raise CLIError(
                code="SHARDING_STATE_NOT_FOUND",
                message=f"No sharding state found for collection '{collection}'.",
                exit_code=ExitCode.NOT_FOUND,
            )

        shards_data = [
            {
                "name": s.name,
                "replicas": list(s.replicas) if s.replicas else [],
            }
            for s in state.shards
        ]

        def _render_text() -> None:
            if shard:
                click.echo(
                    f"Sharding state for collection '{collection}', shard '{shard}':"
                )
            else:
                click.echo(f"Sharding state for collection '{collection}':")
            manager.print_sharding_state(state, json_output=False)

        emit_success(
            runtime,
            {"collection": collection, "shards": shards_data},
            command=command,
            text_renderer=_render_text,
        )
    except Exception as exc:
        handle_command_error(ctx, runtime, exc, command=command)
    finally:
        if client is not None:
            client.close()
