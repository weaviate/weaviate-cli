"""Click commands for the 'node' resource group."""

from __future__ import annotations

from typing import TYPE_CHECKING

import click
from prettytable import PrettyTable

from weaviate_cli.completion.complete import collection_name_complete
from weaviate_cli.defaults import GetNodesDefaults
from weaviate_cli.errors import CLIError, ExitCode
from weaviate_cli.runtime import (
    DEFAULT_CONTEXT_SETTINGS,
    AXGroup,
    emit_success,
    get_runtime,
    handle_command_error,
)
from weaviate_cli.utils import get_client_from_context

if TYPE_CHECKING:
    from weaviate import WeaviateClient


def _render_cluster_statistics(payload: dict) -> None:
    node_entries = payload["nodes"]
    click.echo(f"Cluster Synchronized: {payload['synchronized']}")
    if not node_entries:
        click.echo("No node statistics reported.")
    else:
        table = PrettyTable()
        table.field_names = [
            "Node",
            "Status",
            "Ready",
            "Raft State",
            "Leader",
            "Term",
            "Applied/Commit",
            "FSM Pending",
            "Voter",
        ]
        table.align = "l"
        for node in node_entries:
            raft = node["raft"] or {}
            applied = raft.get("applied_index", "-")
            commit = raft.get("commit_index", "-")
            table.add_row(
                [
                    node["name"],
                    node["status"],
                    node["ready"],
                    raft.get("state", "-"),
                    node["leader_id"] or "-",
                    raft.get("term", "-"),
                    f"{applied}/{commit}",
                    raft.get("fsm_pending", "-"),
                    node["is_voter"],
                ]
            )
        click.echo(table)


def _node_distribution(row: dict) -> str:
    return ", ".join(
        f"{node}: {count}" for node, count in row["node_distribution"].items()
    )


def _render_nodes(result: dict, *, minimal: bool) -> None:
    table = PrettyTable()
    if "nodes" in result:
        table.field_names = ["Node Name", "Status", "Version"] + (
            [] if minimal else ["Object Count", "Shard Count"]
        )
        for node in result["nodes"]:
            row = [node["name"], node["status"], node["version"]]
            if not minimal:
                row.extend([node["object_count"], node["shard_count"]])
            table.add_row(row)
    elif "collections" in result:
        table.field_names = [
            "Col. Name",
            "Repl. Factor",
            "Node Distribution",
            "Total Objects",
        ]
        for col in result["collections"]:
            table.add_row(
                [
                    col["name"],
                    col["replication_factor"],
                    _node_distribution(col),
                    col["total_objects"],
                ]
            )
    else:
        collection = result.get("collection")
        if collection and not result["shards"]:
            click.echo(f"No shards found for collection '{collection}'")
            return
        if collection:
            click.echo(
                f"\nCollection: {collection} (Replication Factor: {result['replication_factor']})"
            )
        table.field_names = [
            "Shard Name",
            *([] if collection else ["Collection"]),
            "Node Distribution",
            "Status",
            "Queue Length",
            "Compressed",
            "Loaded",
        ]
        for shard in result["shards"]:
            table.add_row(
                [
                    shard["name"],
                    *([] if collection else [shard["collection"]]),
                    _node_distribution(shard),
                    shard["status"],
                    shard["vector_queue_length"],
                    shard["compressed"],
                    shard["loaded"],
                ]
            )
    click.echo(table)


@click.group("node", cls=AXGroup)
def node_group() -> None:
    """Inspect Weaviate cluster nodes and Raft consensus statistics."""


@node_group.command(
    "list",
    context_settings=DEFAULT_CONTEXT_SETTINGS,
    epilog=(
        "\b\n"
        "Examples:\n"
        "  weaviate-cli node list --minimal\n"
        "  weaviate-cli node list --shards\n"
        "  weaviate-cli node list --collection Articles --shard shard-1"
    ),
)
@click.option(
    "--minimal",
    is_flag=True,
    help="Get minimal node information (fast for large clusters).",
)
@click.option(
    "--shards",
    is_flag=True,
    help="Show per-shard node information (including async vector queue length and compression).",
)
@click.option(
    "--collections",
    is_flag=True,
    help="Show per-collection node information.",
)
@click.option(
    "--collection",
    default=GetNodesDefaults.collection,
    help="Filter shard details to a specific collection (may be combined with --shards and --shard).",
    shell_complete=collection_name_complete,
)
@click.option(
    "--shard",
    default=None,
    type=str,
    help="Filter shard details to a specific shard name (may be combined with --shards and --collection).",
)
@click.option(
    "--json/--no-json",
    "json_output",
    default=None,
    help="Output JSON envelope (auto-enabled when stdout is not a TTY).",
)
@click.pass_context
def list_nodes_cli(
    ctx: click.Context,
    minimal: bool,
    shards: bool,
    collections: bool,
    collection: str | None,
    shard: str | None,
    json_output: bool | None,
) -> None:
    """List cluster nodes and their status."""
    from weaviate_cli.managers.node_manager import NodeManager

    runtime = get_runtime(ctx, json_override=json_output)
    command = "node list"
    client: WeaviateClient | None = None
    try:
        shard_view = bool(shards or collection or shard)
        if sum([shard_view, collections, minimal]) > 1:
            raise CLIError(
                code="CONFLICTING_OPTIONS",
                message=(
                    "Shard options (--shards, --collection, --shard) cannot be combined "
                    "with --minimal or --collections, and --minimal cannot be combined "
                    "with --collections."
                ),
                exit_code=ExitCode.USAGE,
            )
        client = get_client_from_context(ctx)
        node_man = NodeManager(client)
        result = node_man.get_nodes(
            minimal=minimal,
            shards=shards,
            collections=collections,
            collection=collection,
            shard=shard,
            include_empty_replication_factor=runtime.json_output,
        )
        emit_success(
            runtime,
            result,
            command=command,
            text_renderer=lambda: _render_nodes(result, minimal=minimal),
        )
    except Exception as exc:
        handle_command_error(ctx, runtime, exc, command=command)
    finally:
        if client is not None:
            client.close()


@node_group.command(
    "stats",
    context_settings=DEFAULT_CONTEXT_SETTINGS,
    epilog=(
        "\b\nExamples:\n  weaviate-cli node stats\n  weaviate-cli node stats --no-json"
    ),
)
@click.option(
    "--json/--no-json",
    "json_output",
    default=None,
    help="Output JSON envelope (auto-enabled when stdout is not a TTY).",
)
@click.pass_context
def node_stats_cli(
    ctx: click.Context,
    json_output: bool | None,
) -> None:
    """Show Raft consensus and cluster synchronization statistics (/v1/cluster/statistics)."""
    from weaviate_cli.managers.node_manager import NodeManager

    runtime = get_runtime(ctx, json_override=json_output)
    command = "node stats"
    client: WeaviateClient | None = None
    try:
        client = get_client_from_context(ctx)
        node_man = NodeManager(client)
        result = node_man.get_cluster_statistics()
        emit_success(
            runtime,
            result,
            command=command,
            text_renderer=lambda: _render_cluster_statistics(result),
        )
    except Exception as exc:
        handle_command_error(ctx, runtime, exc, command=command)
    finally:
        if client is not None:
            client.close()
