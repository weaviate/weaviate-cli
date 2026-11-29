"""Click commands for the 'tenant' resource group."""

from __future__ import annotations

from typing import TYPE_CHECKING

import click

from weaviate_cli.completion.complete import collection_name_complete
from weaviate_cli.defaults import CreateTenantsDefaults
from weaviate_cli.errors import CLIError, ExitCode
from weaviate_cli.identifiers import TENANT
from weaviate_cli.runtime import (
    CONFIRMATION_HINT,
    DEFAULT_CONTEXT_SETTINGS,
    AXGroup,
    emit_error,
    emit_success,
    get_runtime,
    handle_command_error,
)
from weaviate_cli.utils import get_client_from_context

if TYPE_CHECKING:
    from weaviate import WeaviateClient


def _render_tenants(result: dict, *, verbose: bool, limit: int | None = None) -> None:
    displayed = result["tenants"]
    summary = result["summary"]
    truncated = summary["truncated"]
    missing_names = result.get("missing", [])
    if verbose:
        click.echo(f"{'Tenant Name':<30}{'Activity Status':<20}")
        for tenant in displayed:
            click.echo(f"{tenant['name']:<30}{tenant['activity_status']:<20}")
        if truncated:
            click.echo(
                f"Showing {len(displayed)} of {summary['total']} matching tenant(s) (truncated by --limit)."
            )
    else:
        click.echo(
            f"{'Number Tenants':<18}{'Active':<12}{'Inactive':<12}"
            f"{'Offloaded':<12}{'Offloading':<12}{'Onloading':<12}"
        )
        click.echo(
            f"{summary['total']:<18}{summary['active']:<12}"
            f"{summary['inactive']:<12}"
            f"{summary['offloaded']:<12}"
            f"{summary['offloading']:<12}"
            f"{summary['onloading']:<12}"
        )
        if displayed:
            max_preview = limit if limit is not None else 20
            preview_items = displayed[:max_preview]
            preview = ", ".join(
                f"{t['name']} ({t['activity_status']})" for t in preview_items
            )
            remaining = summary["total"] - len(preview_items)
            if remaining > 0:
                preview += (
                    f", ... (+{remaining} more; use --verbose, --limit, or --json)"
                )
            click.echo(f"Tenants: {preview}")

    if missing_names:
        click.echo(f"Missing: {', '.join(missing_names)}")


@click.group("tenant", cls=AXGroup)
def tenant_group() -> None:
    """Manage multi-tenancy tenants in Weaviate."""


@tenant_group.command(
    "create",
    context_settings=DEFAULT_CONTEXT_SETTINGS,
    epilog=(
        "\b\n"
        "Examples:\n"
        "  weaviate-cli tenant create tenant-a tenant-b --collection Articles\n"
        "  weaviate-cli tenant create tenant-c --collection Articles --state inactive"
    ),
)
@click.argument("tenants", nargs=-1, required=True)
@click.option(
    "--collection",
    required=True,
    help="The name of the collection to create tenants in.",
    shell_complete=collection_name_complete,
)
@click.option(
    "--state",
    default=CreateTenantsDefaults.state,
    type=click.Choice(["hot", "active", "cold", "inactive", "frozen", "offloaded"]),
    help=f"Initial tenant activity state (default: '{CreateTenantsDefaults.state}').",
)
@click.option(
    "--batch-size",
    default=CreateTenantsDefaults.tenant_batch_size,
    type=int,
    help="Number of tenants to create per batch (default: all in one batch).",
)
@click.option(
    "--json/--no-json",
    "json_output",
    default=None,
    help="Output JSON envelope (auto-enabled when stdout is not a TTY).",
)
@click.pass_context
def create_tenants_cli(
    ctx: click.Context,
    tenants: tuple[str, ...],
    collection: str,
    state: str,
    batch_size: int | None,
    json_output: bool | None,
) -> None:
    """Create one or more named tenants in a collection."""
    from weaviate_cli.managers.tenant_manager import TenantManager

    runtime = get_runtime(ctx, json_override=json_output)
    command = "tenant create"
    client: WeaviateClient | None = None
    try:
        client = get_client_from_context(ctx)
        tenant_manager = TenantManager(client)
        result = tenant_manager.create_tenants(
            collection=collection,
            tenant_batch_size=batch_size,
            state=state,
            tenants_list=list(tenants),
        )
        emit_success(
            runtime,
            result,
            command=command,
            text_renderer=lambda: click.echo(result["message"]),
        )
    except Exception as exc:
        handle_command_error(ctx, runtime, exc, command=command)
    finally:
        if client is not None:
            client.close()


@tenant_group.command(
    "list",
    context_settings=DEFAULT_CONTEXT_SETTINGS,
    epilog=(
        "\b\n"
        "Examples:\n"
        "  weaviate-cli tenant list --collection Articles\n"
        "  weaviate-cli tenant list --collection Articles --state offloaded --prefix acme- --limit 50"
    ),
)
@click.option(
    "--collection",
    required=True,
    help="The name of the collection to list tenants from.",
    shell_complete=collection_name_complete,
)
@click.option(
    "--state",
    default=None,
    type=click.Choice(
        [
            "hot",
            "active",
            "cold",
            "inactive",
            "frozen",
            "offloaded",
            "offloading",
            "onloading",
        ],
        case_sensitive=False,
    ),
    help="Filter tenants by activity state (including transitional offloading/onloading).",
)
@click.option(
    "--prefix",
    default=None,
    type=str,
    help="Filter tenants whose name starts with PREFIX.",
)
@click.option(
    "--limit",
    default=None,
    type=int,
    help="Maximum number of tenants to return/display (counts still reflect all matching tenants).",
)
@click.option("--verbose", is_flag=True, help="Print each tenant name and status.")
@click.option(
    "--json/--no-json",
    "json_output",
    default=None,
    help="Output JSON envelope (auto-enabled when stdout is not a TTY).",
)
@click.pass_context
def list_tenants_cli(
    ctx: click.Context,
    collection: str,
    state: str | None,
    prefix: str | None,
    limit: int | None,
    verbose: bool,
    json_output: bool | None,
) -> None:
    """List tenants in a collection (with optional state/prefix/limit filtering)."""
    from weaviate_cli.managers.tenant_manager import TenantManager

    runtime = get_runtime(ctx, json_override=json_output)
    command = "tenant list"
    if limit is not None and limit < 1:
        emit_error(
            runtime,
            CLIError(
                code="INVALID_LIMIT",
                message="--limit must be a positive integer (>= 1).",
                exit_code=ExitCode.USAGE,
            ),
            command=command,
        )
    client: WeaviateClient | None = None
    try:
        client = get_client_from_context(ctx)
        tenant_manager = TenantManager(client)
        result = tenant_manager.get_tenants(
            collection=collection,
            tenant_id=None,
            state=state,
            prefix=prefix,
            limit=limit,
        )
        emit_success(
            runtime,
            result,
            command=command,
            text_renderer=lambda: _render_tenants(result, verbose=verbose, limit=limit),
        )
    except Exception as exc:
        handle_command_error(ctx, runtime, exc, command=command)
    finally:
        if client is not None:
            client.close()


@tenant_group.command(
    "get",
    context_settings=DEFAULT_CONTEXT_SETTINGS,
    epilog=(
        "\b\n"
        "Examples:\n"
        "  weaviate-cli tenant get tenant-a --collection Articles\n"
        "  weaviate-cli tenant get tenant-a tenant-b --collection Articles"
    ),
)
@click.argument("tenants", nargs=-1, required=True)
@click.option(
    "--collection",
    required=True,
    help="The name of the collection containing the tenant(s).",
    shell_complete=collection_name_complete,
)
@click.option("--verbose", is_flag=True, help="Print verbose output.")
@click.option(
    "--json/--no-json",
    "json_output",
    default=None,
    help="Output JSON envelope (auto-enabled when stdout is not a TTY).",
)
@click.pass_context
def get_tenant_cli(
    ctx: click.Context,
    tenants: tuple[str, ...],
    collection: str,
    verbose: bool,
    json_output: bool | None,
) -> None:
    """Get details for one or more specific tenants in a collection."""
    from weaviate_cli.managers.tenant_manager import TenantManager

    runtime = get_runtime(ctx, json_override=json_output)
    command = "tenant get"
    client: WeaviateClient | None = None
    try:
        client = get_client_from_context(ctx)
        tenant_manager = TenantManager(client)
        result = tenant_manager.get_tenants(
            collection=collection, tenant_ids=list(tenants)
        )
        emit_success(
            runtime,
            result,
            command=command,
            text_renderer=lambda: _render_tenants(result, verbose=verbose),
        )
    except Exception as exc:
        handle_command_error(ctx, runtime, exc, command=command)
    finally:
        if client is not None:
            client.close()


@tenant_group.command(
    "update",
    context_settings=DEFAULT_CONTEXT_SETTINGS,
    epilog=(
        "\b\n"
        "Examples:\n"
        "  weaviate-cli tenant update tenant-a --collection Articles --state offloaded\n"
        "  weaviate-cli tenant update tenant-a tenant-b --collection Articles --state active"
    ),
)
@click.argument("tenants", type=TENANT, nargs=-1, required=True)
@click.option(
    "--collection",
    required=True,
    help="The name of the collection containing the tenants.",
    shell_complete=collection_name_complete,
)
@click.option(
    "--state",
    required=True,
    type=click.Choice(["hot", "active", "cold", "inactive", "frozen", "offloaded"]),
    help="Target activity state for the tenants.",
)
@click.option(
    "--json/--no-json",
    "json_output",
    default=None,
    help="Output JSON envelope (auto-enabled when stdout is not a TTY).",
)
@click.pass_context
def update_tenants_cli(
    ctx: click.Context,
    tenants: tuple[str, ...],
    collection: str,
    state: str,
    json_output: bool | None,
) -> None:
    """Update the activity state of one or more named tenants."""
    from weaviate_cli.managers.tenant_manager import TenantManager

    runtime = get_runtime(ctx, json_override=json_output)
    command = "tenant update"
    client: WeaviateClient | None = None
    try:
        client = get_client_from_context(ctx)
        tenant_manager = TenantManager(client)
        result = tenant_manager.update_tenants(
            collection=collection, state=state, tenants=list(tenants)
        )
        emit_success(
            runtime,
            result,
            command=command,
            text_renderer=lambda: click.echo(result["message"]),
        )
    except Exception as exc:
        handle_command_error(ctx, runtime, exc, command=command)
    finally:
        if client is not None:
            client.close()


@tenant_group.command(
    "delete",
    context_settings=DEFAULT_CONTEXT_SETTINGS,
    epilog=(
        "\b\n"
        "Examples:\n"
        "  weaviate-cli tenant delete tenant-b --collection Articles --yes\n"
        "  weaviate-cli tenant delete tenant-a tenant-b --collection Articles --yes"
    ),
)
@click.argument("tenants", nargs=-1, required=True)
@click.option(
    "--collection",
    required=True,
    help="The name of the collection containing the tenants.",
    shell_complete=collection_name_complete,
)
@click.option(
    "-y",
    "--yes",
    is_flag=True,
    default=False,
    help="Confirm destructive tenant deletion (required).",
)
@click.option(
    "--json/--no-json",
    "json_output",
    default=None,
    help="Output JSON envelope (auto-enabled when stdout is not a TTY).",
)
@click.pass_context
def delete_tenants_cli(
    ctx: click.Context,
    tenants: tuple[str, ...],
    collection: str,
    yes: bool,
    json_output: bool | None,
) -> None:
    """Delete one or more named tenants from a collection (requires --yes)."""
    from weaviate_cli.managers.tenant_manager import TenantManager

    runtime = get_runtime(ctx, json_override=json_output)
    command = "tenant delete"

    if not yes:
        tenant_label = (
            f"tenant '{tenants[0]}'"
            if len(tenants) == 1
            else f"{len(tenants)} tenants ({', '.join(tenants)})"
        )
        emit_error(
            runtime,
            CLIError(
                code="CONFIRMATION_REQUIRED",
                message=(
                    f"Deleting {tenant_label} from collection '{collection}' "
                    "is destructive and requires --yes."
                ),
                exit_code=ExitCode.USAGE,
                hint=CONFIRMATION_HINT,
            ),
            command=command,
        )

    client: WeaviateClient | None = None
    try:
        client = get_client_from_context(ctx)
        tenant_manager = TenantManager(client)
        result = tenant_manager.delete_tenants(
            collection=collection, tenants_list=list(tenants)
        )
        emit_success(
            runtime,
            result,
            command=command,
            text_renderer=lambda: click.echo(result["message"]),
        )
    except Exception as exc:
        handle_command_error(ctx, runtime, exc, command=command)
    finally:
        if client is not None:
            client.close()
