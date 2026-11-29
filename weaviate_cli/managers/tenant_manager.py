import json

import click
import semver
from weaviate import WeaviateClient
from weaviate.collections.classes.tenants import Tenant, TenantActivityStatus

from weaviate_cli.defaults import (
    CreateTenantsDefaults,
    DeleteTenantsDefaults,
    GetTenantsDefaults,
    UpdateTenantsDefaults,
)
from weaviate_cli.errors import CLIError, ExitCode

TENANT_MUTABLE_STATE_MAP: dict[str, TenantActivityStatus] = {
    "hot": TenantActivityStatus.ACTIVE,
    "active": TenantActivityStatus.ACTIVE,
    "cold": TenantActivityStatus.INACTIVE,
    "inactive": TenantActivityStatus.INACTIVE,
    "frozen": TenantActivityStatus.OFFLOADED,
    "offloaded": TenantActivityStatus.OFFLOADED,
}

TENANT_FILTER_STATE_MAP: dict[str, TenantActivityStatus] = {
    **TENANT_MUTABLE_STATE_MAP,
    "offloading": TenantActivityStatus.OFFLOADING,
    "onloading": TenantActivityStatus.ONLOADING,
}

_NORMALIZE_STATUS_MAP: dict[TenantActivityStatus, TenantActivityStatus] = {
    TenantActivityStatus.ACTIVE: TenantActivityStatus.ACTIVE,
    TenantActivityStatus.HOT: TenantActivityStatus.ACTIVE,
    TenantActivityStatus.INACTIVE: TenantActivityStatus.INACTIVE,
    TenantActivityStatus.COLD: TenantActivityStatus.INACTIVE,
    TenantActivityStatus.OFFLOADED: TenantActivityStatus.OFFLOADED,
    TenantActivityStatus.FROZEN: TenantActivityStatus.OFFLOADED,
    TenantActivityStatus.OFFLOADING: TenantActivityStatus.OFFLOADING,
    TenantActivityStatus.ONLOADING: TenantActivityStatus.ONLOADING,
}


def _normalize_activity_status(status: TenantActivityStatus) -> TenantActivityStatus:
    return _NORMALIZE_STATUS_MAP.get(status, status)


class TenantManager:
    def __init__(self, client: WeaviateClient):
        self.client = client

    def create_tenants(
        self,
        collection: str | None = CreateTenantsDefaults.collection,
        tenant_suffix: str = CreateTenantsDefaults.tenant_suffix,
        number_tenants: int = CreateTenantsDefaults.number_tenants,
        tenant_batch_size: int | None = CreateTenantsDefaults.tenant_batch_size,
        state: str = CreateTenantsDefaults.state,
        tenants_list: list[str] | None = None,
        json_output: bool = False,
    ) -> None:
        """
        Create tenants for a given collection in Weaviate.
        """
        if not collection:
            raise CLIError(
                code="MISSING_COLLECTION",
                message="Collection name is required.",
                exit_code=ExitCode.USAGE,
            )

        if not self.client.collections.exists(collection):
            raise CLIError(
                code="COLLECTION_NOT_FOUND",
                message=f"Collection '{collection}' does not exist in Weaviate.",
                exit_code=ExitCode.NOT_FOUND,
                hint="Run 'weaviate-cli collection list' to see existing collections.",
            )

        version = semver.Version.parse(self.client.get_meta()["version"])
        col = self.client.collections.get(collection)

        if not col.config.get().multi_tenancy_config.enabled:
            raise CLIError(
                code="MULTI_TENANCY_DISABLED",
                message=f"Collection '{col.name}' does not have multi-tenancy enabled.",
                exit_code=ExitCode.USAGE,
                hint='Enable "multiTenancyConfig": {"enabled": true} when creating the collection.',
            )

        target_status = TENANT_MUTABLE_STATE_MAP[state]

        # When explicit tenant names are provided, check existence with targeted
        # get_by_names() (>= 1.25.0) instead of scanning every tenant in the collection.
        deduped_list: list[str] | None = None
        if tenants_list is not None:
            deduped_list = list(dict.fromkeys(tenants_list))
            if version.compare(semver.Version.parse("1.25.0")) < 0:
                existing_tenants = col.tenants.get()
            else:
                existing_tenants = col.tenants.get_by_names(deduped_list)
        else:
            existing_tenants = col.tenants.get()

        # Resolve tenant names to create
        new_tenant_names = self._resolve_tenant_names_to_create(
            existing_tenants=existing_tenants,
            tenant_suffix=tenant_suffix,
            number_tenants=number_tenants,
            tenants_list=deduped_list,
        )

        # Filter out already existing tenants
        new_tenant_names = [
            name for name in new_tenant_names if name not in existing_tenants
        ]

        # Create the new tenants
        tenants = [
            Tenant(name=name, activity_status=target_status)
            for name in new_tenant_names
        ]

        if not tenants:
            if json_output:
                click.echo(
                    json.dumps(
                        {
                            "status": "success",
                            "tenants_created": 0,
                            "message": f"No new tenants to create for collection '{col.name}'",
                        }
                    )
                )
            else:
                click.echo(f"No new tenants to create for collection '{col.name}'")
            return

        # Create tenants (in batches if specified)
        if tenant_batch_size:
            for i in range(0, len(tenants), tenant_batch_size):
                batch = tenants[i : i + tenant_batch_size]
                col.tenants.create(batch)
        else:
            col.tenants.create(tenants)

        # Verify creation
        self._verify_tenant_creation(
            collection=col,
            version=version,
            new_tenant_names=new_tenant_names,
            expected_status=target_status,
        )

        status_label = target_status.value
        if json_output:
            click.echo(
                json.dumps(
                    {
                        "status": "success",
                        "tenants_created": len(new_tenant_names),
                        "message": f"{len(new_tenant_names)} tenants added with status '{status_label}' for collection '{col.name}'",
                    }
                )
            )
        else:
            click.echo(
                f"{len(new_tenant_names)} tenants added with status '{status_label}' for collection '{col.name}'"
            )

    def _resolve_tenant_names_to_create(
        self,
        existing_tenants: dict,
        tenant_suffix: str,
        number_tenants: int,
        tenants_list: list[str] | None,
    ) -> list[str]:
        """
        Determine which tenant names to create.

        Cases:
        1. Explicit tenants_list provided: use those names directly
        2. Auto-generate with suffix: find highest existing index for this suffix, continue from there
        """
        # Case 1: Explicit tenant list
        if tenants_list is not None:
            return tenants_list

        # Case 2: Auto-generate with suffix pattern
        # Only look at existing tenants matching this suffix (ignore others)
        highest_index = -1

        for tenant_name in existing_tenants:
            if tenant_name.startswith(f"{tenant_suffix}-"):
                try:
                    index = int(tenant_name[len(f"{tenant_suffix}-") :])
                    highest_index = max(highest_index, index)
                except ValueError:
                    # Tenant matches prefix but doesn't follow pattern - skip it
                    continue

        start_index = highest_index + 1
        return [
            f"{tenant_suffix}-{i}"
            for i in range(start_index, start_index + number_tenants)
        ]

    def _verify_tenant_creation(
        self,
        collection,
        version: semver.Version,
        new_tenant_names: list[str],
        expected_status: TenantActivityStatus,
    ) -> None:
        """Verify all requested tenants were created with correct status."""
        if version.compare(semver.Version.parse("1.25.0")) < 0:
            created_tenants = {
                name: tenant
                for name, tenant in collection.tenants.get().items()
                if name in new_tenant_names
            }
        else:
            created_tenants = collection.tenants.get_by_names(new_tenant_names)

        if len(created_tenants) != len(new_tenant_names):
            missing = set(new_tenant_names) - set(created_tenants.keys())
            raise Exception(
                f"Not all requested tenants were created. Missing: {', '.join(missing)}"
            )

        for tenant_name, tenant in created_tenants.items():
            if tenant.activity_status != expected_status:
                raise Exception(
                    f"Tenant '{tenant_name}' has status '{tenant.activity_status.value}', expected '{expected_status.value}'"
                )

    def delete_tenants(
        self,
        collection: str | None = DeleteTenantsDefaults.collection,
        tenant_suffix: str = DeleteTenantsDefaults.tenant_suffix,
        number_tenants: int = DeleteTenantsDefaults.number_tenants,
        tenants_list: list | None = DeleteTenantsDefaults.tenants,
        json_output: bool = False,
    ) -> None:
        """Delete tenants for a given collection in Weaviate."""
        if not collection:
            raise CLIError(
                code="MISSING_COLLECTION",
                message="Collection name is required.",
                exit_code=ExitCode.USAGE,
            )

        if not self.client.collections.exists(collection):
            raise CLIError(
                code="COLLECTION_NOT_FOUND",
                message=f"Collection '{collection}' does not exist in Weaviate.",
                exit_code=ExitCode.NOT_FOUND,
                hint="Run 'weaviate-cli collection list' to see existing collections.",
            )

        col = self.client.collections.get(collection)

        if not col.config.get().multi_tenancy_config.enabled:
            raise CLIError(
                code="MULTI_TENANCY_DISABLED",
                message=f"Collection '{col.name}' does not have multi-tenancy enabled.",
                exit_code=ExitCode.USAGE,
            )

        try:
            if tenants_list:
                deleting_tenants = col.tenants.get_by_names(tenants_list)
            else:
                if tenant_suffix == "*":
                    if not json_output:
                        click.echo(
                            f"Deleting {number_tenants} existing tenants from {col.name} (not taking into account the tenant suffix)"
                        )
                    tenants_list_with_suffix = col.tenants.get()
                else:
                    tenants_list_with_suffix = {
                        name: tenant
                        for name, tenant in col.tenants.get().items()
                        if name.startswith(tenant_suffix)
                    }
                total_tenants = len(tenants_list_with_suffix)
                if total_tenants == 0:
                    raise CLIError(
                        code="TENANT_NOT_FOUND",
                        message=f"No tenants present in class {col.name}.",
                        exit_code=ExitCode.NOT_FOUND,
                    )

                if number_tenants < total_tenants:
                    deleting_tenants = dict(
                        list(tenants_list_with_suffix.items())[:number_tenants]
                    )
                else:
                    deleting_tenants = tenants_list_with_suffix

            if not deleting_tenants:
                raise CLIError(
                    code="TENANT_NOT_FOUND",
                    message=f"No tenants present in class {col.name}.",
                    exit_code=ExitCode.NOT_FOUND,
                )
            col.tenants.remove(list(deleting_tenants.values()))

        except CLIError:
            raise
        except Exception as e:
            raise Exception(f"Failed to delete tenants: {e}") from e

        # Verify deletion
        remaining = col.tenants.get_by_names(list(deleting_tenants.keys()))
        assert len(remaining) == 0, (
            f"Expected all {len(deleting_tenants)} tenants to be deleted, but {len(remaining)} still exist"
        )

        if json_output:
            click.echo(
                json.dumps(
                    {
                        "status": "success",
                        "tenants_deleted": len(deleting_tenants),
                        "message": f"{len(deleting_tenants)} tenants deleted",
                    },
                    indent=2,
                )
            )
        else:
            click.echo(f"{len(deleting_tenants)} tenants deleted")

    def get_tenants(
        self,
        collection: str | None = GetTenantsDefaults.collection,
        tenant_id: str | None = GetTenantsDefaults.tenant_id,
        tenant_ids: list[str] | None = None,
        state: str | None = None,
        prefix: str | None = None,
        limit: int | None = None,
        verbose: bool = GetTenantsDefaults.verbose,
        json_output: bool = False,
    ) -> dict:
        """Retrieve tenants for a given collection in Weaviate."""
        if not collection:
            raise CLIError(
                code="MISSING_COLLECTION",
                message="Collection name is required.",
                exit_code=ExitCode.USAGE,
            )

        if limit is not None and limit < 1:
            raise CLIError(
                code="INVALID_LIMIT",
                message="--limit must be a positive integer (>= 1).",
                exit_code=ExitCode.USAGE,
            )

        target_state: TenantActivityStatus | None = None
        if state is not None:
            normalized_key = state.lower()
            if normalized_key not in TENANT_FILTER_STATE_MAP:
                valid = ", ".join(sorted(TENANT_FILTER_STATE_MAP.keys()))
                raise CLIError(
                    code="INVALID_TENANT_STATE",
                    message=f"Invalid tenant state filter '{state}'.",
                    exit_code=ExitCode.USAGE,
                    hint=f"Valid states: {valid}.",
                )
            target_state = TENANT_FILTER_STATE_MAP[normalized_key]

        requested_names: list[str] = []
        if tenant_id:
            requested_names.append(tenant_id)
        if tenant_ids:
            requested_names.extend(tenant_ids)
        requested_names = list(dict.fromkeys(requested_names))

        missing_names: list[str] = []
        if requested_names:
            all_tenants = self.client.collections.get(collection).tenants.get_by_names(
                requested_names
            )
            if not all_tenants:
                if len(requested_names) == 1:
                    msg = (
                        f"Tenant '{requested_names[0]}' not found in class {collection}"
                    )
                else:
                    msg = f"None of the requested tenants ({', '.join(requested_names)}) were found in class {collection}"
                raise CLIError(
                    code="TENANT_NOT_FOUND",
                    message=msg,
                    exit_code=ExitCode.NOT_FOUND,
                )
            missing_names = [n for n in requested_names if n not in all_tenants]
        else:
            all_tenants = self.client.collections.get(collection).tenants.get()

        has_filter = prefix is not None or target_state is not None
        if has_filter:
            filtered = {
                name: tenant
                for name, tenant in sorted(all_tenants.items())
                if (prefix is None or name.startswith(prefix))
                and (
                    target_state is None
                    or _normalize_activity_status(tenant.activity_status)
                    == target_state
                )
            }
        elif limit is not None:
            filtered = dict(sorted(all_tenants.items()))
        else:
            filtered = all_tenants

        if limit is not None and len(filtered) > limit:
            displayed = dict(list(filtered.items())[:limit])
        else:
            displayed = filtered

        counts = {
            TenantActivityStatus.ACTIVE: 0,
            TenantActivityStatus.INACTIVE: 0,
            TenantActivityStatus.OFFLOADED: 0,
            TenantActivityStatus.OFFLOADING: 0,
            TenantActivityStatus.ONLOADING: 0,
        }
        for tenant in filtered.values():
            norm = _normalize_activity_status(tenant.activity_status)
            if norm in counts:
                counts[norm] += 1

        truncated = len(displayed) < len(filtered)

        if json_output:
            tenants_data = [
                {"name": name, "activity_status": tenant.activity_status.value}
                for name, tenant in displayed.items()
            ]
            summary: dict = {
                "total": len(filtered),
                "active": counts[TenantActivityStatus.ACTIVE],
                "inactive": counts[TenantActivityStatus.INACTIVE],
                "offloaded": counts[TenantActivityStatus.OFFLOADED],
                "offloading": counts[TenantActivityStatus.OFFLOADING],
                "onloading": counts[TenantActivityStatus.ONLOADING],
                "returned": len(displayed),
                "truncated": truncated,
            }
            if has_filter:
                summary["total_unfiltered"] = len(all_tenants)
            payload: dict = {
                "tenants": tenants_data,
                "summary": summary,
            }
            if missing_names:
                payload["missing"] = missing_names
            click.echo(json.dumps(payload, indent=2, default=str))
            return displayed

        if verbose:
            click.echo(f"{'Tenant Name':<30}{'Activity Status':<20}")
            for name, tenant in displayed.items():
                click.echo(f"{name:<30}{tenant.activity_status.value:<20}")
            if truncated:
                click.echo(
                    f"Showing {len(displayed)} of {len(filtered)} matching tenant(s) (truncated by --limit)."
                )
        else:
            click.echo(
                f"{'Number Tenants':<18}{'Active':<12}{'Inactive':<12}"
                f"{'Offloaded':<12}{'Offloading':<12}{'Onloading':<12}"
            )
            click.echo(
                f"{len(filtered):<18}{counts[TenantActivityStatus.ACTIVE]:<12}"
                f"{counts[TenantActivityStatus.INACTIVE]:<12}"
                f"{counts[TenantActivityStatus.OFFLOADED]:<12}"
                f"{counts[TenantActivityStatus.OFFLOADING]:<12}"
                f"{counts[TenantActivityStatus.ONLOADING]:<12}"
            )
            if displayed:
                max_preview = limit if limit is not None else 20
                items = list(displayed.items())
                preview_items = items[:max_preview]
                preview = ", ".join(
                    f"{name} ({t.activity_status.value})" for name, t in preview_items
                )
                remaining = len(filtered) - len(preview_items)
                if remaining > 0:
                    preview += (
                        f", ... (+{remaining} more; use --verbose, --limit, or --json)"
                    )
                click.echo(f"Tenants: {preview}")

        if missing_names:
            click.echo(f"Missing: {', '.join(missing_names)}")

        return displayed

    def update_tenants(
        self,
        collection: str | None = UpdateTenantsDefaults.collection,
        tenant_suffix: str = UpdateTenantsDefaults.tenant_suffix,
        number_tenants: int = UpdateTenantsDefaults.number_tenants,
        state: str = UpdateTenantsDefaults.state,
        tenants: list[str] | None = None,
        json_output: bool = False,
    ) -> None:
        """Updates the activity status of tenants in a collection."""
        if not collection:
            raise CLIError(
                code="MISSING_COLLECTION",
                message="Collection name is required.",
                exit_code=ExitCode.USAGE,
            )

        if not self.client.collections.exists(collection):
            raise CLIError(
                code="COLLECTION_NOT_FOUND",
                message=f"Collection '{collection}' does not exist in Weaviate.",
                exit_code=ExitCode.NOT_FOUND,
                hint="Run 'weaviate-cli collection list' to see existing collections.",
            )

        version = semver.Version.parse(self.client.get_meta()["version"])
        col = self.client.collections.get(collection)

        if not col.config.get().multi_tenancy_config.enabled:
            raise CLIError(
                code="MULTI_TENANCY_DISABLED",
                message=f"Collection '{col.name}' does not have multi-tenancy enabled.",
                exit_code=ExitCode.USAGE,
            )

        target_status = TENANT_MUTABLE_STATE_MAP[state]

        tenants_with_suffix: dict = {}
        if tenants is None:
            tenants_with_suffix = {
                name: tenant
                for name, tenant in col.tenants.get().items()
                if name.startswith(tenant_suffix)
            }

        if tenants is None and len(tenants_with_suffix) < number_tenants:
            raise CLIError(
                code="TENANT_NOT_FOUND",
                message=(
                    f"Not enough tenants present in class {col.name} with suffix {tenant_suffix}. "
                    f"Expected {number_tenants}, found {len(tenants_with_suffix)}."
                ),
                exit_code=ExitCode.NOT_FOUND,
            )
        if tenants:
            # Update only the specified tenants passed via arguments.
            existing_tenants = col.tenants.get_by_names(tenants)
        else:
            existing_tenants = dict(list(tenants_with_suffix.items())[:number_tenants])

        tenants_to_update = [
            (
                Tenant(name=name, activity_status=target_status)
                if tenant.activity_status != target_status
                else tenant
            )
            for name, tenant in existing_tenants.items()
        ]
        if not tenants_to_update:
            raise CLIError(
                code="TENANT_NOT_FOUND",
                message=f"No matching tenants found in collection '{col.name}' to update.",
                exit_code=ExitCode.NOT_FOUND,
            )
        col.tenants.update(tenants_to_update)

        # get_by_names is only available after 1.25.0
        if version.compare(semver.Version.parse("1.25.0")) < 0:
            tenants_list = {
                name: tenant
                for name, tenant in col.tenants.get().items()
                if name in existing_tenants.keys()
            }
        else:
            tenants_list = col.tenants.get_by_names(list(existing_tenants.keys()))
        if tenants is None:
            assert len(tenants_list) == number_tenants, (
                f"Expected {number_tenants} tenants, but found {len(tenants_list)}"
            )
        else:
            assert len(tenants_list) == len(tenants), (
                f"Expected {len(tenants)} tenants, but found {len(tenants_list)}"
            )
        last_status = target_status
        for tenant in tenants_list.values():
            last_status = tenant.activity_status
            if tenant.activity_status != target_status:
                raise Exception(
                    f"Tenant '{tenant.name}' has activity status '{tenant.activity_status.value}', but expected '{target_status.value}'"
                )
        status_label = last_status.value
        if json_output:
            click.echo(
                json.dumps(
                    {
                        "status": "success",
                        "tenants_updated": len(tenants_list),
                        "message": f"{len(tenants_list)} tenants updated with tenant status '{status_label}' for class '{col.name}'.",
                    },
                    indent=2,
                )
            )
        else:
            click.echo(
                f"{len(tenants_list)} tenants updated with tenant status '{status_label}' for class '{col.name}'."
            )
