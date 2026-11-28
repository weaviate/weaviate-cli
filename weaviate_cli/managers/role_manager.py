import json
from collections.abc import Mapping

import click
from weaviate import WeaviateClient
from weaviate.rbac.models import Role

from weaviate_cli.defaults import (
    CreateRoleDefaults,
    DeleteRoleDefaults,
    GetRoleDefaults,
)
from weaviate_cli.errors import CLIError, ExitCode
from weaviate_cli.utils import older_than_version, parse_permission


class RoleManager:
    def __init__(self, client: WeaviateClient):
        self.client = client

    def create_role(
        self,
        role_name: str = CreateRoleDefaults.role_name,
        permissions: tuple = CreateRoleDefaults.permission,
        json_output: bool = False,
    ) -> None:
        try:
            rbac_permissions = []
            for perm in permissions:
                parsed = parse_permission(perm)
                if isinstance(parsed, list):
                    rbac_permissions.extend(parsed)
                else:
                    rbac_permissions.append(parsed)

            self.client.roles.create(role_name=role_name, permissions=rbac_permissions)
            if json_output:
                click.echo(
                    json.dumps(
                        {
                            "status": "success",
                            "message": f"Role '{role_name}' created successfully in Weaviate.",
                        },
                        indent=2,
                    )
                )
            else:
                click.echo(f"Role '{role_name}' created successfully in Weaviate.")
        except Exception as e:
            raise Exception(f"Error creating role '{role_name}': {e}") from e

    def get_role(self, role_name: str) -> Role | None:
        try:
            return self.client.roles.get(role_name=role_name)
        except Exception as e:
            raise Exception(f"Error getting role '{role_name}': {e}") from e

    def get_roles_from_user(
        self, user_name: str, user_type: str = GetRoleDefaults.user_type
    ) -> Mapping[str, Role]:
        try:
            if older_than_version(self.client, "1.30.0"):
                return self.client.users.get_assigned_roles(user_id=user_name)
            if user_type == "db":
                return self.client.users.db.get_assigned_roles(
                    user_id=user_name, include_permissions=True
                )
            elif user_type == "oidc":
                return self.client.users.oidc.get_assigned_roles(
                    user_id=user_name, include_permissions=True
                )
            raise ValueError(f"Unsupported user type: {user_type}")
        except Exception as e:
            raise Exception(
                f"Error getting roles from {user_type} user '{user_name}': {e}"
            ) from e

    def delete_role(
        self, role_name: str = DeleteRoleDefaults.role_name, json_output: bool = False
    ) -> None:
        try:
            if not self.client.roles.exists(role_name=role_name):
                raise CLIError(
                    code="ROLE_NOT_FOUND",
                    message=f"Role '{role_name}' does not exist.",
                    exit_code=ExitCode.NOT_FOUND,
                )
            self.client.roles.delete(role_name=role_name)
            assert not self.client.roles.exists(role_name=role_name)
            if json_output:
                click.echo(
                    json.dumps(
                        {
                            "status": "success",
                            "message": f"Role '{role_name}' deleted successfully.",
                        },
                        indent=2,
                    )
                )
            else:
                click.echo(f"Role '{role_name}' deleted successfully.")
        except Exception as e:
            raise Exception(f"Error deleting role '{role_name}': {e}") from e

    def get_all_roles(self) -> dict[str, Role]:
        try:
            return self.client.roles.list_all()
        except Exception as e:
            raise Exception(f"Error getting all roles: {e}") from e

    def role_of_current_user(self) -> dict[str, Role]:
        """Get the role of the current user."""
        try:
            return self.client.users.get_my_user().roles
        except Exception as e:
            raise Exception(f"Error getting role of current user: {e}") from e

    def add_permission(
        self, permission: tuple[str, ...], role_name: str, json_output: bool = False
    ) -> None:
        try:
            rbac_permissions = []
            for perm in permission:
                parsed = parse_permission(perm)
                if isinstance(parsed, list):
                    rbac_permissions.extend(parsed)
                else:
                    rbac_permissions.append(parsed)
            self.client.roles.add_permissions(
                permissions=rbac_permissions, role_name=role_name
            )
            if json_output:
                click.echo(
                    json.dumps(
                        {
                            "status": "success",
                            "message": f"Permission(s) added to role '{role_name}' successfully.",
                        },
                        indent=2,
                    )
                )
            else:
                click.echo(f"Permission(s) added to role '{role_name}' successfully.")
        except Exception as e:
            raise Exception(
                f"Error adding permission '{permission}' to role '{role_name}': {e}"
            ) from e

    def revoke_permission(
        self, permission: tuple[str, ...], role_name: str, json_output: bool = False
    ) -> None:
        try:
            rbac_permissions = []
            for perm in permission:
                parsed = parse_permission(perm)
                if isinstance(parsed, list):
                    rbac_permissions.extend(parsed)
                else:
                    rbac_permissions.append(parsed)
            self.client.roles.remove_permissions(
                permissions=rbac_permissions, role_name=role_name
            )
            if json_output:
                click.echo(
                    json.dumps(
                        {
                            "status": "success",
                            "message": f"Permission(s) revoked from role '{role_name}' successfully.",
                        },
                        indent=2,
                    )
                )
            else:
                click.echo(
                    f"Permission(s) revoked from role '{role_name}' successfully."
                )
        except Exception as e:
            raise Exception(
                f"Error revoking permission '{permission}' from role '{role_name}': {e}"
            ) from e

    def has_permissions(self, permission: tuple[str, ...], role_name: str) -> bool:
        """Check whether a role has all specified permissions."""
        try:
            rbac_permissions = []
            for perm in permission:
                parsed = parse_permission(perm)
                if isinstance(parsed, list):
                    rbac_permissions.extend(parsed)
                else:
                    rbac_permissions.append(parsed)
            return bool(
                self.client.roles.has_permissions(
                    permissions=rbac_permissions, role=role_name
                )
            )
        except Exception as e:
            raise Exception(
                f"Error checking permission '{permission}' on role '{role_name}': {e}"
            ) from e

    @staticmethod
    def role_to_dict(role: Role) -> dict:
        """Convert a Role to a JSON-serializable dict."""
        role_data = {"name": role.name, "permissions": {}}
        if role.cluster_permissions:
            role_data["permissions"]["cluster"] = [
                {"actions": [a.value for a in p.actions]}
                for p in role.cluster_permissions
            ]
        if role.nodes_permissions:
            role_data["permissions"]["nodes"] = [
                {
                    "verbosity": str(p.verbosity),
                    "collection": p.collection if p.collection else "*",
                    "actions": [a.value for a in p.actions],
                }
                for p in role.nodes_permissions
            ]
        if role.backups_permissions:
            role_data["permissions"]["backups"] = [
                {
                    "collection": str(p.collection),
                    "actions": [a.value for a in p.actions],
                }
                for p in role.backups_permissions
            ]
        if role.roles_permissions:
            role_data["permissions"]["roles"] = [
                {
                    "role": str(p.role),
                    "actions": [a.value for a in p.actions],
                    "scope": str(p.scope),
                }
                for p in role.roles_permissions
            ]
        if role.users_permissions:
            role_data["permissions"]["users"] = [
                {"users": str(p.users), "actions": [a.value for a in p.actions]}
                for p in role.users_permissions
            ]
        if role.collections_permissions:
            role_data["permissions"]["collections"] = [
                {
                    "collection": str(p.collection),
                    "actions": [a.value for a in p.actions],
                }
                for p in role.collections_permissions
            ]
        if role.tenants_permissions:
            role_data["permissions"]["tenants"] = [
                {
                    "collection": str(p.collection),
                    "tenant": str(p.tenant),
                    "actions": [a.value for a in p.actions],
                }
                for p in role.tenants_permissions
            ]
        if role.data_permissions:
            role_data["permissions"]["data"] = [
                {
                    "collection": str(p.collection),
                    "tenant": str(p.tenant),
                    "actions": [a.value for a in p.actions],
                }
                for p in role.data_permissions
            ]
        if role.replicate_permissions:
            role_data["permissions"]["replicate"] = [
                {
                    "collection": str(p.collection),
                    "shard": str(p.shard),
                    "actions": [a.value for a in p.actions],
                }
                for p in role.replicate_permissions
            ]
        if role.alias_permissions:
            role_data["permissions"]["aliases"] = [
                {
                    "collection": str(p.collection),
                    "alias": str(p.alias),
                    "actions": [a.value for a in p.actions],
                }
                for p in role.alias_permissions
            ]
        if getattr(role, "mcp_permissions", None):
            role_data["permissions"]["mcp"] = [
                {"actions": sorted(a.value for a in p.actions)}
                for p in role.mcp_permissions
            ]
        if getattr(role, "groups_permissions", None):
            role_data["permissions"]["groups"] = [
                {
                    "group": str(p.group),
                    "group_type": str(p.group_type),
                    "actions": sorted(a.value for a in p.actions),
                }
                for p in role.groups_permissions
            ]
        return role_data

    def print_role(self, role: Role | None = None) -> None:
        """Print a role and its permissions in a human readable format."""
        if not role:
            raise ValueError("The role does not exist.")

        separator = "-" * 50
        print(f"\n{separator}")
        print(f"Role: {role.name}")

        if role.cluster_permissions:
            print("\nCluster Actions:")
            for perm in role.cluster_permissions:
                print(f"  - {', '.join([action.value for action in perm.actions])}")

        if role.nodes_permissions:
            print("\nNodes Permissions:")
            for perm in role.nodes_permissions:
                print(
                    f"  - Verbosity: {perm.verbosity}, Collection: {perm.collection if perm.collection else '*'}, Action: {', '.join([action.value for action in perm.actions])}"
                )

        if role.backups_permissions:
            print("\nBackups Permissions:")
            for perm in role.backups_permissions:
                print(
                    f"  - Collection: {perm.collection}, Action: {', '.join([action.value for action in perm.actions])}"
                )

        if role.roles_permissions:
            print("\nRoles Permissions:")
            for perm in role.roles_permissions:
                print(
                    f"  - Role: {perm.role}, Action: {', '.join([action.value for action in perm.actions])}, Scope: {perm.scope}"
                )

        if role.users_permissions:
            print("\nUsers Permissions:")
            for perm in role.users_permissions:
                print(
                    f"  - User: {perm.users}, Action: {', '.join([action.value for action in perm.actions])}"
                )

        if role.collections_permissions:
            print("\nCollections (schema) Permissions:")
            for perm in role.collections_permissions:
                print(
                    f"  - Collection: {perm.collection}, Action: {', '.join([action.value for action in perm.actions])}"
                )

        if role.tenants_permissions:
            print("\nTenants Permissions:")
            for perm in role.tenants_permissions:
                print(
                    f"  - Collection: {perm.collection}, Tenant: {perm.tenant}, Action: {', '.join([action.value for action in perm.actions])}"
                )

        if role.data_permissions:
            print("\nData Permissions:")
            for perm in role.data_permissions:
                print(
                    f"  - Collection: {perm.collection}, Tenant: {perm.tenant}, Action: {', '.join([action.value for action in perm.actions])}"
                )

        if role.replicate_permissions:
            print("\nReplicate Permissions:")
            for perm in role.replicate_permissions:
                print(
                    f"  - Collection: {perm.collection}, Shard: {perm.shard}, Action: {', '.join([action.value for action in perm.actions])}"
                )

        if role.alias_permissions:
            print("\nAliases Permissions:")
            for perm in role.alias_permissions:
                print(
                    f"  - Collection: {perm.collection}, Alias: {perm.alias}, Action: {', '.join([action.value for action in perm.actions])}"
                )

        if getattr(role, "mcp_permissions", None):
            print("\nMCP Permissions:")
            for perm in role.mcp_permissions:
                print(
                    f"  - Action: {', '.join(sorted(action.value for action in perm.actions))}"
                )

        if getattr(role, "groups_permissions", None):
            print("\nGroups Permissions:")
            for perm in role.groups_permissions:
                print(
                    f"  - Group: {perm.group} ({perm.group_type}), Action: {', '.join(sorted(action.value for action in perm.actions))}"
                )
