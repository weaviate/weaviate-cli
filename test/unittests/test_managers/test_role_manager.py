import json
import pytest
from unittest.mock import MagicMock, patch
from weaviate.rbac.models import BackupsAction, BackupsPermissionOutput, Role
from weaviate_cli.managers.role_manager import RoleManager


@pytest.fixture
def mock_client():
    client = MagicMock()
    return client


@pytest.fixture
def role_manager(mock_client):
    return RoleManager(mock_client)


# ---------------------------------------------------------------------------
# create_role
# ---------------------------------------------------------------------------


def test_create_role_success_text(role_manager, mock_client, capsys):
    mock_client.roles.create.return_value = None

    with patch("weaviate_cli.managers.role_manager.parse_permission") as mock_parse:
        mock_parse.return_value = MagicMock()
        role_manager.create_role(
            role_name="test-role",
            permissions=("read_collections:Movies",),
            json_output=False,
        )

    out = capsys.readouterr().out
    assert "test-role" in out
    assert "created successfully" in out


def test_create_role_success_json(role_manager, mock_client, capsys):
    mock_client.roles.create.return_value = None

    with patch("weaviate_cli.managers.role_manager.parse_permission") as mock_parse:
        mock_parse.return_value = MagicMock()
        role_manager.create_role(
            role_name="test-role",
            permissions=("read_collections:Movies",),
            json_output=True,
        )

    out = capsys.readouterr().out
    data = json.loads(out)
    assert data["status"] == "success"
    assert "test-role" in data["message"]


def test_create_role_error(role_manager, mock_client):
    mock_client.roles.create.side_effect = Exception("connection failed")

    with patch("weaviate_cli.managers.role_manager.parse_permission") as mock_parse:
        mock_parse.return_value = MagicMock()
        with pytest.raises(Exception) as exc_info:
            role_manager.create_role(
                role_name="test-role",
                permissions=("read_collections:Movies",),
            )

    assert "Error creating role 'test-role'" in str(exc_info.value)


# ---------------------------------------------------------------------------
# delete_role
# ---------------------------------------------------------------------------


def test_delete_role_success_text(role_manager, mock_client, capsys):
    mock_client.roles.exists.side_effect = [True, False]

    role_manager.delete_role(role_name="test-role", json_output=False)

    out = capsys.readouterr().out
    assert "test-role" in out
    assert "deleted successfully" in out


def test_delete_role_success_json(role_manager, mock_client, capsys):
    mock_client.roles.exists.side_effect = [True, False]

    role_manager.delete_role(role_name="test-role", json_output=True)

    out = capsys.readouterr().out
    data = json.loads(out)
    assert data["status"] == "success"
    assert "test-role" in data["message"]


def test_delete_role_not_found(role_manager, mock_client):
    mock_client.roles.exists.return_value = False

    with pytest.raises(Exception) as exc_info:
        role_manager.delete_role(role_name="nonexistent-role")

    assert "does not exist" in str(exc_info.value)


# ---------------------------------------------------------------------------
# add_permission
# ---------------------------------------------------------------------------


def test_add_permission_success_text(role_manager, mock_client, capsys):
    mock_client.roles.add_permissions.return_value = None

    with patch("weaviate_cli.managers.role_manager.parse_permission") as mock_parse:
        mock_parse.return_value = MagicMock()
        role_manager.add_permission(
            permission=("read_collections:Movies",),
            role_name="test-role",
            json_output=False,
        )

    out = capsys.readouterr().out
    assert "test-role" in out
    assert "added" in out


def test_add_permission_success_json(role_manager, mock_client, capsys):
    mock_client.roles.add_permissions.return_value = None

    with patch("weaviate_cli.managers.role_manager.parse_permission") as mock_parse:
        mock_parse.return_value = MagicMock()
        role_manager.add_permission(
            permission=("read_collections:Movies",),
            role_name="test-role",
            json_output=True,
        )

    out = capsys.readouterr().out
    data = json.loads(out)
    assert data["status"] == "success"
    assert "test-role" in data["message"]


def test_add_permission_error(role_manager, mock_client):
    mock_client.roles.add_permissions.side_effect = Exception("failed")

    with patch("weaviate_cli.managers.role_manager.parse_permission") as mock_parse:
        mock_parse.return_value = MagicMock()
        with pytest.raises(Exception) as exc_info:
            role_manager.add_permission(
                permission=("read_collections:Movies",),
                role_name="test-role",
            )

    assert "Error adding permission" in str(exc_info.value)


# ---------------------------------------------------------------------------
# revoke_permission
# ---------------------------------------------------------------------------


def test_revoke_permission_success_text(role_manager, mock_client, capsys):
    mock_client.roles.remove_permissions.return_value = None

    with patch("weaviate_cli.managers.role_manager.parse_permission") as mock_parse:
        mock_parse.return_value = MagicMock()
        role_manager.revoke_permission(
            permission=("read_collections:Movies",),
            role_name="test-role",
            json_output=False,
        )

    out = capsys.readouterr().out
    assert "test-role" in out
    assert "revoked" in out


def test_revoke_permission_success_json(role_manager, mock_client, capsys):
    mock_client.roles.remove_permissions.return_value = None

    with patch("weaviate_cli.managers.role_manager.parse_permission") as mock_parse:
        mock_parse.return_value = MagicMock()
        role_manager.revoke_permission(
            permission=("read_collections:Movies",),
            role_name="test-role",
            json_output=True,
        )

    out = capsys.readouterr().out
    data = json.loads(out)
    assert data["status"] == "success"
    assert "test-role" in data["message"]


def test_revoke_permission_error(role_manager, mock_client):
    mock_client.roles.remove_permissions.side_effect = Exception("failed")

    with patch("weaviate_cli.managers.role_manager.parse_permission") as mock_parse:
        mock_parse.return_value = MagicMock()
        with pytest.raises(Exception) as exc_info:
            role_manager.revoke_permission(
                permission=("read_collections:Movies",),
                role_name="test-role",
            )

    assert "Error revoking permission" in str(exc_info.value)


# ---------------------------------------------------------------------------
# role_to_dict / print_role — backup permissions on collections, roles and users
# ---------------------------------------------------------------------------


def _make_role_with_backups(backups_permissions) -> Role:
    """Build a Role whose only permissions are the given backup permissions."""
    return Role(
        name="backup-role",
        alias_permissions=[],
        cluster_permissions=[],
        collections_permissions=[],
        data_permissions=[],
        roles_permissions=[],
        users_permissions=[],
        backups_permissions=backups_permissions,
        mcp_permissions=[],
        nodes_permissions=[],
        tenants_permissions=[],
        replicate_permissions=[],
        groups_permissions=[],
    )


def test_role_to_dict_backups_on_collections_roles_and_users():
    role = _make_role_with_backups(
        [
            BackupsPermissionOutput(
                collection="Movies", actions={BackupsAction.MANAGE}
            ),
            BackupsPermissionOutput(
                collection="", role="admin", actions={BackupsAction.READ}
            ),
            BackupsPermissionOutput(
                collection="",
                user="alice",
                actions={BackupsAction.READ, BackupsAction.MANAGE},
            ),
        ]
    )

    data = RoleManager.role_to_dict(role)

    backups = data["permissions"]["backups"]
    assert backups[0] == {
        "collection": "Movies",
        "role": None,
        "user": None,
        "actions": ["manage_backups"],
    }
    assert backups[1] == {
        "collection": None,
        "role": "admin",
        "user": None,
        "actions": ["read_backups"],
    }
    assert backups[2]["collection"] is None
    assert backups[2]["user"] == "alice"
    assert sorted(backups[2]["actions"]) == ["manage_backups", "read_backups"]
    json.dumps(data)  # must stay JSON-serializable


def test_print_role_backups_on_collections_roles_and_users(role_manager, capsys):
    role = _make_role_with_backups(
        [
            BackupsPermissionOutput(
                collection="Movies", actions={BackupsAction.MANAGE}
            ),
            BackupsPermissionOutput(
                collection="", role="admin", actions={BackupsAction.READ}
            ),
            BackupsPermissionOutput(
                collection="", user="alice", actions={BackupsAction.MANAGE}
            ),
        ]
    )

    role_manager.print_role(role)

    out = capsys.readouterr().out
    assert "Backups Permissions:" in out
    assert "Collection: Movies, Action: manage_backups" in out
    assert "Role: admin, Action: read_backups" in out
    assert "User: alice, Action: manage_backups" in out


def test_print_role_backups_wildcard_collection(role_manager, capsys):
    role = _make_role_with_backups(
        [BackupsPermissionOutput(collection="*", actions={BackupsAction.MANAGE})]
    )

    role_manager.print_role(role)

    out = capsys.readouterr().out
    assert "Collection: *, Action: manage_backups" in out
