import json
from unittest.mock import Mock

import pytest

from weaviate_cli.managers.user_manager import UserManager


@pytest.fixture
def mock_client():
    client = Mock()
    return client


@pytest.fixture
def user_manager(mock_client, monkeypatch):
    monkeypatch.setattr(
        "weaviate_cli.managers.user_manager.version", lambda _: "4.25.0"
    )
    return UserManager(mock_client)


def test_get_user_from_role_success(user_manager):
    # Arrange
    role_name = "test_role"
    expected_users = ["user1", "user2"]
    user_manager.client.roles.get_assigned_user_ids.return_value = expected_users

    # Act
    result = user_manager.get_user_from_role(role_name)

    # Assert
    assert result == expected_users
    user_manager.client.roles.get_assigned_user_ids.assert_called_once_with(
        role_name=role_name
    )


def test_get_user_from_role_error(user_manager):
    # Arrange
    role_name = "test_role"
    user_manager.client.roles.get_assigned_user_ids.side_effect = Exception(
        "Test error"
    )

    # Act & Assert
    with pytest.raises(Exception) as exc_info:
        user_manager.get_user_from_role(role_name)
    assert (
        str(exc_info.value) == f"Error getting users for role '{role_name}': Test error"
    )


def test_create_user_success(user_manager):
    # Arrange
    user_name = "test_user"
    expected_api_key = "test_api_key"
    user_manager.client.users.db.create.return_value = expected_api_key

    # Act
    result = user_manager.create_user(user_name)

    # Assert
    assert result == expected_api_key
    user_manager.client.users.db.create.assert_called_once_with(user_id=user_name)


def test_create_user_no_name(user_manager):
    # Act & Assert
    with pytest.raises(Exception) as exc_info:
        user_manager.create_user(None)
    assert str(exc_info.value) == "User name is required."


def test_create_user_error(user_manager):
    # Arrange
    user_name = "test_user"
    user_manager.client.users.db.create.side_effect = Exception("Test error")

    # Act & Assert
    with pytest.raises(Exception) as exc_info:
        user_manager.create_user(user_name)
    assert str(exc_info.value) == f"Error creating user '{user_name}': Test error"


def test_update_user_rotate_key_success(user_manager):
    # Arrange
    user_name = "test_user"
    expected_api_key = "new_api_key"
    user_manager.client.users.db.rotate_key.return_value = expected_api_key

    # Act
    result = user_manager.update_user(user_name=user_name, rotate_api_key=True)

    # Assert
    assert result == expected_api_key
    user_manager.client.users.db.rotate_key.assert_called_once_with(user_id=user_name)


def test_update_user_activate_success(user_manager):
    # Arrange
    user_name = "test_user"
    user_manager.client.users.db.activate.return_value = None

    # Act
    result = user_manager.update_user(user_name=user_name, activate=True)

    # Assert
    assert result is None
    user_manager.client.users.db.activate.assert_called_once_with(user_id=user_name)


def test_update_user_deactivate_success(user_manager):
    # Arrange
    user_name = "test_user"
    user_manager.client.users.db.deactivate.return_value = None

    # Act
    result = user_manager.update_user(user_name=user_name, deactivate=True)

    # Assert
    assert result is None
    user_manager.client.users.db.deactivate.assert_called_once_with(user_id=user_name)


def test_update_user_invalid_combination(user_manager):
    # Arrange
    user_name = "test_user"

    # Act & Assert
    with pytest.raises(Exception) as exc_info:
        user_manager.update_user(
            user_name=user_name, rotate_api_key=True, activate=True
        )
    assert (
        str(exc_info.value)
        == "Cannot rotate api key and activate or deactivate user at the same time."
    )


def test_update_user_activate_deactivate(user_manager):
    # Arrange
    user_name = "test_user"

    # Act & Assert
    with pytest.raises(Exception) as exc_info:
        user_manager.update_user(user_name=user_name, activate=True, deactivate=True)
    assert (
        str(exc_info.value) == "Cannot activate and deactivate user at the same time."
    )


def test_update_user_no_name(user_manager):
    # Act & Assert
    with pytest.raises(Exception) as exc_info:
        user_manager.update_user(None)
    assert str(exc_info.value) == "User name is required."


def test_update_user_error(user_manager):
    # Arrange
    user_name = "test_user"
    user_manager.client.users.db.rotate_key.side_effect = Exception("Test error")

    # Act & Assert
    with pytest.raises(Exception) as exc_info:
        user_manager.update_user(user_name=user_name, rotate_api_key=True)
    assert str(exc_info.value) == f"Error updating user '{user_name}': Test error"


def test_delete_user_success(user_manager):
    # Arrange
    user_name = "test_user"

    # Act
    user_manager.delete_user(user_name)

    # Assert
    user_manager.client.users.db.delete.assert_called_once_with(user_id=user_name)


def test_delete_user_no_name(user_manager):
    # Act & Assert
    with pytest.raises(Exception) as exc_info:
        user_manager.delete_user(None)
    assert str(exc_info.value) == "User name is required."


def test_delete_user_error(user_manager):
    # Arrange
    user_name = "test_user"
    user_manager.client.users.db.delete.side_effect = Exception("Test error")

    # Act & Assert
    with pytest.raises(Exception) as exc_info:
        user_manager.delete_user(user_name)
    assert str(exc_info.value) == f"Error deleting user '{user_name}': Test error"


def test_add_role_db_success(user_manager):
    # Arrange
    role_name = ("test_role",)
    user_name = "test_user"
    user_manager.client.get_meta.return_value = {"version": "1.30.0"}

    # Act
    user_manager.add_role(role_name, user_name, "db")

    # Assert
    user_manager.client.users.db.assign_roles.assert_called_once_with(
        user_id=user_name, role_names=list(role_name)
    )


def test_add_role_db_success_pre_130(user_manager):
    # Arrange
    role_name = ("test_role",)
    user_name = "test_user"
    user_manager.client.get_meta.return_value = {"version": "1.29.0"}

    # Act
    user_manager.add_role(role_name, user_name, "db")

    # Assert
    user_manager.client.users.assign_roles.assert_called_once_with(
        user_id=user_name, role_names=list(role_name)
    )


def test_add_role_oidc_success(user_manager):
    # Arrange
    role_name = ("test_role",)
    user_name = "test_user"
    user_manager.client.get_meta.return_value = {"version": "1.30.0"}

    # Act
    user_manager.add_role(role_name, user_name, "oidc")

    # Assert
    user_manager.client.users.oidc.assign_roles.assert_called_once_with(
        user_id=user_name, role_names=list(role_name)
    )


def test_add_role_error(user_manager):
    # Arrange
    role_name = ("test_role",)
    user_name = "test_user"
    user_manager.client.get_meta.return_value = {"version": "1.30.0"}
    user_manager.client.users.db.assign_roles.side_effect = Exception("Test error")

    # Act & Assert
    with pytest.raises(Exception) as exc_info:
        user_manager.add_role(role_name, user_name, "db")
    assert (
        str(exc_info.value)
        == f"Error assigning db role '{role_name}' to user '{user_name}': Test error"
    )


def test_revoke_role_db_success(user_manager):
    # Arrange
    role_name = ("test_role",)
    user_name = "test_user"
    user_manager.client.get_meta.return_value = {"version": "1.30.0"}

    # Act
    user_manager.revoke_role(role_name, user_name, "db")

    # Assert
    user_manager.client.users.db.revoke_roles.assert_called_once_with(
        user_id=user_name, role_names=list(role_name)
    )


def test_revoke_role_rejects_affected_sdk(user_manager, monkeypatch):
    monkeypatch.setattr(
        "weaviate_cli.managers.user_manager.version", lambda _: "4.24.1"
    )
    with pytest.raises(Exception, match="4.25.0"):
        user_manager.revoke_role(("reader",), "alex")
    assert not user_manager.client.method_calls


def test_revoke_role_rejects_pre_130(user_manager):
    # Arrange
    role_name = ("test_role",)
    user_name = "test_user"
    user_manager.client.get_meta.return_value = {"version": "1.29.0"}

    # Act
    with pytest.raises(Exception, match="1.30.0"):
        user_manager.revoke_role(role_name, user_name, "db")
    user_manager.client.users.revoke_roles.assert_not_called()


def test_revoke_role_oidc_success(user_manager):
    # Arrange
    role_name = ("test_role",)
    user_name = "test_user"
    user_manager.client.get_meta.return_value = {"version": "1.30.0"}
    # Act
    user_manager.revoke_role(role_name, user_name, "oidc")

    # Assert
    user_manager.client.users.oidc.revoke_roles.assert_called_once_with(
        user_id=user_name, role_names=list(role_name)
    )


def test_revoke_role_error(user_manager):
    # Arrange
    role_name = ("test_role",)
    user_name = "test_user"
    user_manager.client.users.db.revoke_roles.side_effect = Exception("Test error")
    user_manager.client.get_meta.return_value = {"version": "1.30.0"}

    # Act & Assert
    with pytest.raises(Exception) as exc_info:
        user_manager.revoke_role(role_name, user_name, "db")
    assert (
        str(exc_info.value)
        == f"Error revoking db role '{role_name}' from user '{user_name}': Test error"
    )


def test_print_user(user_manager, capsys):
    # Arrange
    user = "test_user"

    # Act
    user_manager.print_user(user)

    # Assert
    captured = capsys.readouterr()
    assert captured.out == f"User: {user}\n"


# ---------------------------------------------------------------------------
# add_role json_output
# ---------------------------------------------------------------------------


def test_add_role_json_output(user_manager, capsys):
    role_name = ("admin",)
    user_name = "test_user"
    user_manager.client.get_meta.return_value = {"version": "1.30.0"}

    user_manager.add_role(role_name, user_name, "db", json_output=True)

    out = capsys.readouterr().out
    data = json.loads(out)
    assert data["status"] == "success"
    assert "admin" in data["message"]
    assert user_name in data["message"]


def test_add_role_text_output(user_manager, capsys):
    role_name = ("admin",)
    user_name = "test_user"
    user_manager.client.get_meta.return_value = {"version": "1.30.0"}

    user_manager.add_role(role_name, user_name, "db", json_output=False)

    out = capsys.readouterr().out
    assert "admin" in out
    assert user_name in out
    assert "assigned" in out


# ---------------------------------------------------------------------------
# revoke_role json_output
# ---------------------------------------------------------------------------


def test_revoke_role_json_output(user_manager, capsys):
    role_name = ("admin",)
    user_name = "test_user"
    user_manager.client.get_meta.return_value = {"version": "1.30.0"}

    user_manager.revoke_role(role_name, user_name, "db", json_output=True)

    out = capsys.readouterr().out
    data = json.loads(out)
    assert data["status"] == "success"
    assert "admin" in data["message"]
    assert user_name in data["message"]


def test_revoke_role_text_output(user_manager, capsys):
    role_name = ("admin",)
    user_name = "test_user"
    user_manager.client.get_meta.return_value = {"version": "1.30.0"}

    user_manager.revoke_role(role_name, user_name, "db", json_output=False)

    out = capsys.readouterr().out
    assert "admin" in out
    assert user_name in out
    assert "revoked" in out


def test_update_user_deactivate_with_revoke_key(user_manager):
    user_manager.update_user(user_name="alice", deactivate=True, revoke_key=True)
    user_manager.client.users.db.deactivate.assert_called_once_with(
        user_id="alice", revoke_key=True
    )

    with pytest.raises(ValueError, match="--revoke-key"):
        user_manager.update_user(user_name="alice", activate=True, revoke_key=True)


def test_db_user_audit_metadata_and_own_user_groups(user_manager, capsys):
    from datetime import datetime, timezone
    from types import SimpleNamespace

    from weaviate.rbac.models import UserTypes
    from weaviate.users.users import OwnUser

    from weaviate_cli.managers.user_manager import db_user_to_dict

    db_user = SimpleNamespace(
        user_id="svc-bot",
        active=True,
        user_type=UserTypes.DB_DYNAMIC,
        role_names=["reader"],
        created_at=datetime(2026, 11, 1, 12, 0, tzinfo=timezone.utc),
        last_used_time=datetime(2026, 11, 27, 8, 30, tzinfo=timezone.utc),
        api_key_first_letters="wv_abc",
    )
    serialized = db_user_to_dict(db_user)  # type: ignore[arg-type]
    assert serialized["created_at"] == "2026-11-01T12:00:00+00:00"
    assert serialized["last_used_time"] == "2026-11-27T08:30:00+00:00"
    assert serialized["api_key_first_letters"] == "wv_abc"

    user_manager.print_db_user(db_user)  # type: ignore[arg-type]
    db_out = capsys.readouterr().out
    assert "API Key Prefix: wv_abc" in db_out
    assert "Created At: 2026-11-01T12:00:00+00:00" in db_out
    assert "Last Used: 2026-11-27T08:30:00+00:00" in db_out

    own = OwnUser(user_id="oidc-alice", roles={"viewer": Mock()}, groups=["eng", "ml"])
    user_manager.print_own_user(own)
    own_out = capsys.readouterr().out
    assert "Groups:" in own_out
    assert " - Group: eng" in own_out
    assert " - Group: ml" in own_out


def test_get_user_assignments_from_role(user_manager):
    from types import SimpleNamespace

    user_manager.client.roles.get_user_assignments.return_value = [
        SimpleNamespace(user_id="alice", user_type=SimpleNamespace(value="db_user")),
        SimpleNamespace(user_id="bob", user_type=SimpleNamespace(value="oidc")),
    ]
    res = user_manager.get_user_assignments_from_role("viewer")
    assert res == [
        {"user_id": "alice", "user_type": "db_user"},
        {"user_id": "bob", "user_type": "oidc"},
    ]
