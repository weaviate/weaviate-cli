import pytest
from unittest.mock import MagicMock
from weaviate_cli.utils import (
    get_client_from_context,
    get_random_string,
    pp_objects,
    parse_permission,
    parse_async_replication_config,
    warn_removed_async_replication_keys,
    ASYNC_REPLICATION_CONFIG_DEPRECATED_KEYS,
    ASYNC_REPLICATION_CONFIG_KEYS,
    ASYNC_REPLICATION_CONFIG_HELP,
)
from weaviate.collections import Collection
from io import StringIO
import sys
from weaviate.rbac.models import Permissions, RoleScope


def test_get_client_from_context(mock_click_context, mock_client):
    mock_click_context.obj["config"].get_client.return_value = mock_client
    client = get_client_from_context(mock_click_context)
    assert client == mock_client
    mock_click_context.obj["config"].get_client.assert_called_once()


def test_get_random_string():
    # Test different lengths
    assert len(get_random_string(5)) == 5
    assert len(get_random_string(10)) == 10

    # Test randomness
    str1 = get_random_string(8)
    str2 = get_random_string(8)
    assert str1 != str2

    # Test only lowercase letters
    random_str = get_random_string(20)
    assert all(c.islower() for c in random_str)


def test_pp_objects_empty():
    # Test empty response
    response = MagicMock()
    response.objects = []

    # Capture stdout
    captured_output = StringIO()
    sys.stdout = captured_output

    pp_objects(response, ["name", "description"])

    sys.stdout = sys.__stdout__
    assert "No objects found" in captured_output.getvalue()


def test_pp_objects_with_data():
    # Mock response object
    response = MagicMock()
    mock_obj = MagicMock()
    mock_obj.uuid = "test-uuid-1234"
    mock_obj.properties = {"name": "test_name", "description": "test_description"}
    mock_obj.metadata.distance = 0.5
    mock_obj.metadata.certainty = 0.8
    mock_obj.metadata.score = 0.9
    response.objects = [mock_obj]

    # Capture stdout
    captured_output = StringIO()
    sys.stdout = captured_output

    pp_objects(response, ["name", "description"])

    sys.stdout = sys.__stdout__
    output = captured_output.getvalue()

    # Verify output contains expected data
    assert "test-uuid-1234" in output
    assert "test_name" in output
    assert "test_description" in output
    assert "0.5" in output
    assert "0.8" in output
    assert "0.9" in output
    assert "Total: 1 objects" in output


def test_pp_objects_missing_properties():
    # Test handling of missing properties
    response = MagicMock()
    mock_obj = MagicMock()
    mock_obj.uuid = "test-uuid-5678"
    mock_obj.properties = {"name": "test_name"}  # Missing description
    mock_obj.metadata.distance = None
    mock_obj.metadata.certainty = None
    mock_obj.metadata.score = None
    response.objects = [mock_obj]

    captured_output = StringIO()
    sys.stdout = captured_output

    pp_objects(response, ["name", "description"])

    sys.stdout = sys.__stdout__
    output = captured_output.getvalue()

    assert "test-uuid-5678" in output
    assert "test_name" in output
    assert "None" in output


def test_parse_permission_collections():
    # Test basic collection permissions
    assert parse_permission("read_collections:Movies") == Permissions.collections(
        collection="Movies", read_config=True
    )

    # Test multiple collections
    assert parse_permission(
        "create_collections:Movies,Books,Films"
    ) == Permissions.collections(
        collection=["Movies", "Books", "Films"], create_collection=True
    )

    # Test crud collections
    assert parse_permission("crud_collections:Movies") == Permissions.collections(
        collection="Movies",
        create_collection=True,
        read_config=True,
        update_config=True,
        delete_collection=True,
    )


def test_parse_permissions_tenant():

    assert parse_permission("create_tenants:Movies") == Permissions.tenants(
        collection="Movies", create=True
    )

    assert parse_permission("read_tenants:Movies") == Permissions.tenants(
        collection="Movies", read=True
    )

    assert parse_permission("crud_tenants:Movies,Books,Films*") == Permissions.tenants(
        collection=["Movies", "Books", "Films*"],
        create=True,
        read=True,
        update=True,
        delete=True,
    )

    assert parse_permission(
        "read_tenants:Books:MyTenant*,YourTenant*"
    ) == Permissions.tenants(
        collection="Books", tenant=["MyTenant*", "YourTenant*"], read=True
    )

    assert parse_permission(
        "crd_tenants:Books,Movies:MyTenant*,YourTenant*"
    ) == Permissions.tenants(
        collection=["Books", "Movies"],
        tenant=["MyTenant*", "YourTenant*"],
        create=True,
        read=True,
        delete=True,
    )


def test_parse_permission_data():
    # Test basic data permissions
    assert parse_permission("read_data:Movies") == Permissions.data(
        collection="Movies", read=True
    )

    # Test multiple collections
    assert parse_permission("create_data:Movies,Books,Films") == Permissions.data(
        collection=["Movies", "Books", "Films"], create=True
    )

    # Test crud data
    assert parse_permission("crud_data:Movies") == Permissions.data(
        collection="Movies", create=True, read=True, update=True, delete=True
    )


def test_parse_permission_roles():

    # Test basic role permissions
    assert parse_permission("read_roles:custom") == Permissions.roles(
        role="custom", read=True
    )

    assert parse_permission("read_roles:custom,viewer") == Permissions.roles(
        role=["custom", "viewer"], read=True
    )

    # Test multiple roles
    assert parse_permission("read_roles:custom,editor,viewer") == Permissions.roles(
        role=["custom", "editor", "viewer"], read=True
    )

    # Test read with scope
    assert parse_permission("read_roles:custom:all") == Permissions.roles(
        role="custom", read=True, scope=RoleScope.ALL
    )

    # Test update roles
    assert parse_permission("update_roles:custom") == Permissions.roles(
        role="custom", update=True
    )
    assert parse_permission("update_roles:*:match") == Permissions.roles(
        role="*", update=True, scope=RoleScope.MATCH
    )

    # Test delete roles
    assert parse_permission("delete_roles:CustomMovies:all") == Permissions.roles(
        role="CustomMovies", delete=True, scope=RoleScope.ALL
    )

    # Test create roles
    assert parse_permission(
        "create_roles:admin1,admin2,admin3:match"
    ) == Permissions.roles(
        role=["admin1", "admin2", "admin3"], create=True, scope=RoleScope.MATCH
    )

    assert parse_permission("rucd_roles:CustomMovies:all") == Permissions.roles(
        role="CustomMovies",
        create=True,
        read=True,
        update=True,
        delete=True,
        scope=RoleScope.ALL,
    )

    assert parse_permission("cr_roles:admin,admin1,admin2") == Permissions.roles(
        role=["admin", "admin1", "admin2"],
        create=True,
        read=True,
        update=False,
        delete=False,
    )


def test_parse_permission_users():
    assert parse_permission("create_users:admin") == Permissions.users(
        user="admin", create=True
    )

    assert parse_permission("crud_users:admin") == Permissions.users(
        user="admin", create=True, read=True, update=True, delete=True
    )

    assert parse_permission("assign_and_revoke_users:admin") == Permissions.users(
        user="admin", assign_and_revoke=True
    )

    assert parse_permission("cr_users:admin1,admin2,viewer1") == Permissions.users(
        user=["admin1", "admin2", "viewer1"],
        create=True,
        read=True,
        update=False,
        delete=False,
    )

    assert parse_permission(
        "assign_and_revoke_users:admin,admin1,admin2"
    ) == Permissions.users(user=["admin", "admin1", "admin2"], assign_and_revoke=True)

    assert parse_permission("assign_and_revoke_users") == Permissions.users(
        user="*", assign_and_revoke=True
    )

    assert parse_permission("read_users:admin") == Permissions.users(
        user="admin", read=True
    )

    assert parse_permission("read_users:admin,admin1,admin2") == Permissions.users(
        user=["admin", "admin1", "admin2"], read=True
    )

    assert parse_permission("read_users") == Permissions.users(user="*", read=True)


def test_parse_permission_backups():
    # Test basic backup permissions: a bare collection list targets collections only
    assert parse_permission("manage_backups:Movies") == Permissions.backup(
        collection="Movies", role=[], user=[], manage=True
    )

    # Test multiple collections
    assert parse_permission("manage_backups:Movies,Books,Films") == Permissions.backup(
        collection=["Movies", "Books", "Films"], role=[], user=[], manage=True
    )

    # Test explicit collection target
    assert parse_permission("manage_backups:collection:Movies") == Permissions.backup(
        collection="Movies", role=[], user=[], manage=True
    )

    # Test no target covers every collection, role and user
    assert parse_permission("manage_backups") == Permissions.backup(
        collection="*", role="*", user="*", manage=True
    )
    assert parse_permission("read_backups") == Permissions.backup(
        collection="*", role="*", user="*", read=True
    )


def test_parse_permission_backups_roles_and_users():
    # Test role target
    assert parse_permission("manage_backups:role:admin") == Permissions.backup(
        role="admin", collection=[], user=[], manage=True
    )
    assert parse_permission("read_backups:role:admin,viewer") == Permissions.backup(
        role=["admin", "viewer"], collection=[], user=[], read=True
    )

    # Test user target
    assert parse_permission("manage_backups:user:alice") == Permissions.backup(
        user="alice", collection=[], role=[], manage=True
    )
    assert parse_permission("read_backups:user:alice,bob") == Permissions.backup(
        user=["alice", "bob"], collection=[], role=[], read=True
    )

    # Test wildcard role and user targets
    assert parse_permission("manage_backups:role:*") == Permissions.backup(
        role="*", collection=[], user=[], manage=True
    )
    assert parse_permission("manage_backups:user:*") == Permissions.backup(
        user="*", collection=[], role=[], manage=True
    )

    # Test invalid target
    with pytest.raises(ValueError, match="Invalid backup target: tenant"):
        parse_permission("manage_backups:tenant:Movies")

    # Test too many parts
    with pytest.raises(ValueError, match="Invalid permission format"):
        parse_permission("manage_backups:role:admin:extra")


def test_parse_permission_nodes():
    # Test basic node permissions
    assert parse_permission("read_nodes:minimal") == Permissions.Nodes.minimal(
        read=True
    )

    # Test verbose node permissions
    assert parse_permission("read_nodes:verbose:Movies") == Permissions.Nodes.verbose(
        collection="Movies", read=True
    )

    # Test multiple collections
    assert parse_permission(
        "read_nodes:verbose:Movies,Books,Films"
    ) == Permissions.Nodes.verbose(collection=["Movies", "Books", "Films"], read=True)


def test_parse_permission_aliases():
    assert parse_permission("crud_aliases:Movies") == Permissions.alias(
        alias="*", collection="Movies", create=True, read=True, update=True, delete=True
    )

    assert parse_permission("cud_aliases:Movies") == Permissions.alias(
        alias="*", collection="Movies", create=True, update=True, delete=True
    )

    assert parse_permission("rd_aliases:Movies*") == Permissions.alias(
        alias="*", collection="Movies*", read=True, delete=True
    )

    assert parse_permission("cr_aliases:Movies,Books,Films*") == Permissions.alias(
        alias="*",
        collection=["Movies", "Books", "Films*"],
        create=True,
        read=True,
        update=False,
        delete=False,
    )

    assert parse_permission("cr_aliases") == Permissions.alias(
        alias="*", collection="*", create=True, read=True, update=False, delete=False
    )

    assert parse_permission("create_aliases:Movies,Books:Alias*") == Permissions.alias(
        alias="Alias*", collection=["Movies", "Books"], create=True
    )

    assert parse_permission(
        "cru_aliases:*:Alias*,MyAlias*,Forget"
    ) == Permissions.alias(
        alias=["Alias*", "MyAlias*", "Forget"],
        collection="*",
        create=True,
        read=True,
        update=True,
    )

    assert parse_permission("create_aliases:Banks") == Permissions.alias(
        alias="*", collection="Banks", create=True
    )


def test_parse_permission_cluster():
    # Test cluster read permission
    assert parse_permission("read_cluster") == Permissions.cluster(read=True)


def test_parse_permission_invalid():
    # Test invalid action
    with pytest.raises(ValueError, match="Invalid permission action: invalid_action"):
        parse_permission("invalid_action:Movies")

    # Test invalid crud combination
    with pytest.raises(ValueError, match="Invalid crud combination: xyz"):
        parse_permission("xyz_collections:Movies")

    # Test invalid node verbosity
    with pytest.raises(ValueError, match="Input should be 'minimal' or 'verbose'"):
        parse_permission("read_nodes:invalid:Movies")

    # Test missing node verbosity
    with pytest.raises(ValueError, match="Input should be 'minimal' or 'verbose'"):
        parse_permission("read_nodes:Movies")

    # Test passing too many parts
    with pytest.raises(ValueError, match="Invalid permission format"):
        parse_permission("read_nodes:minimal:Movies:custom")

    # Test non existing actions
    with pytest.raises(ValueError, match="Invalid permission action: create_cluster"):
        parse_permission("create_cluster")

    with pytest.raises(ValueError, match="Invalid permission action: delete_backups"):
        parse_permission("delete_backups")

    with pytest.raises(ValueError, match="Invalid permission action: update_nodes"):
        parse_permission("update_nodes")


def test_parse_async_replication_config_none():
    assert parse_async_replication_config(None) is None


def test_parse_async_replication_config_empty():
    assert parse_async_replication_config(()) is None


def test_parse_async_replication_config_single_key():
    result = parse_async_replication_config(("max_workers=10",))
    assert result == {"max_workers": 10}


def test_parse_async_replication_config_multiple_keys():
    result = parse_async_replication_config(
        ("max_workers=10", "frequency=60", "propagation_concurrency=4")
    )
    assert result == {"max_workers": 10, "frequency": 60, "propagation_concurrency": 4}


def test_parse_async_replication_config_all_keys():
    all_keys = (
        "max_workers=1",
        "hashtree_height=2",
        "frequency=3",
        "frequency_while_propagating=4",
        "alive_nodes_checking_frequency=5",
        "logging_frequency=6",
        "diff_batch_size=7",
        "diff_per_node_timeout=8",
        "pre_propagation_timeout=9",
        "propagation_timeout=10",
        "propagation_limit=11",
        "propagation_delay=12",
        "propagation_concurrency=13",
        "propagation_batch_size=14",
    )
    result = parse_async_replication_config(all_keys)
    assert len(result) == 14
    assert result["max_workers"] == 1
    assert result["propagation_batch_size"] == 14


def test_parse_async_replication_config_invalid_key():
    with pytest.raises(ValueError, match="Unknown async replication config key"):
        parse_async_replication_config(("invalid_key=10",))


def test_parse_async_replication_config_invalid_value():
    with pytest.raises(ValueError, match="Must be an integer"):
        parse_async_replication_config(("max_workers=abc",))


def test_parse_async_replication_config_missing_equals():
    with pytest.raises(ValueError, match="Expected key=value"):
        parse_async_replication_config(("max_workers",))


def test_parse_async_replication_config_reset():
    result = parse_async_replication_config(("reset",))
    assert result == {}


def test_parse_async_replication_config_reset_case_insensitive():
    assert parse_async_replication_config(("Reset",)) == {}
    assert parse_async_replication_config(("RESET",)) == {}
    assert parse_async_replication_config((" reset ",)) == {}


def test_parse_async_replication_config_reset_with_other_keys():
    with pytest.raises(ValueError, match="Expected key=value"):
        parse_async_replication_config(("reset", "max_workers=10"))


def test_deprecated_async_replication_keys_still_accepted():
    """Deprecated keys must keep parsing, so older servers are not broken."""
    for key in ASYNC_REPLICATION_CONFIG_DEPRECATED_KEYS:
        assert key in ASYNC_REPLICATION_CONFIG_KEYS
        assert parse_async_replication_config((f"{key}=10",)) == {key: 10}


def test_async_replication_help_flags_deprecated_keys():
    assert "Deprecated keys, ignored by Weaviate >= v1.37.3" in (
        ASYNC_REPLICATION_CONFIG_HELP
    )
    for key in ASYNC_REPLICATION_CONFIG_DEPRECATED_KEYS:
        assert key in ASYNC_REPLICATION_CONFIG_HELP


def test_warn_removed_async_replication_keys_on_new_server(capsys):
    client = MagicMock()
    client.get_meta.return_value = {"version": "1.37.3"}

    warn_removed_async_replication_keys(client, {"max_workers": 10})

    captured = capsys.readouterr()
    assert "max_workers removed from the Weaviate server schema in v1.37.3" in (
        captured.out + captured.err
    )


def test_warn_removed_async_replication_keys_lists_all_removed_keys(capsys):
    client = MagicMock()
    client.get_meta.return_value = {"version": "1.38.0"}

    warn_removed_async_replication_keys(
        client, {"max_workers": 10, "alive_nodes_checking_frequency": 30}
    )

    captured = capsys.readouterr()
    assert "alive_nodes_checking_frequency, max_workers removed" in (
        captured.out + captured.err
    )


def test_warn_removed_async_replication_keys_silent_on_old_server(capsys):
    client = MagicMock()
    client.get_meta.return_value = {"version": "1.37.2"}

    warn_removed_async_replication_keys(client, {"max_workers": 10})

    assert capsys.readouterr().out == ""


def test_warn_removed_async_replication_keys_silent_for_supported_keys(capsys):
    client = MagicMock()
    client.get_meta.return_value = {"version": "1.38.0"}

    warn_removed_async_replication_keys(client, {"frequency": 60})

    assert capsys.readouterr().out == ""


def test_warn_removed_async_replication_keys_handles_empty_config(capsys):
    """None (unset) and {} (reset) must not trigger a server version lookup."""
    client = MagicMock()

    warn_removed_async_replication_keys(client, None)
    warn_removed_async_replication_keys(client, {})

    client.get_meta.assert_not_called()
    assert capsys.readouterr().out == ""
