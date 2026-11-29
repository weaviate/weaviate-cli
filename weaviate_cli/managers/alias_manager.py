import json

import click
from weaviate.aliases.alias import AliasReturn
from weaviate.client import WeaviateClient

from weaviate_cli.errors import CLIError, ExitCode


class AliasManager:
    def __init__(self, client: WeaviateClient):
        self.client = client

    def create_alias(self, alias_name: str, collection: str) -> None:
        try:
            self.client.alias.create(
                alias_name=alias_name, target_collection=collection
            )
        except Exception as e:
            raise Exception(f"Error creating alias '{alias_name}': {e}") from e

    def update_alias(self, alias_name: str, collection: str) -> None:
        try:
            updated = self.client.alias.update(
                alias_name=alias_name, new_target_collection=collection
            )
            if not updated:
                raise CLIError(
                    "ALIAS_NOT_FOUND",
                    f"Alias '{alias_name}' not found.",
                    exit_code=ExitCode.NOT_FOUND,
                )
        except CLIError:
            raise
        except Exception as e:
            raise Exception(f"Error updating alias '{alias_name}': {e}") from e

    def get_alias(self, alias_name: str) -> AliasReturn | None:
        try:
            return self.client.alias.get(alias_name=alias_name)
        except Exception as e:
            raise Exception(f"Error getting alias '{alias_name}': {e}") from e

    def delete_alias(self, alias_name: str) -> None:
        try:
            self.client.alias.delete(alias_name=alias_name)
        except Exception as e:
            raise Exception(f"Error deleting alias '{alias_name}': {e}") from e

    def list_aliases(self, collection: str | None = None) -> dict[str, AliasReturn]:
        try:
            return self.client.alias.list_all(collection=collection)
        except Exception as e:
            raise Exception(f"Error listing aliases: {e}") from e

    def print_alias(self, alias: AliasReturn, json_output: bool = False) -> None:
        if json_output:
            click.echo(
                json.dumps(
                    {"alias": alias.alias, "collection": alias.collection}, indent=2
                )
            )
        else:
            click.echo(f"Alias: {alias.alias} -> {alias.collection}")
