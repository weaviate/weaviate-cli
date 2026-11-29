from collections.abc import Iterator

from weaviate import WeaviateClient
from weaviate.collections.classes.config import ShardStatus

from weaviate_cli.defaults import GetShardsDefaults, UpdateShardsDefaults
from weaviate_cli.errors import CLIError, ExitCode


class ShardManager:
    def __init__(self, client: WeaviateClient):
        self.client = client

    def _collection_names(self, collection: str | None) -> list[str]:
        if collection is None:
            return list(self.client.collections.list_all())
        if not self.client.collections.exists(collection):
            raise CLIError(
                code="COLLECTION_NOT_FOUND",
                message=f"Collection '{collection}' does not exist",
                exit_code=ExitCode.NOT_FOUND,
            )
        return [collection]

    def iter_shards(
        self, collection: str | None = GetShardsDefaults.collection
    ) -> Iterator[tuple[str, list[ShardStatus]]]:
        """Yield each collection and its shard statuses as they arrive."""
        for name in self._collection_names(collection):
            yield name, self.client.collections.get(name).config.get_shards()

    def iter_shard_updates(
        self,
        status: str = UpdateShardsDefaults.status,
        collection: str | None = UpdateShardsDefaults.collection,
        shards: str | None = UpdateShardsDefaults.shards,
        all: bool = UpdateShardsDefaults.all,
    ) -> Iterator[tuple[str, list[str]]]:
        """Apply updates during iteration, yielding each completed collection before starting the next."""
        if status not in ("READY", "READONLY"):
            raise ValueError("Shard status must be READY or READONLY.")
        if all and collection is not None:
            raise CLIError(
                "CONFLICTING_OPTIONS",
                "Cannot use 'all' flag with specific collection",
                exit_code=ExitCode.USAGE,
            )
        if all and shards is not None:
            raise CLIError(
                "CONFLICTING_OPTIONS",
                "Cannot use 'all' flag with specific shards",
                exit_code=ExitCode.USAGE,
            )
        if not all and collection is None:
            return
        for name in self._collection_names(collection):
            config = self.client.collections.get(name).config
            available = [s.name for s in config.get_shards()]
            selected = shards.split(",") if shards else available
            if shards:
                for shard in selected:
                    if shard not in available:
                        raise CLIError(
                            "SHARD_NOT_FOUND",
                            f"Shard '{shard}' does not exist in collection '{name}'",
                            exit_code=ExitCode.NOT_FOUND,
                        )
            config.update_shards(status, selected)
            yield name, selected
