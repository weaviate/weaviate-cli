from __future__ import annotations

from typing import Any

from weaviate.client import WeaviateClient

from weaviate_cli.types.models import CollectionInfo, NodeInfo, ShardInfo

_RAFT_SUFFRAGE_LABELS: dict[int, str] = {
    0: "Voter",
    1: "Nonvoter",
    2: "Staging",
}


def _format_suffrage(value: Any) -> Any:
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return _RAFT_SUFFRAGE_LABELS.get(value, str(value))
    return value


def _serialize_raft_stats(raft: Any) -> dict[str, Any] | None:
    if raft is None:
        return None
    latest_cfg = getattr(raft, "latest_configuration", None) or []
    members = [
        {
            "node_id": getattr(m, "node_id", None),
            "address": getattr(m, "address", None),
            "suffrage": _format_suffrage(getattr(m, "suffrage", None)),
        }
        for m in latest_cfg
    ]
    return {
        "state": getattr(raft, "state", None),
        "term": getattr(raft, "term", None),
        "applied_index": getattr(raft, "applied_index", None),
        "commit_index": getattr(raft, "commit_index", None),
        "fsm_pending": getattr(raft, "fsm_pending", None),
        "last_contact": getattr(raft, "last_contact", None),
        "last_log_index": getattr(raft, "last_log_index", None),
        "last_log_term": getattr(raft, "last_log_term", None),
        "last_snapshot_index": getattr(raft, "last_snapshot_index", None),
        "last_snapshot_term": getattr(raft, "last_snapshot_term", None),
        "latest_configuration_index": getattr(raft, "latest_configuration_index", None),
        "latest_configuration": members,
        "num_peers": getattr(raft, "num_peers", None),
    }


class NodeManager:
    def __init__(self, client: WeaviateClient):
        self.client = client

    def get_cluster_statistics(self) -> dict[str, Any]:
        """Fetch Raft consensus statistics from GET /v1/cluster/statistics."""
        stats = self.client.cluster.statistics()
        raw_nodes = getattr(stats, "statistics", None) or []
        node_entries: list[dict[str, Any]] = []
        for entry in raw_nodes:
            node_entries.append(
                {
                    "name": getattr(entry, "name", None),
                    "status": getattr(entry, "status", None),
                    "ready": getattr(entry, "ready", None),
                    "db_loaded": getattr(entry, "db_loaded", None),
                    "is_voter": getattr(entry, "is_voter", None),
                    "is_open": getattr(entry, "is_open", None),
                    "leader_id": getattr(entry, "leader_id", None),
                    "leader_address": getattr(entry, "leader_address", None),
                    "initial_last_applied_index": getattr(
                        entry, "initial_last_applied_index", None
                    ),
                    "candidates": getattr(entry, "candidates", None),
                    "raft": _serialize_raft_stats(getattr(entry, "raft", None)),
                }
            )

        payload: dict[str, Any] = {
            "synchronized": bool(getattr(stats, "synchronized", False)),
            "nodes": node_entries,
        }

        return payload

    def get_nodes(
        self,
        minimal: bool = False,
        shards: bool = False,
        collections: bool = False,
        collection: str | None = None,
        shard: str | None = None,
        include_empty_replication_factor: bool = True,
    ) -> dict:
        """Return node, collection, or shard rows for the requested cluster view.

        When a collection has no shards, its replication factor requires a separate
        schema read. Only request it for consumers that display the factor.
        """
        if minimal:
            nodes = self.__get_nodes_minimal()
            nodes_data = [
                {"name": n.name, "status": str(n.status), "version": n.version}
                for n in nodes
            ]
            return {"nodes": nodes_data}

        nodes = self.__get_nodes_verbose(collection=collection, shard=shard)
        if collection:
            collection_shards = self.get_collection_shards(
                collection, nodes, shard_name=shard
            )
            rf = (
                (
                    self.client.collections.get(collection)
                    .config.get()
                    .replication_config.factor
                )
                if collection_shards or include_empty_replication_factor
                else None
            )
            shards_data = [
                {
                    "name": s.name,
                    "node_distribution": s.node_objects,
                    "status": str(s.vector_indexing_status),
                    "vector_queue_length": s.vector_queue_length,
                    "compressed": s.compressed,
                    "loaded": s.loaded,
                }
                for s in collection_shards
            ]
            return {
                "collection": collection,
                "replication_factor": rf,
                "shards": shards_data,
            }
        if shards or shard:
            shard_objects = self.get_shards_objects(nodes, shard_name=shard)
            shards_data = [
                {
                    "name": s.name,
                    "collection": s.collection,
                    "node_distribution": s.node_objects,
                    "status": str(s.vector_indexing_status),
                    "vector_queue_length": s.vector_queue_length,
                    "compressed": s.compressed,
                    "loaded": s.loaded,
                }
                for s in shard_objects
            ]
            return {"shards": shards_data}
        if collections:
            collection_objects = self.get_collections_objects(nodes)
            cols_data = []
            for c in collection_objects:
                rf = (
                    self.client.collections.get(c.name)
                    .config.get()
                    .replication_config.factor
                )
                cols_data.append(
                    {
                        "name": c.name,
                        "replication_factor": rf,
                        "node_distribution": c.node_objects,
                        "total_objects": c.total_objects,
                    }
                )
            return {"collections": cols_data}
        node_objects = self.get_nodes_objects(nodes)
        nodes_data = [
            {
                "name": n.name,
                "status": str(n.status),
                "version": n.version,
                "object_count": n.object_count,
                "shard_count": n.shard_count,
            }
            for n in node_objects
        ]
        return {"nodes": nodes_data}

    def get_nodes_objects(self, nodes=None) -> list[NodeInfo]:
        if nodes is None:
            nodes = self.__get_nodes_verbose()

        node_infos = []
        for node in nodes:
            object_count = (
                sum(shard.object_count for shard in node.shards) if node.shards else 0
            )
            shard_count = len(node.shards) if node.shards else 0

            node_infos.append(
                NodeInfo(
                    name=node.name,
                    status=node.status,
                    version=node.version,
                    object_count=object_count,
                    shard_count=shard_count,
                )
            )
        return node_infos

    def get_shards_objects(
        self, nodes=None, *, shard_name: str | None = None
    ) -> list[ShardInfo]:
        if nodes is None:
            nodes = self.__get_nodes_verbose(shard=shard_name)

        shard_dict: dict[str, ShardInfo] = {}

        for node in nodes:
            if not node.shards:
                continue

            for shard in node.shards:
                if shard_name is not None and shard.name != shard_name:
                    continue
                shard_key = f"{shard.collection}:{shard.name}"
                qlen = int(getattr(shard, "vector_queue_length", 0) or 0)
                compressed = getattr(shard, "compressed", None)
                if shard_key not in shard_dict:
                    shard_dict[shard_key] = ShardInfo(
                        name=shard.name,
                        collection=shard.collection,
                        node_objects={},
                        vector_indexing_status=shard.vector_indexing_status,
                        loaded=shard.loaded,
                        vector_queue_length=qlen,
                        compressed=compressed,
                    )
                else:
                    shard_dict[shard_key].vector_queue_length += qlen
                    if compressed is True:
                        shard_dict[shard_key].compressed = True
                shard_dict[shard_key].node_objects[node.name] = shard.object_count

        return list(shard_dict.values())

    def get_collections_objects(self, nodes=None) -> list[CollectionInfo]:
        if nodes is None:
            nodes = self.__get_nodes_verbose()

        collection_dict: dict[str, CollectionInfo] = {}

        for node in nodes:
            if not node.shards:
                continue

            for shard in node.shards:
                if shard.collection not in collection_dict:
                    collection_dict[shard.collection] = CollectionInfo(
                        name=shard.collection, node_objects={}, total_objects=0
                    )

                current_count = collection_dict[shard.collection].node_objects.get(
                    node.name, 0
                )
                collection_dict[shard.collection].node_objects[node.name] = (
                    current_count + shard.object_count
                )
                collection_dict[shard.collection].total_objects += shard.object_count

        return list(collection_dict.values())

    def get_collection_shards(
        self,
        collection_name: str,
        nodes=None,
        *,
        shard_name: str | None = None,
    ) -> list[ShardInfo]:
        """Get shard information for a specific collection."""
        if nodes is None:
            nodes = self.__get_nodes_verbose(
                collection=collection_name, shard=shard_name
            )

        shard_dict: dict[str, ShardInfo] = {}

        for node in nodes:
            if not node.shards:
                continue

            for shard in node.shards:
                if shard.collection != collection_name:
                    continue
                if shard_name is not None and shard.name != shard_name:
                    continue

                qlen = int(getattr(shard, "vector_queue_length", 0) or 0)
                compressed = getattr(shard, "compressed", None)
                if shard.name not in shard_dict:
                    shard_dict[shard.name] = ShardInfo(
                        name=shard.name,
                        collection=shard.collection,
                        node_objects={},
                        vector_indexing_status=shard.vector_indexing_status,
                        loaded=shard.loaded,
                        vector_queue_length=qlen,
                        compressed=compressed,
                    )
                else:
                    shard_dict[shard.name].vector_queue_length += qlen
                    if compressed is True:
                        shard_dict[shard.name].compressed = True
                shard_dict[shard.name].node_objects[node.name] = shard.object_count

        return list(shard_dict.values())

    def __get_nodes_verbose(
        self, collection: str | None = None, shard: str | None = None
    ):
        kwargs: dict[str, Any] = {"output": "verbose", "collection": collection}
        if shard is not None:
            kwargs["shard"] = shard
        return self.client.cluster.nodes(**kwargs)

    def __get_nodes_minimal(self):
        return self.client.cluster.nodes(output="minimal")
