import json
import time
from collections.abc import Callable
from typing import Any

import weaviate.classes.replication as wvcr
import weaviate.outputs.cluster as wvoc
import weaviate.outputs.replication as wvor
from prettytable import PrettyTable
from weaviate.client import WeaviateClient

from weaviate_cli.errors import CLIError, ExitCode

_TERMINAL_REPLICATION_STATES = {"READY", "CANCELLED", "FAILED", "ERROR"}


class ClusterManager:
    def __init__(self, client: WeaviateClient, printer: Callable[[str], None] = print):
        self.client = client
        self.printer = printer

    def start_replication(
        self,
        collection: str,
        shard: str,
        source_node: str,
        target_node: str,
        type_: str,
    ) -> str:
        """Start a replication in Weaviate."""
        try:
            uuid = self.client.cluster.replicate(
                collection=collection,
                shard=shard,
                source_node=source_node,
                target_node=target_node,
                replication_type=wvcr.ReplicationType(type_),
            )
            return str(uuid)
        except Exception as e:
            raise Exception(f"Error starting replication: {e}") from e

    def delete_replication(self, op_id: str) -> None:
        """Delete a replication in Weaviate."""
        try:
            self.client.cluster.replications.delete(uuid=op_id)
        except Exception as e:
            raise Exception(
                f"Error deleting replication with UUID '{op_id}': {e}"
            ) from e

    def delete_all_replication(self) -> None:
        """Delete all replications in Weaviate."""
        try:
            self.client.cluster.replications.delete_all()
        except Exception as e:
            raise Exception(f"Error deleting all replications: {e}") from e

    def cancel_replication(self, op_id: str) -> None:
        """Cancel a replication operation in Weaviate."""
        try:
            self.client.cluster.replications.cancel(uuid=op_id)
        except Exception as e:
            raise Exception(
                f"Error cancelling replication with UUID '{op_id}': {e}"
            ) from e

    def get_replication(self, op_id: str, include_history: bool):
        """Get details of a replication operation in Weaviate."""
        try:
            return self.client.cluster.replications.get(
                uuid=op_id, include_history=include_history
            )
        except Exception as e:
            raise Exception(
                f"Error getting replication with UUID '{op_id}': {e}"
            ) from e

    def get_all_replications(self):
        """Get all replication operations in Weaviate."""
        try:
            return self.client.cluster.replications.list_all()
        except Exception as e:
            raise Exception(f"Error getting replications: {e}") from e

    def query_replications_by_collection(self, collection: str, include_history: bool):
        """Query replications by collection."""
        try:
            return self.client.cluster.replications.query(
                collection=collection, include_history=include_history
            )
        except Exception as e:
            raise Exception(
                f"Error querying replications for collection '{collection}': {e}"
            ) from e

    def query_replications_by_shard(
        self, collection: str, shard: str, include_history: bool
    ):
        """Query replications by collection and shard."""
        try:
            return self.client.cluster.replications.query(
                collection=collection, shard=shard, include_history=include_history
            )
        except Exception as e:
            raise Exception(
                f"Error querying replications for collection '{collection}' and shard '{shard}': {e}"
            ) from e

    def query_replications_by_node(self, node: str, include_history: bool):
        """Query replications by node."""
        try:
            return self.client.cluster.replications.query(
                target_node=node, include_history=include_history
            )
        except Exception as e:
            raise Exception(
                f"Error querying replications for node '{node}': {e}"
            ) from e

    def query_all_replications(self, include_history: bool):
        """Get all replication operations in Weaviate."""
        try:
            return self.client.cluster.replications.query(
                include_history=include_history
            )
        except Exception as e:
            raise Exception(f"Error getting replications: {e}") from e

    def query_replications(
        self,
        *,
        collection: str | None = None,
        shard: str | None = None,
        target_node: str | None = None,
        include_history: bool = False,
    ):
        """Query replications using any combination of collection, shard, and target_node filters."""
        kwargs: dict[str, Any] = {"include_history": include_history}
        if collection is not None:
            kwargs["collection"] = collection
        if shard is not None:
            kwargs["shard"] = shard
        if target_node is not None:
            kwargs["target_node"] = target_node
        try:
            operations = self.client.cluster.replications.query(**kwargs)
            if collection is not None and target_node is not None:
                # The server's collection query does not intersect its node filter.
                return [op for op in operations if op.target_node == target_node]
            return operations
        except Exception as e:
            raise Exception(f"Error querying replications: {e}") from e

    def wait_for_replication(
        self,
        op_id: str,
        *,
        timeout: float = 300.0,
        poll_interval: float = 1.0,
        sleep_fn: Callable[[float], None] = time.sleep,
        monotonic_fn: Callable[[], float] = time.monotonic,
    ) -> Any:
        """Poll a replication operation until it reaches a terminal state."""
        deadline = monotonic_fn() + timeout
        while True:
            op = self.get_replication(op_id=op_id, include_history=False)
            if op is None:
                raise CLIError(
                    code="REPLICATION_NOT_FOUND",
                    message=f"Replication operation '{op_id}' was not found while waiting.",
                    exit_code=ExitCode.NOT_FOUND,
                )
            state = str(op.status.state.value).upper()
            if state in _TERMINAL_REPLICATION_STATES:
                if state != "READY":
                    errors = list(op.status.errors) if op.status.errors else []
                    detail = f" ({'; '.join(errors)})" if errors else ""
                    raise CLIError(
                        code="REPLICATION_FAILED",
                        message=f"Replication '{op_id}' finished with status '{state}'{detail}.",
                        exit_code=ExitCode.RUNTIME,
                    )
                return op
            if monotonic_fn() >= deadline:
                raise CLIError(
                    code="REPLICATION_TIMEOUT",
                    message=f"Timed out after {int(timeout)}s waiting for replication '{op_id}' (last state: {state}).",
                    exit_code=ExitCode.RUNTIME,
                    hint=f"Check progress with 'weaviate-cli replication get {op_id} --history'.",
                )
            sleep_fn(poll_interval)

    def print_replication(
        self, replication: wvor.ReplicateOperation, json_output: bool = False
    ) -> None:
        """Print replication in a human-readable format."""
        if json_output:
            data = {
                "uuid": str(replication.uuid),
                "type": replication.transfer_type.value,
                "collection": replication.collection,
                "shard": replication.shard,
                "source_node": replication.source_node,
                "target_node": replication.target_node,
                "status": replication.status.state.value,
                "errors": (
                    list(replication.status.errors) if replication.status.errors else []
                ),
            }
            if replication.status_history is not None:
                data["status_history"] = [
                    {
                        "state": s.state.value,
                        "errors": list(s.errors) if s.errors else [],
                    }
                    for s in replication.status_history
                ]
            self.printer(json.dumps(data, indent=2, default=str))
            return

        self.printer(f"{'-' * 6} {replication.uuid} {'-' * 6}")  # uuid is 36 chars long
        self.printer(f"Type: {replication.transfer_type.value}")
        self.printer(f"Collection: {replication.collection}")
        self.printer(f"Shard: {replication.shard}")
        self.printer(f"Source Node: {replication.source_node}")
        self.printer(f"Target Node: {replication.target_node}")

        self.printer(f"Status: {replication.status.state.value}")
        last_error = self.__get_last_error(replication)
        if last_error != "":
            self.printer(f"Last Error: {self.__get_last_error(replication)}")

        if len(replication.status.errors) > 0:
            self.printer("Errors:")
            for error in replication.status.errors:
                self.printer(f"  - {error}")

        self.printer("-" * 50)

        if replication.status_history is not None:
            self.printer("Status History:")
            for status in replication.status_history:
                self.printer(f"  - {status.state.value}")
                if len(status.errors) > 0:
                    self.printer("    Errors:")
                    for error in status.errors:
                        self.printer(f"      - {error}")
                    self.printer("-" * 50)

    def print_replications(
        self, replications: wvor.ReplicateOperations, json_output: bool = False
    ) -> None:
        """Print a list of replications in a human-readable format."""
        if json_output:
            if not replications:
                self.printer(json.dumps({"replications": []}, indent=2))
                return
            reps = []
            for r in replications:
                rep_data = {
                    "uuid": str(r.uuid),
                    "status": r.status.state.value,
                    "collection": r.collection,
                    "shard": r.shard,
                    "source_node": r.source_node,
                    "target_node": r.target_node,
                    "type": r.transfer_type.value,
                }
                reps.append(rep_data)
            self.printer(json.dumps({"replications": reps}, indent=2, default=str))
            return

        if not replications:
            self.printer("No replications found.")
            return

        table = PrettyTable()
        table.field_names = [
            "UUID",
            "Status",
            "Collection",
            "Shard",
            "Source Node",
            "Target Node",
            "Type",
            "History",
            "Last Error",
        ]

        for replication in replications:
            table.add_row(
                [
                    replication.uuid,
                    replication.status.state.value,
                    replication.collection,
                    replication.shard,
                    replication.source_node,
                    replication.target_node,
                    replication.transfer_type.value,
                    (
                        " | ".join(
                            status.state.value for status in replication.status_history
                        )
                        if replication.status_history
                        else ""
                    ),
                    self.__get_last_error(replication),
                ]
            )

        self.printer(str(table))

    def __get_last_error(self, replication: wvor.ReplicateOperation) -> str:
        """Get the last error from a replication operation."""
        if len(replication.status.errors) > 0:
            return replication.status.errors[0]
        if replication.status_history is not None:
            for status in replication.status_history:
                if len(status.errors) > 0:
                    return status.errors[0]
        return ""

    def query_sharding_state(self, collection: str, shard: str | None):
        """Query the sharding state of a collection or shard."""
        try:
            return self.client.cluster.query_sharding_state(
                collection=collection, shard=shard
            )
        except Exception as e:
            raise Exception(
                f"Error querying sharding state for collection '{collection}' and shard '{shard}': {e}"
            ) from e

    def print_sharding_state(
        self, sharding_state: wvoc.ShardingState, json_output: bool = False
    ) -> None:
        """Print the sharding state in a human-readable format."""
        if json_output:
            shards_data = []
            for shard in sharding_state.shards:
                shards_data.append(
                    {
                        "name": shard.name,
                        "replicas": list(shard.replicas) if shard.replicas else [],
                    }
                )
            self.printer(json.dumps({"shards": shards_data}, indent=2, default=str))
            return

        table = PrettyTable()

        table.field_names = ["Shard", "Replicas"]
        for shard in sharding_state.shards:
            replicas = " | ".join(shard.replicas) if shard.replicas else "None"
            table.add_row([shard.name, replicas])

        self.printer(str(table))
