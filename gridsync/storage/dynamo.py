"""
DynamoDB-backed persistence for Raft state and cluster membership.

Two tables are used:
  gridsync_raft_state    — one row per node storing current_term, voted_for, log
  gridsync_cluster_nodes — cluster membership registry

All operations are async via aiobotocore.
"""

from __future__ import annotations

import json
import logging
from typing import Any, Dict, List, Optional

import aiobotocore.session

log = logging.getLogger(__name__)

RAFT_TABLE = "gridsync_raft_state"
NODES_TABLE = "gridsync_cluster_nodes"


class DynamoStorage:
    def __init__(self, region: str = "us-east-1", endpoint_url: Optional[str] = None):
        self._region = region
        self._endpoint_url = endpoint_url   # override for local DynamoDB
        self._session = aiobotocore.session.get_session()
        self._client = None

    async def __aenter__(self):
        self._client = await self._session.create_client(
            "dynamodb",
            region_name=self._region,
            endpoint_url=self._endpoint_url,
        ).__aenter__()
        return self

    async def __aexit__(self, *args):
        if self._client:
            await self._client.__aexit__(*args)

    # ------------------------------------------------------------------
    # Table bootstrap (idempotent)
    # ------------------------------------------------------------------

    async def ensure_tables(self) -> None:
        for table, pk in [
            (RAFT_TABLE, "node_id"),
            (NODES_TABLE, "node_id"),
        ]:
            await self._ensure_table(table, pk)

    async def _ensure_table(self, table: str, pk: str) -> None:
        try:
            await self._client.create_table(
                TableName=table,
                KeySchema=[{"AttributeName": pk, "KeyType": "HASH"}],
                AttributeDefinitions=[{"AttributeName": pk, "AttributeType": "S"}],
                BillingMode="PAY_PER_REQUEST",
            )
            log.info("Created DynamoDB table: %s", table)
        except self._client.exceptions.ResourceInUseException:
            pass   # already exists

    # ------------------------------------------------------------------
    # Raft state persistence
    # ------------------------------------------------------------------

    async def save_raft_state(self, node_id: str, term: int, voted_for: Optional[str], log_entries: list) -> None:
        await self._client.put_item(
            TableName=RAFT_TABLE,
            Item={
                "node_id": {"S": node_id},
                "current_term": {"N": str(term)},
                "voted_for": {"S": voted_for or ""},
                "log": {"S": json.dumps(log_entries)},
            },
        )

    async def load_raft_state(self, node_id: str) -> Optional[Dict[str, Any]]:
        resp = await self._client.get_item(
            TableName=RAFT_TABLE,
            Key={"node_id": {"S": node_id}},
        )
        item = resp.get("Item")
        if not item:
            return None
        return {
            "current_term": int(item["current_term"]["N"]),
            "voted_for": item["voted_for"]["S"] or None,
            "log": json.loads(item["log"]["S"]),
        }

    # ------------------------------------------------------------------
    # Cluster membership registry
    # ------------------------------------------------------------------

    async def register_node(self, node_id: str, host: str, client_port: int, peer_port: int) -> None:
        await self._client.put_item(
            TableName=NODES_TABLE,
            Item={
                "node_id": {"S": node_id},
                "host": {"S": host},
                "client_port": {"N": str(client_port)},
                "peer_port": {"N": str(peer_port)},
                "status": {"S": "active"},
            },
        )

    async def deregister_node(self, node_id: str) -> None:
        await self._client.update_item(
            TableName=NODES_TABLE,
            Key={"node_id": {"S": node_id}},
            UpdateExpression="SET #s = :v",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={":v": {"S": "inactive"}},
        )

    async def list_active_nodes(self) -> List[Dict[str, Any]]:
        resp = await self._client.scan(
            TableName=NODES_TABLE,
            FilterExpression="#s = :v",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={":v": {"S": "active"}},
        )
        results = []
        for item in resp.get("Items", []):
            results.append({
                "node_id": item["node_id"]["S"],
                "host": item["host"]["S"],
                "client_port": int(item["client_port"]["N"]),
                "peer_port": int(item["peer_port"]["N"]),
            })
        return results
