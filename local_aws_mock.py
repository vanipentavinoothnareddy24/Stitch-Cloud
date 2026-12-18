"""
Local JSON-backed mock implementations of Amazon DynamoDB and Amazon SNS.

Used automatically when no AWS credentials are configured (or when
STORAGE_BACKEND=local) so TailorBooking can run and be tested fully on
localhost without an AWS account or EC2 IAM role.
"""

from __future__ import annotations

import copy
from decimal import Decimal
import json
import logging
import os
import re
import threading
import uuid
from typing import Any, Dict, Iterable, List, Optional, Tuple

from boto3.dynamodb.types import TypeDeserializer
from botocore.exceptions import ClientError

logger = logging.getLogger("tailorbooking.local_mock")

_DESERIALIZER = TypeDeserializer()


def _client_error(code: str, message: str, operation: str) -> ClientError:
    return ClientError(
        {"Error": {"Code": code, "Message": message}},
        operation,
    )


def _json_encode(obj: Any) -> Any:
    if isinstance(obj, Decimal):
        return {"__decimal__": str(obj)}
    if isinstance(obj, dict):
        return {k: _json_encode(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_json_encode(v) for v in obj]
    return obj


def _json_decode(obj: Any) -> Any:
    if isinstance(obj, dict):
        if list(obj.keys()) == ["__decimal__"]:
            return Decimal(obj["__decimal__"])
        return {k: _json_decode(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_json_decode(v) for v in obj]
    return obj


def _resolve_attr_name(token: str, attr_names: Optional[Dict[str, str]]) -> str:
    token = token.strip()
    if attr_names and token in attr_names:
        return attr_names[token]
    return token


def _evaluate_condition(
    item: Optional[Dict[str, Any]],
    condition_expr: Optional[str],
    attr_names: Optional[Dict[str, str]],
    attr_values: Optional[Dict[str, Any]],
) -> bool:
    if not condition_expr:
        return True

    clauses = [c.strip() for c in re.split(r"\s+AND\s+", condition_expr.strip())]
    for clause in clauses:
        if clause.startswith("attribute_exists(") and clause.endswith(")"):
            attr = _resolve_attr_name(clause[len("attribute_exists("):-1], attr_names)
            if item is None or attr not in item:
                return False
        elif clause.startswith("attribute_not_exists(") and clause.endswith(")"):
            attr = _resolve_attr_name(clause[len("attribute_not_exists("):-1], attr_names)
            if item is not None and attr in item:
                return False
        elif "=" in clause:
            left, right = [part.strip() for part in clause.split("=", 1)]
            attr = _resolve_attr_name(left, attr_names)
            if not attr_values or right not in attr_values:
                raise ValueError(f"Missing ExpressionAttributeValue for {right}")
            if item is None or item.get(attr) != attr_values[right]:
                return False
        else:
            raise ValueError(f"Unsupported ConditionExpression clause: {clause}")
    return True


def _apply_update_expression(
    item: Dict[str, Any],
    update_expr: str,
    attr_names: Optional[Dict[str, str]],
    attr_values: Optional[Dict[str, Any]],
) -> None:
    expr = update_expr.strip()
    if not expr.upper().startswith("SET "):
        raise ValueError(f"Unsupported UpdateExpression: {update_expr}")

    assignments = [part.strip() for part in expr[4:].split(",") if part.strip()]
    for assignment in assignments:
        left, right = [part.strip() for part in assignment.split("=", 1)]
        attr = _resolve_attr_name(left, attr_names)
        if not attr_values or right not in attr_values:
            raise ValueError(f"Missing ExpressionAttributeValue for {right}")
        item[attr] = copy.deepcopy(attr_values[right])


def _extract_key_filters(key_condition: Any) -> Dict[str, Any]:
    if key_condition is None:
        return {}
    expr = key_condition.get_expression()
    op = expr.get("operator")
    values = expr.get("values", ())
    if op == "=":
        key_obj, target_val = values
        return {key_obj.name: target_val}
    if op == "AND":
        filters: Dict[str, Any] = {}
        for sub in values:
            filters.update(_extract_key_filters(sub))
        return filters
    raise ValueError(f"Unsupported KeyConditionExpression operator: {op}")


class _LocalStorage:
    """Thread-safe JSON file store for local DynamoDB tables."""

    def __init__(self, db_path: str, table_keys: Dict[str, Tuple[str, ...]]) -> None:
        self.db_path = db_path
        self.table_keys = table_keys
        self._lock = threading.RLock()
        self._data: Dict[str, List[Dict[str, Any]]] = {name: [] for name in table_keys}
        self._load()

    def _load(self) -> None:
        with self._lock:
            if not os.path.exists(self.db_path):
                return
            try:
                with open(self.db_path, "r", encoding="utf-8") as fh:
                    raw = json.load(fh)
                decoded = _json_decode(raw)
                if isinstance(decoded, dict):
                    for tbl in self.table_keys:
                        rows = decoded.get(tbl, [])
                        if isinstance(rows, list):
                            self._data[tbl] = rows
            except Exception as exc:
                logger.warning("Could not load local DB %s (%s); starting fresh.", self.db_path, exc)

    def _save(self) -> None:
        tmp_path = f"{self.db_path}.tmp"
        with open(tmp_path, "w", encoding="utf-8") as fh:
            json.dump(_json_encode(self._data), fh, indent=2)
        os.replace(tmp_path, self.db_path)

    def _find_index(self, table_name: str, key: Dict[str, Any]) -> int:
        key_fields = self.table_keys[table_name]
        for idx, row in enumerate(self._data[table_name]):
            if all(row.get(k) == key.get(k) for k in key_fields):
                return idx
        return -1

    def get_item(self, table_name: str, key: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            idx = self._find_index(table_name, key)
            if idx == -1:
                return {}
            return {"Item": copy.deepcopy(self._data[table_name][idx])}

    def put_item(
        self,
        table_name: str,
        item: Dict[str, Any],
        condition_expression: Optional[str] = None,
        expression_attribute_names: Optional[Dict[str, str]] = None,
        expression_attribute_values: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        with self._lock:
            key_fields = self.table_keys[table_name]
            key = {k: item[k] for k in key_fields}
            idx = self._find_index(table_name, key)
            existing = self._data[table_name][idx] if idx != -1 else None

            if not _evaluate_condition(
                existing,
                condition_expression,
                expression_attribute_names,
                expression_attribute_values,
            ):
                raise _client_error(
                    "ConditionalCheckFailedException",
                    "The conditional request failed",
                    "PutItem",
                )

            stored = copy.deepcopy(item)
            if idx == -1:
                self._data[table_name].append(stored)
            else:
                self._data[table_name][idx] = stored
            self._save()
            return {}

    def delete_item(
        self,
        table_name: str,
        key: Dict[str, Any],
        condition_expression: Optional[str] = None,
        expression_attribute_names: Optional[Dict[str, str]] = None,
        expression_attribute_values: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        with self._lock:
            idx = self._find_index(table_name, key)
            existing = self._data[table_name][idx] if idx != -1 else None

            if not _evaluate_condition(
                existing,
                condition_expression,
                expression_attribute_names,
                expression_attribute_values,
            ):
                raise _client_error(
                    "ConditionalCheckFailedException",
                    "The conditional request failed",
                    "DeleteItem",
                )

            if idx != -1:
                self._data[table_name].pop(idx)
                self._save()
            return {}

    def update_item(
        self,
        table_name: str,
        key: Dict[str, Any],
        update_expression: str,
        condition_expression: Optional[str] = None,
        expression_attribute_names: Optional[Dict[str, str]] = None,
        expression_attribute_values: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        with self._lock:
            idx = self._find_index(table_name, key)
            existing = self._data[table_name][idx] if idx != -1 else None

            if not _evaluate_condition(
                existing,
                condition_expression,
                expression_attribute_names,
                expression_attribute_values,
            ):
                raise _client_error(
                    "ConditionalCheckFailedException",
                    "The conditional request failed",
                    "UpdateItem",
                )

            updated = copy.deepcopy(existing) if existing is not None else copy.deepcopy(key)
            _apply_update_expression(
                updated,
                update_expression,
                expression_attribute_names,
                expression_attribute_values,
            )
            if idx == -1:
                self._data[table_name].append(updated)
            else:
                self._data[table_name][idx] = updated
            self._save()
            return {}

    def query(
        self,
        table_name: str,
        key_condition_expression: Any,
        index_name: Optional[str] = None,
        scan_index_forward: bool = True,
    ) -> Dict[str, Any]:
        filters = _extract_key_filters(key_condition_expression)
        with self._lock:
            matched = [
                copy.deepcopy(row)
                for row in self._data[table_name]
                if all(row.get(k) == v for k, v in filters.items())
            ]

        sort_key = "appointment_date" if index_name == "GSI_TailorOrders" else "created_at"
        if any(sort_key in row for row in matched):
            matched.sort(key=lambda r: str(r.get(sort_key, "")), reverse=not scan_index_forward)
        return {"Items": matched}

    def scan(self, table_name: str) -> Dict[str, Any]:
        with self._lock:
            return {"Items": [copy.deepcopy(row) for row in self._data[table_name]]}

    def transact_write_items(self, transact_items: Iterable[Dict[str, Any]]) -> Dict[str, Any]:
        with self._lock:
            staged_puts: List[Tuple[str, Dict[str, Any]]] = []
            for entry in transact_items:
                if "Put" not in entry:
                    raise ValueError("Only Put items are supported in local transact_write_items")
                put_spec = entry["Put"]
                table_name = put_spec["TableName"]
                if table_name not in self.table_keys:
                    raise _client_error(
                        "ResourceNotFoundException",
                        f"Table {table_name} not found",
                        "TransactWriteItems",
                    )
                item = _DESERIALIZER.deserialize({"M": put_spec["Item"]})
                key_fields = self.table_keys[table_name]
                key = {k: item[k] for k in key_fields}
                idx = self._find_index(table_name, key)
                existing = self._data[table_name][idx] if idx != -1 else None

                if not _evaluate_condition(
                    existing,
                    put_spec.get("ConditionExpression"),
                    put_spec.get("ExpressionAttributeNames"),
                    put_spec.get("ExpressionAttributeValues"),
                ):
                    raise _client_error(
                        "TransactionCanceledException",
                        "Transaction cancelled due to conditional check failure",
                        "TransactWriteItems",
                    )
                staged_puts.append((table_name, item))

            for table_name, item in staged_puts:
                key_fields = self.table_keys[table_name]
                key = {k: item[k] for k in key_fields}
                idx = self._find_index(table_name, key)
                if idx == -1:
                    self._data[table_name].append(copy.deepcopy(item))
                else:
                    self._data[table_name][idx] = copy.deepcopy(item)
            self._save()
            return {}


class LocalDynamoDBTable:
    def __init__(self, storage: _LocalStorage, table_name: str) -> None:
        self._storage = storage
        self.table_name = table_name

    def get_item(self, Key: Dict[str, Any]) -> Dict[str, Any]:
        return self._storage.get_item(self.table_name, Key)

    def put_item(
        self,
        Item: Dict[str, Any],
        ConditionExpression: Optional[str] = None,
        ExpressionAttributeNames: Optional[Dict[str, str]] = None,
        ExpressionAttributeValues: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        return self._storage.put_item(
            self.table_name,
            Item,
            ConditionExpression,
            ExpressionAttributeNames,
            ExpressionAttributeValues,
        )

    def delete_item(
        self,
        Key: Dict[str, Any],
        ConditionExpression: Optional[str] = None,
        ExpressionAttributeNames: Optional[Dict[str, str]] = None,
        ExpressionAttributeValues: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        return self._storage.delete_item(
            self.table_name,
            Key,
            ConditionExpression,
            ExpressionAttributeNames,
            ExpressionAttributeValues,
        )

    def update_item(
        self,
        Key: Dict[str, Any],
        UpdateExpression: str,
        ConditionExpression: Optional[str] = None,
        ExpressionAttributeNames: Optional[Dict[str, str]] = None,
        ExpressionAttributeValues: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        return self._storage.update_item(
            self.table_name,
            Key,
            UpdateExpression,
            ConditionExpression,
            ExpressionAttributeNames,
            ExpressionAttributeValues,
        )

    def query(
        self,
        KeyConditionExpression: Any,
        IndexName: Optional[str] = None,
        ScanIndexForward: bool = True,
        **_: Any,
    ) -> Dict[str, Any]:
        return self._storage.query(
            self.table_name,
            KeyConditionExpression,
            index_name=IndexName,
            scan_index_forward=ScanIndexForward,
        )

    def scan(self, **_: Any) -> Dict[str, Any]:
        return self._storage.scan(self.table_name)


class LocalDynamoDBClient:
    def __init__(self, storage: _LocalStorage) -> None:
        self._storage = storage

    def describe_table(self, TableName: str) -> Dict[str, Any]:
        if TableName not in self._storage.table_keys:
            raise _client_error(
                "ResourceNotFoundException",
                f"Table {TableName} not found",
                "DescribeTable",
            )
        return {"Table": {"TableName": TableName, "TableStatus": "ACTIVE"}}

    def transact_write_items(self, TransactItems: Iterable[Dict[str, Any]]) -> Dict[str, Any]:
        return self._storage.transact_write_items(TransactItems)


class _LocalMeta:
    def __init__(self, client: LocalDynamoDBClient) -> None:
        self.client = client


class LocalDynamoDBResource:
    def __init__(self, db_path: str, table_keys: Dict[str, Tuple[str, ...]]) -> None:
        self._storage = _LocalStorage(db_path, table_keys)
        self.meta = _LocalMeta(LocalDynamoDBClient(self._storage))

    def Table(self, table_name: str) -> LocalDynamoDBTable:
        if table_name not in self._storage.table_keys:
            raise _client_error(
                "ResourceNotFoundException",
                f"Table {table_name} not found",
                "Table",
            )
        return LocalDynamoDBTable(self._storage, table_name)


class LocalSNSClient:
    def publish(self, TopicArn: str, Subject: str, Message: str) -> Dict[str, Any]:
        msg_id = f"LOCAL-SNS-{uuid.uuid4().hex[:8].upper()}"
        logger.info(
            "[LOCAL SNS] TopicArn=%s MessageId=%s Subject=%s\n%s",
            TopicArn,
            msg_id,
            Subject,
            Message,
        )
        return {"MessageId": msg_id}

    def get_topic_attributes(self, TopicArn: str) -> Dict[str, Any]:
        return {"Attributes": {"TopicArn": TopicArn}}
