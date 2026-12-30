#data_model.py

import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import BotoCoreError, ClientError
from datetime import datetime
from typing import Any, Dict, Iterable, Iterator, List, Optional, Tuple
from renglo.config_names import setting
from renglo.auth.auth_controller import AuthController
from renglo.blueprint.blueprint_controller import BlueprintController
from renglo.data.collection_index import SLOT_ATTRS, slot_attr
from renglo.data.collection_keys import collection_key, document_key


def _dynamodb_resource(config, region, dynamodb_resource=None):
    if dynamodb_resource is not None:
        return dynamodb_resource
    profile = str(setting(config, "PROFILE") or "").strip()
    if profile:
        session = boto3.session.Session(profile_name=profile)
        return session.resource("dynamodb", region_name=region)
    return boto3.resource("dynamodb", region_name=region)


class DataModel:

    def __init__(self, config=None, tid=False, ip=False, region_name=None, dynamodb_resource=None, bind_auth=True):
        self.config = config or {}

        if bind_auth:
            self.AUC = AuthController(config=self.config, tid=tid, ip=ip)
            self.BPC = BlueprintController(config=self.config, tid=tid, ip=ip)
        else:
            self.AUC = None
            self.BPC = None

        # Callers that omit region_name keep the historical us-east-1 client.
        resolved_region = region_name or "us-east-1"
        self.region = resolved_region
        self.dynamodb = _dynamodb_resource(self.config, resolved_region, dynamodb_resource)
        table_name = setting(self.config, "DATA_TABLE")
        if not table_name:
            raise ValueError("DATA_TABLE configuration is required but not found")
        self.data_table = self.dynamodb.Table(table_name)
        self.table_name = table_name

    def _keys(self, portfolio, org, ring, idx):
        return {
            "portfolio_index": collection_key(portfolio, org, ring),
            "doc_index": document_key(idx),
        }

    def post_a_b(self, portfolio, org, ring, item):
        item["portfolio_index"] = collection_key(portfolio, org, ring)
        item["doc_index"] = document_key(item["_id"])

        try:
            self.data_table.put_item(Item=item)
            return {"message": "Item created", "document": item}
        except ClientError as e:
            return {"error": e.response["Error"]["Message"]}

    def get_a_b(self, portfolio, org, ring, limit=10000, lastkey=None):
        portfolio_index = collection_key(portfolio, org, ring)
        try:
            query_params = {
                "KeyConditionExpression": Key("portfolio_index").eq(portfolio_index),
                "Limit": limit,
            }
            if lastkey:
                query_params["ExclusiveStartKey"] = {
                    "portfolio_index": portfolio_index,
                    "doc_index": document_key(lastkey),
                }
            response = self.data_table.query(**query_params)
            items = response.get("Items", [])
            endkey = response.get("LastEvaluatedKey")
            result = {"items": items}
            result["last_id"] = endkey["doc_index"] if endkey else None
            return result
        except (BotoCoreError, ClientError) as e:
            return {"error": str(e)}

    def get_a_b_batch(self, portfolio, org, ring, limit=10000, lastkey=None):
        return self.get_a_b(portfolio, org, ring, limit=limit, lastkey=lastkey)

    def get_a_b_c(self, portfolio, org, ring, idx):
        try:
            response = self.data_table.get_item(Key=self._keys(portfolio, org, ring, idx))
            item = response.get("Item")
            if item:
                return item
            return {"error": "Document not found"}
        except ClientError as e:
            return {"error": e.response["Error"]["Message"]}

    def put_a_b_c(self, portfolio, org, ring, idx, item):
        key = self._keys(portfolio, org, ring, item.get("_id") or idx)
        new_item = item.get("attributes", {})

        if not all([key["portfolio_index"], key["doc_index"], new_item]):
            return {"error": "Missing portfolio_index, doc_index, or items"}

        if callable(getattr(type(item), "patch", None)) and hasattr(item, "build_index"):
            return self._put_reindexed(key, item)

        try:
            response_1 = self.data_table.get_item(Key=key)
            if "Item" not in response_1:
                return {"error": "Item not found"}

            current_items = response_1["Item"].get("attributes", {})
            update_expression = "set "
            expression_attribute_values = {}
            expression_attribute_names = {}
            updates = []

            for name, new_value in new_item.items():
                current_value = current_items.get(name)
                if new_value != current_value:
                    updates.append(f"attributes.#key{name} = :value{name}")
                    expression_attribute_values[f":value{name}"] = new_value
                    expression_attribute_names[f"#key{name}"] = name

            if not updates:
                return {"message": "No changes detected"}

            timestamp = datetime.now().isoformat()
            updates.append("modified = :modified")
            expression_attribute_values[":modified"] = timestamp
            update_expression += ", ".join(updates)

            response_2 = self.data_table.update_item(
                Key=key,
                UpdateExpression=update_expression,
                ExpressionAttributeValues=expression_attribute_values,
                ExpressionAttributeNames=expression_attribute_names,
                ReturnValues="UPDATED_NEW",
            )
            return {"message": "Item updated", "response": str(response_2["Attributes"])}
        except ClientError as e:
            return {"error": str(e)}

    def _put_reindexed(self, key, item, attempts=5):
        """Write changed attributes and every slot key in one conditional update.

        Slot keys are rebuilt from the latest stored document. Unused slots are
        removed in the same write. If another write lands in between, the
        condition fails and the update is rebuilt.
        """
        patch = item.patch()
        try:
            for _ in range(attempts):
                current = self.data_table.get_item(Key=key, ConsistentRead=True).get("Item")
                if current is None:
                    return {"error": "Item not found"}
                stored = current.get("attributes") or {}
                merged = {**stored, **patch}
                new_keys = item.build_index(merged, current) or {}

                updates, removes, values, names = [], [], {}, {}
                for position, (name, value) in enumerate(patch.items()):
                    if name in stored and stored[name] == value:
                        continue
                    updates.append(f"attributes.#a{position} = :a{position}")
                    names[f"#a{position}"] = name
                    values[f":a{position}"] = value

                for attr in SLOT_ATTRS:
                    wanted = new_keys.get(attr)
                    present = current.get(attr)
                    names[f"#{attr}"] = attr
                    if wanted:
                        if wanted != present:
                            updates.append(f"#{attr} = :{attr}")
                            values[f":{attr}"] = wanted
                    elif present is not None:
                        removes.append(f"#{attr}")

                version = item.get("blueprint_version")
                if version and version != current.get("blueprint_version"):
                    updates.append("#blueprint_version = :blueprint_version")
                    names["#blueprint_version"] = "blueprint_version"
                    values[":blueprint_version"] = version

                item["attributes"] = merged
                for attr in SLOT_ATTRS:
                    if new_keys.get(attr):
                        item[attr] = new_keys[attr]
                    elif attr in item:
                        del item[attr]

                if not updates and not removes:
                    return {"message": "No changes detected"}

                updates.append("#modified = :modified")
                names["#modified"] = "modified"
                values[":modified"] = datetime.now().isoformat()
                expression = "SET " + ", ".join(updates)
                if removes:
                    expression += " REMOVE " + ", ".join(removes)
                if "modified" in current:
                    condition = "#modified = :seen"
                    values[":seen"] = current["modified"]
                else:
                    condition = "attribute_exists(doc_index) AND attribute_not_exists(#modified)"
                try:
                    written = self.data_table.update_item(
                        Key=key,
                        UpdateExpression=expression,
                        ConditionExpression=condition,
                        ExpressionAttributeValues=values,
                        ExpressionAttributeNames=names,
                        ReturnValues="UPDATED_NEW",
                    )
                except ClientError as e:
                    if e.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                        continue
                    raise
                return {"message": "Item updated", "response": str(written["Attributes"])}
            return {"error": "The document kept changing during the update. Try again"}
        except ClientError as e:
            return {"error": str(e)}

    def delete_a_b_c(self, portfolio, org, ring, idx):
        try:
            response = self.data_table.delete_item(Key=self._keys(portfolio, org, ring, idx))
            return {"message": "Item deleted", "response": str(response)}
        except ClientError as e:
            return {"error": str(e)}

    def get_a_b_beginswith(self, query):
        """Read one slot for keys, then load the documents.

        The query names the slot. An empty prefix reads every document that
        has a value in that slot.
        """
        slot = query.get("slot")
        if slot not in ("a", "b", "c", "d", "e"):
            return {"error": "Query needs an index slot"}
        attr = slot_attr(slot)
        portfolio_index = collection_key(query["portfolio"], query["org"], query["ring"])
        prefix = "" if query.get("value") in (None, "") else str(query.get("value"))
        try:
            condition = Key("portfolio_index").eq(portfolio_index)
            if prefix:
                condition = condition & Key(attr).begins_with(prefix)
            query_params = {
                "IndexName": attr,
                "KeyConditionExpression": condition,
                "Limit": query["limit"],
                "ScanIndexForward": query.get("sort") != "desc",
            }
            if query.get("lastkey"):
                query_params["ExclusiveStartKey"] = query["lastkey"]
            response = self.data_table.query(**query_params)
            found = response.get("Items", [])
            keys = [
                {"portfolio_index": row["portfolio_index"], "doc_index": row["doc_index"]}
                for row in found
                if row.get("portfolio_index") and row.get("doc_index")
            ]
            loaded = {
                (item.get("portfolio_index"), item.get("doc_index")): item
                for item in self.batch_get(keys)
            }
            items = []
            for row in found:
                item = loaded.get((row.get("portfolio_index"), row.get("doc_index")))
                if item:
                    items.append(item)
            return {"items": items, "lastkey": response.get("LastEvaluatedKey")}
        except (BotoCoreError, ClientError) as e:
            return {"error": str(e)}

    def get_a_b_greaterthan(self, portfolio_index, path_index):
        return {"message": "This feature is not implemented yet"}

    def get_a_b_lessthan(self, portfolio_index, path_index):
        return {"message": "This feature is not implemented yet"}

    def get_a_b_equalto(self, portfolio_index, path_index):
        return {"message": "This feature is not implemented yet"}

    def describe_table(self, logical_name="Ring data"):
        _describe_or_raise(
            self.dynamodb.meta.client,
            self.table_name,
            self.region,
            logical_name,
        )

    def scan_projected(self, fields: Iterable[str]) -> Iterator[Dict[str, Any]]:
        yield from _scan_projected(self.data_table, fields)

    def query_path_prefix_page(
        self,
        portfolio: str,
        org: str,
        ring: str,
        limit: int,
        last_evaluated_key: Optional[Dict] = None,
    ) -> Tuple[List[Dict], Optional[Dict]]:
        kwargs = {
            "KeyConditionExpression": Key("portfolio_index").eq(collection_key(portfolio, org, ring)),
            "Limit": limit,
        }
        if last_evaluated_key:
            kwargs["ExclusiveStartKey"] = last_evaluated_key
        response = self.data_table.query(**kwargs)
        return response.get("Items", []), response.get("LastEvaluatedKey")

    def delete_document(self, portfolio_index, doc_index):
        self.data_table.delete_item(
            Key={"portfolio_index": portfolio_index, "doc_index": doc_index}
        )

    def batch_get(self, keys: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        client = self.data_table.meta.client
        table_name = self.data_table.name
        found: List[Dict[str, Any]] = []
        for start in range(0, len(keys), 100):
            pending = keys[start : start + 100]
            while pending:
                response = client.batch_get_item(RequestItems={table_name: {"Keys": pending}})
                found.extend(response.get("Responses", {}).get(table_name, []))
                pending = response.get("UnprocessedKeys", {}).get(table_name, {}).get("Keys", [])
        return found


def _describe_or_raise(dynamodb_client, table_name: str, region: str, logical_name: str) -> None:
    try:
        dynamodb_client.describe_table(TableName=table_name)
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "Unknown")
        msg = exc.response.get("Error", {}).get("Message", str(exc))
        if code == "ResourceNotFoundException":
            raise RuntimeError(
                f"{logical_name} table '{table_name}' was not found in region '{region}'. "
                f"Use --region, --env, --ring-table, or --graph-table."
            ) from exc
        raise RuntimeError(
            f"Failed to describe {logical_name} table '{table_name}' in region '{region}': {code} {msg}"
        ) from exc


def _scan_projected(table, fields: Iterable[str]) -> Iterator[Dict[str, Any]]:
    names = list(fields)
    expr_attr_names = {f"#f{i}": field for i, field in enumerate(names)}
    projection_expression = ", ".join(expr_attr_names.keys())
    last_evaluated_key = None
    while True:
        kwargs: Dict[str, Any] = {
            "ProjectionExpression": projection_expression,
            "ExpressionAttributeNames": expr_attr_names,
        }
        if last_evaluated_key:
            kwargs["ExclusiveStartKey"] = last_evaluated_key
        response = table.scan(**kwargs)
        for item in response.get("Items", []):
            yield item
        last_evaluated_key = response.get("LastEvaluatedKey")
        if not last_evaluated_key:
            break
