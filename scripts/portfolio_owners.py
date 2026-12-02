#!/usr/bin/env python3
"""Find portfolios with no owner, and assign one.

The AWS profile is the authorization. Detect reads the entity and rel
tables. Assign writes the user:portfolio and portfolio:user rows. A profile
that cannot write those tables is denied by AWS. This script has no
allow list of its own.

Usage:
  portfolio_owners.py --profile NAME --env ENV detect
  portfolio_owners.py --profile NAME --env ENV assign --portfolio ID --user ID

--user may be the user id, or an email. An email is resolved by reading
the user partition. Tables are {env}_entities and {env}_rel.
"""

from __future__ import annotations

import argparse
import sys

import boto3
from botocore.exceptions import ClientError, ProfileNotFound

PORTFOLIO_INDEX = "irn:entity:portfolio:*"
USER_INDEX = "irn:entity:user:*"
FORWARD_PREFIX = "irn:rel:user:portfolio:"
REVERSE_PREFIX = "irn:rel:portfolio:user:"


def key_ok(value):
    """Reject an id that would move a rel partition boundary."""
    text = str(value or "")
    if not text or text.strip() != text:
        return False
    return not any(char in text for char in (":", "/", "*"))


def is_deleted(document):
    status = document.get("status") if isinstance(document, dict) else None
    if status is None:
        return False
    return str(status).strip().lower() == "deleted"


def owner_sides(rel_items):
    """Map portfolio id to user ids already stored on each ownership side.

    The forward side is the access check. The reverse side lists owners.
    """
    forward = {}
    reverse = {}
    for item in rel_items or []:
        index = str((item or {}).get("index") or "")
        rel = str((item or {}).get("rel") or "")
        if index.startswith(FORWARD_PREFIX) and index.endswith(":*"):
            user_id = index[len(FORWARD_PREFIX):-2]
            if key_ok(user_id) and key_ok(rel):
                forward.setdefault(rel, set()).add(user_id)
        elif index.startswith(REVERSE_PREFIX) and index.endswith(":*"):
            portfolio_id = index[len(REVERSE_PREFIX):-2]
            if key_ok(portfolio_id) and key_ok(rel):
                reverse.setdefault(portfolio_id, set()).add(rel)
    return forward, reverse


def portfolios_without_owner(portfolios, forward):
    """Active portfolios whose user:portfolio row is missing."""
    missing = []
    for portfolio in portfolios or []:
        if not isinstance(portfolio, dict) or is_deleted(portfolio):
            continue
        portfolio_id = portfolio.get("_id")
        if key_ok(portfolio_id) and forward.get(portfolio_id):
            continue
        missing.append(portfolio)
    return missing


def ownership_keys(user_id, portfolio_id):
    return (
        (FORWARD_PREFIX + user_id + ":*", portfolio_id),
        (REVERSE_PREFIX + portfolio_id + ":*", user_id),
    )


def _session(profile, region):
    try:
        session = boto3.Session(profile_name=profile, region_name=region)
    except ProfileNotFound as exc:
        raise SystemExit("AWS profile was not found: " + profile) from exc
    resolved = session.region_name or "us-east-1"
    if session.region_name is None:
        session = boto3.Session(profile_name=profile, region_name=resolved)
    return session, resolved


def _tables(session, environment):
    if not key_ok(environment):
        raise SystemExit("Environment name cannot contain ':', '/', or '*'.")
    dynamodb = session.resource("dynamodb")
    return (
        dynamodb.Table(environment + "_entities"),
        dynamodb.Table(environment + "_rel"),
    )


def _query_all(table, index_value):
    items = []
    start = None
    previous = None
    while True:
        params = {"KeyConditionExpression": boto3.dynamodb.conditions.Key("index").eq(index_value)}
        if start:
            params["ExclusiveStartKey"] = start
        try:
            response = table.query(**params)
        except ClientError as exc:
            _aws_exit(exc, "read")
        items.extend(response.get("Items") or [])
        start = response.get("LastEvaluatedKey")
        if not start or start == previous:
            break
        previous = start
    return items


def _scan_ownership(table):
    items = []
    start = None
    previous = None
    names = {"#index": "index"}
    values = {":forward": FORWARD_PREFIX, ":reverse": REVERSE_PREFIX}
    filt = "begins_with(#index, :forward) OR begins_with(#index, :reverse)"
    while True:
        params = {
            "FilterExpression": filt,
            "ExpressionAttributeNames": names,
            "ExpressionAttributeValues": values,
        }
        if start:
            params["ExclusiveStartKey"] = start
        try:
            response = table.scan(**params)
        except ClientError as exc:
            _aws_exit(exc, "read")
        items.extend(response.get("Items") or [])
        start = response.get("LastEvaluatedKey")
        if not start or start == previous:
            break
        previous = start
    return items


def _aws_exit(exc, action):
    error = exc.response.get("Error", {})
    code = error.get("Code") or "Error"
    message = error.get("Message") or str(exc)
    raise SystemExit(
        "AWS denied the "
        + action
        + " ("
        + code
        + "). The profile needs access to the entity and rel tables. "
        + message
    )


def _put_exclusive(table, index, rel):
    try:
        table.put_item(
            Item={"index": index, "rel": rel},
            ConditionExpression="attribute_not_exists(#idx) AND attribute_not_exists(#rel)",
            ExpressionAttributeNames={"#idx": "index", "#rel": "rel"},
        )
        return "created"
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code == "ConditionalCheckFailedException":
            return "exists"
        _aws_exit(exc, "write")


def _get_item(table, index, entity_id):
    try:
        response = table.get_item(Key={"index": index, "_id": entity_id})
    except ClientError as exc:
        _aws_exit(exc, "read")
    return response.get("Item")


def _resolve_user(entity_table, user_arg):
    text = str(user_arg or "")
    if "@" in text:
        wanted = text.strip().lower()
        matches = []
        for user in _query_all(entity_table, USER_INDEX):
            email = str(user.get("email") or "").strip().lower()
            if email == wanted and key_ok(user.get("_id")):
                matches.append(user)
        if not matches:
            raise SystemExit("No user has email " + text.strip() + ".")
        if len(matches) > 1:
            ids = ", ".join(user["_id"] for user in matches)
            raise SystemExit("More than one user has that email: " + ids)
        return matches[0]
    if not key_ok(text):
        raise SystemExit("User id cannot contain ':', '/', '*', or surrounding spaces.")
    user = _get_item(entity_table, USER_INDEX, text)
    if not user:
        raise SystemExit("User " + text + " was not found.")
    return user


def _header(profile, environment, region):
    print("profile: " + profile)
    print("environment: " + environment)
    print("entities: " + environment + "_entities")
    print("rels: " + environment + "_rel")
    print("region: " + region)


def detect(entity_table, rel_table):
    portfolios = _query_all(entity_table, PORTFOLIO_INDEX)
    forward, reverse = owner_sides(_scan_ownership(rel_table))
    missing = portfolios_without_owner(portfolios, forward)
    owned = 0
    deleted = 0
    for portfolio in portfolios:
        if is_deleted(portfolio):
            deleted += 1
            continue
        portfolio_id = portfolio.get("_id")
        if key_ok(portfolio_id) and forward.get(portfolio_id):
            owned += 1
    print("portfolios with an owner: " + str(owned))
    print("deleted portfolios skipped: " + str(deleted))
    print("portfolios without an owner: " + str(len(missing)))
    if not missing:
        return
    print()
    print(f"{'portfolio_id':<16} {'status':<10} {'label':<16} name")
    for portfolio in missing:
        portfolio_id = str(portfolio.get("_id") or "")
        status = str(portfolio.get("status") or "active")
        label = str(portfolio.get("owner_id") or "").strip() or "-"
        name = str(portfolio.get("name") or "")
        print(f"{portfolio_id:<16} {status:<10} {label:<16} {name}")
        if not key_ok(portfolio_id):
            print("  id cannot be used as an ownership key")
            continue
        dangling = reverse.get(portfolio_id) or set()
        if dangling:
            print("  reverse row only, gate still denies: " + ", ".join(sorted(dangling)))


def assign(entity_table, rel_table, portfolio_id, user_arg, dry_run):
    if not key_ok(portfolio_id):
        raise SystemExit("Portfolio id cannot contain ':', '/', '*', or surrounding spaces.")
    portfolio = _get_item(entity_table, PORTFOLIO_INDEX, portfolio_id)
    if not portfolio:
        raise SystemExit("Portfolio " + portfolio_id + " was not found.")
    if is_deleted(portfolio):
        raise SystemExit("Portfolio " + portfolio_id + " is deleted.")
    user = _resolve_user(entity_table, user_arg)
    user_id = user["_id"]
    forward, reverse = ownership_keys(user_id, portfolio_id)
    print("user: " + user_id + " " + str(user.get("email") or user.get("name") or ""))
    print("portfolio: " + portfolio_id + " " + str(portfolio.get("name") or ""))
    print("write " + forward[0] + " / " + forward[1])
    print("write " + reverse[0] + " / " + reverse[1])
    if dry_run:
        print("dry run, no rows written")
        return
    forward_result = _put_exclusive(rel_table, *forward)
    try:
        reverse_result = _put_exclusive(rel_table, *reverse)
    except SystemExit:
        if forward_result == "created":
            try:
                rel_table.delete_item(Key={"index": forward[0], "rel": forward[1]})
            except ClientError as exc:
                _aws_exit(exc, "write")
        raise
    print("user:portfolio " + forward_result)
    print("portfolio:user " + reverse_result)


def main(argv=None):
    parser = argparse.ArgumentParser(
        description=(
            "Find portfolios with no owner, and assign one. "
            "The AWS profile is the authorization: detect reads the tables, "
            "and assign writes them. AWS denies a profile that cannot write."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "examples:\n"
            "  portfolio_owners.py --profile NAME --env ENV detect\n"
            "  portfolio_owners.py --profile NAME --env ENV assign "
            "--portfolio ID --user ID\n"
            "\n"
            "Tables are {env}_entities and {env}_rel. "
            "--user may be a user id or an email."
        ),
    )
    parser.add_argument("--profile", "--aws-profile", required=True, dest="profile")
    parser.add_argument("--env", "--environment", required=True, dest="environment")
    parser.add_argument("--region", default=None)
    commands = parser.add_subparsers(dest="command", required=True)

    commands.add_parser("detect", help="List portfolios with no user:portfolio row")

    assign_parser = commands.add_parser("assign", help="Write both ownership rows")
    assign_parser.add_argument("--portfolio", required=True)
    assign_parser.add_argument("--user", required=True, help="User id, or an email address")
    assign_parser.add_argument("--dry-run", action="store_true")

    args = parser.parse_args(argv)
    session, region = _session(args.profile, args.region)
    entity_table, rel_table = _tables(session, args.environment)
    _header(args.profile, args.environment, region)
    if args.command == "detect":
        detect(entity_table, rel_table)
        return 0
    assign(
        entity_table,
        rel_table,
        args.portfolio,
        args.user,
        args.dry_run,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
