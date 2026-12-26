"""Manages the Monday.com webhooks that trigger a sync as soon as the roster is edited.

Each season's roster board needs its own: webhooks copied along with a duplicated board don't
appear to work.  Monday doesn't reveal the URL that an existing webhook calls.

    python setup_webhooks.py list
    python setup_webhooks.py create [--limit N]
    python setup_webhooks.py delete ID [ID ...]

Needs an Azure identity that can read the Monday API key from Key Vault, e.g. via `az login`.
"""

import argparse
import asyncio
import json
from typing import Any

import httpx
from azure.identity.aio import DefaultAzureCredential
from azure.keyvault.secrets.aio import SecretClient
from inflection import parameterize

from monday_fns import API_URL, API_VERSION, DEFAULT_BOARD_ID, MondayUser

AZURE_VAULT_URL = "https://cantorivault.vault.azure.net/"
MONDAY_SECRET_NAME = "monday-api-key"
WEBHOOK_URL = "https://monday-sync-flex.azurewebsites.net/api/monday-webhook"

ITEM_EVENTS = ["create_item", "item_deleted", "change_name"]
COLUMN_EVENT = "change_specific_column_value"
SYNCED_COLUMNS = set(MondayUser.__dataclass_fields__) - {"name"}


async def get_api_key() -> str:
    async with DefaultAzureCredential() as credential:
        async with SecretClient(vault_url=AZURE_VAULT_URL, credential=credential) as secret_client:
            secret = await secret_client.get_secret(MONDAY_SECRET_NAME)
            assert secret.value
            return secret.value


async def _query(api_key: str, query: str, **variables: Any) -> dict[str, Any]:
    headers = {"Authorization": api_key, "API-Version": API_VERSION}
    async with httpx.AsyncClient(timeout=60) as client:
        response = await client.post(API_URL, json={"query": query, "variables": variables}, headers=headers)
    result = response.json()
    if response.is_error or result.get("errors"):
        raise RuntimeError(f"Monday.com said: {result}")
    return result["data"]


async def list_webhooks(api_key: str, board_id: int) -> list[dict[str, Any]]:
    query = "query ($board: ID!) { webhooks(board_id: $board) { id event config } }"
    return (await _query(api_key, query, board=str(board_id)))["webhooks"]


def _validate_limit(limit: int | None) -> None:
    if limit is not None and limit < 0:
        raise ValueError("--limit must be non-negative")


async def create_webhooks(api_key: str, board_id: int, url: str, limit: int | None = None) -> list[str]:
    """Creates a webhook for everything we sync. Monday checks that the URL responds before accepting each one."""
    _validate_limit(limit)
    query = "query ($boards: [ID!]) { boards(ids: $boards) { columns { id title } } }"
    columns = (await _query(api_key, query, boards=[str(board_id)]))["boards"][0]["columns"]
    column_ids: dict[str, str] = {}
    for column in columns:
        field = parameterize(column["title"], "_")
        if field not in SYNCED_COLUMNS:
            continue
        if field in column_ids and column_ids[field] != column["id"]:
            raise RuntimeError(f"Board {board_id} has ambiguous columns for {field}")
        column_ids[field] = column["id"]

    missing = SYNCED_COLUMNS - set(column_ids)
    if missing:
        raise RuntimeError(f"Board {board_id} lacks columns: {sorted(missing)}")

    wanted: list[tuple[str, dict[str, str] | None]] = [(event, None) for event in ITEM_EVENTS]
    wanted += [(COLUMN_EVENT, {"columnId": column_ids[c]}) for c in sorted(SYNCED_COLUMNS)]

    mutation = """
    mutation ($board: ID!, $url: String!, $event: WebhookEventType!, $config: JSON) {
        create_webhook(board_id: $board, url: $url, event: $event, config: $config) { id }
    }
    """
    created = []
    for event, config in wanted[:limit]:
        config_json = json.dumps(config) if config else None
        data = await _query(
            api_key, mutation, board=str(board_id), url=url, event=event, config=config_json
        )
        created.append(data["create_webhook"]["id"])
        print(f"Created {created[-1]}: {event} {config or ''}")
    return created


async def delete_webhooks(api_key: str, ids: list[str]) -> None:
    failed = []
    for id in ids:
        data = await _query(api_key, "mutation ($id: ID!) { delete_webhook(id: $id) { id } }", id=id)
        if data["delete_webhook"]:
            print(f"Deleted {id}")
        else:  # Monday doesn't call this an error
            failed.append(id)
    if failed:
        raise RuntimeError(
            f"Monday.com did not delete {', '.join(failed)}. Webhooks that weren't created by this script "
            "may need to be removed on Monday.com itself, from the board's integrations."
        )


async def main() -> None:
    parser = argparse.ArgumentParser(description="Manage the roster board's Monday.com webhooks")
    parser.add_argument("--board", type=int, default=DEFAULT_BOARD_ID)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("list")
    create = commands.add_parser("create")
    create.add_argument("--url", default=WEBHOOK_URL)
    create.add_argument("--limit", type=int, help="only create the first N (N must be non-negative)")
    commands.add_parser("delete").add_argument("ids", nargs="+")
    args = parser.parse_args()

    if args.command == "create":
        try:
            _validate_limit(args.limit)
        except ValueError as exc:
            create.error(str(exc))

    api_key = await get_api_key()
    if args.command == "list":
        for webhook in await list_webhooks(api_key, args.board):
            print(webhook["id"], webhook["event"], webhook["config"])
    elif args.command == "create":
        await create_webhooks(api_key, args.board, args.url, args.limit)
    elif args.command == "delete":
        await delete_webhooks(api_key, args.ids)


if __name__ == "__main__":
    asyncio.run(main())
