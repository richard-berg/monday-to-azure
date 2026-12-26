from dataclasses import asdict, dataclass
import json
from typing import Type
from typing_extensions import Self
from inflection import parameterize

import httpx

API_URL = "https://api.monday.com/v2"
API_VERSION = "2025-07"
DEFAULT_BOARD_ID = 18414062540


@dataclass(frozen=True)
class MondayUser:
    name: str
    email: str
    voice_part: str
    chorus_emails: str
    social_emails: str
    section_leader: str
    section_coordinator: str

    @classmethod
    def from_board_api(cls: Type[Self], board_item: dict[str, object]) -> Self:
        values = {"name": board_item["name"]}
        for column_value in board_item["column_values"]:  # type: ignore
            field = parameterize(column_value["column"]["title"], "_")
            if field in cls.__dataclass_fields__:
                values[field] = column_value["text"]
        return cls(**values)  # type: ignore

    def to_dict(self: Self) -> dict[str, str]:
        return asdict(self)

    @staticmethod
    def from_json(s: str) -> "MondayUser":
        values = json.loads(s)
        return MondayUser(**values)

    @staticmethod
    def to_json(obj: "MondayUser") -> str:
        return json.dumps(obj.to_dict())


async def get_monday_roster(api_key: str, webhook_event: dict) -> list[MondayUser]:
    query = """
    query RosterDump($boardId: ID!) {
        boards(ids: [$boardId]) {
            columns {
              title
            }
            items_page(limit:500) {
                items {
                    name
                    column_values {
                        column {
                            title
                        }
                        text
                    }
                }
            }
        }
    }
    """
    headers = {"Authorization": api_key, "API-Version": API_VERSION}
    vars = {"boardId": webhook_event.get("boardId", DEFAULT_BOARD_ID)}
    outer_json = {"query": query, "variables": vars}
    async with httpx.AsyncClient() as client:
        response = await client.post(url=API_URL, json=outer_json, headers=headers)
    # HTTPX accepts 206 Partial Content and can include private response metadata in status errors.
    if not response.is_success or response.status_code == 206:
        raise RuntimeError(f"Monday roster request failed (HTTP {response.status_code})")

    # GraphQL can return partial data alongside errors. Only accept the single requested board.
    match response.json():
        case {"errors": errors} if errors:
            raise RuntimeError("Monday roster query returned GraphQL errors")
        case {"data": {"boards": [{"items_page": {"items": items}}]}}:
            if isinstance(items, list) and all(isinstance(item, dict) for item in items):
                return [MondayUser.from_board_api(item) for item in items]
    raise RuntimeError("Malformed Monday roster response")
