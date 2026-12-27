import json
import re
from dataclasses import asdict, dataclass
from typing import Type

import httpx
from inflection import parameterize
from typing_extensions import Self

API_URL = "https://api.monday.com/v2"
API_VERSION = "2025-07"
DEFAULT_BOARD_ID = 18414062540


def _unique_keys(pairs: list[tuple[str, object]]) -> dict:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Duplicate JSON key")
    return result


def _invalid_number(value: str) -> None:
    raise ValueError("Invalid JSON number")


def read_json_object(response: httpx.Response) -> dict:
    """Decode a complete JSON document without silently overwriting duplicate keys."""
    if "content-range" in response.headers:
        raise RuntimeError("Partial API response")
    try:
        body = json.loads(
            response.content.decode("utf-8"), object_pairs_hook=_unique_keys, parse_constant=_invalid_number
        )
    except (ValueError, RecursionError):
        raise RuntimeError("Invalid API response") from None
    if not isinstance(body, dict):
        raise RuntimeError("Invalid API response")
    return body


def _valid_domain_label(label: str) -> bool:
    if not label or label.startswith("-") or label.endswith("-") or not label.replace("-", "").isalnum():
        return False
    # DNS limits each label to 63 octets in its ASCII representation.
    try:
        return len(label.encode("idna")) <= 63
    except UnicodeError:
        return False


def valid_email(email: object) -> bool:
    # These addresses also become path components in membership requests.
    if not isinstance(email, str) or not email.isprintable() or any(c.isspace() for c in email):
        return False
    local, _, domain = email.partition("@")
    return (
        bool(local and domain)
        and not local.startswith(".")
        and not local.endswith(".")
        and ".." not in email
        and not any(c in local for c in '<>()[],;:"\\/?#')
        and all(_valid_domain_label(label) for label in domain.split("."))
    )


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
    def from_board_api(cls: Type[Self], board_item: dict) -> Self:
        values = {"name": board_item["name"]}
        columns = board_item["column_values"]
        if not isinstance(columns, list):
            raise ValueError("Invalid columns")
        for column_value in columns:
            title = column_value["column"]["title"]
            text = column_value["text"]
            if not isinstance(title, str) or not title.strip() or (text is not None and not isinstance(text, str)):
                raise ValueError("Invalid column")
            field = parameterize(title, "_")
            if field in cls.__dataclass_fields__:
                if field in values:
                    raise ValueError("Duplicate roster column")
                values[field] = text
        return cls(**values)

    def to_dict(self: Self) -> dict[str, str]:
        return asdict(self)

    @staticmethod
    def from_json(s: str) -> "MondayUser":
        values = json.loads(s)
        return MondayUser(**values)

    @staticmethod
    def to_json(obj: "MondayUser") -> str:
        return json.dumps(obj.to_dict())


def validate_roster(roster: list[MondayUser]) -> list[MondayUser]:
    """Preserve original addresses and order. Only exact repetitions are safe to merge."""
    if not isinstance(roster, list) or not roster:
        raise RuntimeError("Missing or empty Monday roster")
    unique: dict[str, MondayUser] = {}
    for user in roster:
        if (
            not isinstance(user, MondayUser)
            or not all(isinstance(value, str) and value.isprintable() for value in vars(user).values())
            or not user.name.strip()
            or not valid_email(user.email)
        ):
            raise RuntimeError("Invalid Monday roster entry")
        if unique.setdefault(user.email.strip().casefold(), user) != user:
            raise RuntimeError("Conflicting Monday roster entries")
    return list(unique.values())


def _parse_roster(body: dict) -> list[MondayUser]:
    failure_keys = {"errors", "error", "error_code", "error_message", "incremental"}
    if failure_keys.intersection(body) or body.get("hasNext", False) is not False:
        raise RuntimeError("Monday roster query returned errors")
    try:
        boards = body["data"]["boards"]
        if not isinstance(boards, list) or len(boards) != 1:
            raise ValueError("Expected one board")
        page = boards[0]["items_page"]
        if page["cursor"] is not None or not isinstance(page["items"], list):
            raise ValueError("Incomplete page")
        roster = [MondayUser.from_board_api(item) for item in page["items"]]
    except (KeyError, TypeError, ValueError):
        raise RuntimeError("Monday returned an incomplete roster") from None
    return validate_roster(roster)


async def get_monday_roster(api_key: str, webhook_event: dict) -> list[MondayUser]:
    query = """
    query RosterDump($boardId: ID!) {
        boards(ids: [$boardId]) {
            columns {
              title
            }
            items_page(limit:500) {
                cursor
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
    if not isinstance(webhook_event, dict):
        raise RuntimeError("Invalid Monday board identifier")
    board_id = webhook_event.get("boardId", DEFAULT_BOARD_ID)
    if not isinstance(board_id, (str, int)) or not re.fullmatch(r"[1-9][0-9]*", str(board_id)):
        raise RuntimeError("Invalid Monday board identifier")
    headers = {"Authorization": api_key, "API-Version": API_VERSION}
    outer_json = {"query": query, "variables": {"boardId": board_id}}
    try:
        async with httpx.AsyncClient() as client:
            response = await client.post(url=API_URL, json=outer_json, headers=headers)
    except httpx.HTTPError:
        raise RuntimeError("Monday roster request failed") from None
    if response.status_code != 200:
        raise RuntimeError(f"Monday roster request failed (HTTP {response.status_code})")
    return _parse_roster(read_json_object(response))
