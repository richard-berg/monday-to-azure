import json
import re
import unicodedata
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


def _domain_key(domain: str) -> bytes:
    # HTTPX uses IDNA 2008. Validate ASCII A-labels as well as Unicode input.
    key = httpx.URL(host=domain.lower()).raw_host
    for label in key.split(b"."):
        if label.startswith(b"xn--"):
            decoded = httpx.URL(host=label.decode("ascii")).host
            if httpx.URL(host=decoded).raw_host != label:
                raise UnicodeError("Invalid domain")
    return key


def valid_email(email: object) -> bool:
    if not isinstance(email, str) or not email.isprintable() or any(c.isspace() for c in email):
        return False
    local, _, domain = email.partition("@")
    if (
        not local or not domain or local.startswith(".") or local.endswith(".") or ".." in email
        or any(c in local for c in '<>()[],;:"\\')
    ):
        return False
    # Check DNS syntax on the encoded labels. Valid international names can contain
    # combining marks that are not alphanumeric on their own.
    try:
        # Punycode can hide a leading/trailing hyphen or other invalid ASCII
        # characters in a mixed Unicode label. Check the source labels too.
        normalized = unicodedata.normalize("NFKC", domain).replace("。", ".")
        for source in normalized.split("."):
            if not source or source.startswith("-") or source.endswith("-"):
                return False
            if any(c.isascii() and not c.isalnum() and c != "-" for c in source):
                return False
        encoded = _domain_key(domain)
    except (UnicodeError, httpx.InvalidURL):
        return False
    for label in encoded.split(b"."):
        if not 1 <= len(label) <= 63 or label.startswith(b"-") or label.endswith(b"-"):
            return False
        if not label.replace(b"-", b"").isalnum():
            return False
    domain_size = len(encoded)
    local_size = len(local.encode("utf-8"))
    return local_size <= 64 and local_size + 1 + domain_size <= 254


def email_key(email: str) -> str:
    """Compare validated identities without changing the source address used for writes."""
    local, _, domain = email.partition("@")
    return local.casefold() + "@" + _domain_key(domain).decode("ascii")


def _valid_roster_email(email: str) -> bool:
    # Gaggle interpolates roster addresses into URL paths. Graph uses directory IDs.
    return valid_email(email) and not re.search(r"[/?#]|%[0-9a-fA-F]{2}", email)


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
            or not all(
                isinstance(value, str)
                and (value.isprintable() or (
                    key == "name" and all(c.isprintable() or unicodedata.category(c) == "Zs" for c in value)
                ))
                for key, value in vars(user).items()
            )
            or not user.name.strip()
            or not _valid_roster_email(user.email)
        ):
            raise RuntimeError("Invalid Monday roster entry")
        if unique.setdefault(email_key(user.email), user) != user:
            raise RuntimeError("Conflicting Monday roster entries")
    return list(unique.values())


def _parse_roster(body: dict) -> list[MondayUser]:
    # Empty GraphQL errors are valid. Reject errors and incremental results even
    # when the data alongside them looks like a complete board.
    if (
        body.get("errors", []) != []
        or {"error", "error_code", "error_message", "incremental"}.intersection(body)
        or body.get("hasNext", False) is not False
    ):
        raise RuntimeError("Monday roster query returned errors")
    match body:
        case {"data": {"boards": [{"items_page": {"cursor": None, "items": list(items)}}]}}:
            try:
                roster = [MondayUser.from_board_api(item) for item in items]
            except (KeyError, TypeError, ValueError):
                raise RuntimeError("Malformed Monday roster entry") from None
            return validate_roster(roster) if roster else []
    raise RuntimeError("Malformed or incomplete Monday roster response")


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
    # HTTPX treats partial content as success. Keep response details out of the error.
    if response.status_code != 200:
        raise RuntimeError(f"Monday roster request failed (HTTP {response.status_code})")
    return _parse_roster(read_json_object(response))
