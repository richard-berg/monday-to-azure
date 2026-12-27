import asyncio
import logging
import re
import unicodedata
from contextlib import asynccontextmanager
from typing import AsyncIterator, Iterable, TypeGuard

import httpx
from asyncio_pool import AioPool
from azure.identity.aio import DefaultAzureCredential
from inflection import camelize
from kiota_abstractions.api_error import APIError
from kiota_abstractions.base_request_configuration import RequestConfiguration
from kiota_abstractions.native_response_handler import NativeResponseHandler
from kiota_http.middleware.options import ResponseHandlerOption
from kiota_serialization_json.json_parse_node import JsonParseNode
from msgraph import GraphServiceClient
from msgraph.generated.groups.groups_request_builder import GroupsRequestBuilder
from msgraph.generated.models.group import Group
from msgraph.generated.models.invitation import Invitation
from msgraph.generated.models.open_type_extension import OpenTypeExtension
from msgraph.generated.models.reference_create import ReferenceCreate
from msgraph.generated.models.user import User
from msgraph.generated.users.users_request_builder import UsersRequestBuilder


from email_lists import EMAIL_LISTS, USERS_IN_EVERY_EMAIL_LIST, YES, EmailList
from monday_fns import MondayUser, email_key, read_json_object, valid_email, validate_roster

MSGRAPH_SCOPES = ["https://graph.microsoft.com/.default"]

SERVICE_DOMAIN = "sync.cantorinewyork.com"
SERVICE_URL = f"https://{SERVICE_DOMAIN}"

MONDAY_TO_MSGRAPH_FIELD_MAPPING = {
    "email": "mail",
    "name": "display_name",
    "voice_part": "department",
}

USER_FIELDS = {
    "id",
    "mail",
    "display_name",
    "mobile_phone",
    "department",
    "job_title",
}
USER_KEYS = {
    "id",
    "mail",
}  # we consider these 1-to-1, i.e. treat email address as the natural key
USER_FIELDS_CAN_PATCH = USER_FIELDS - USER_KEYS

EXTENSION_TYPE = ".".join(reversed(SERVICE_DOMAIN.split(".")))
EXTENSION_FIELDS = {"chorus_emails", "social_emails", "section_leader", "section_coordinator"}

MAX_CONCURRENCY = 10
MAX_USERS = 999
MIN_USERS = 10


@asynccontextmanager
async def _create_client() -> AsyncIterator[GraphServiceClient]:
    # The client needs its credential to stay open for as long as it's making requests
    async with DefaultAzureCredential() as credential:
        client = GraphServiceClient(credentials=credential, scopes=MSGRAPH_SCOPES)
        try:
            yield client
        except (httpx.HTTPError, httpx.InvalidURL):
            raise RuntimeError("AAD request failed") from None
        finally:
            # The SDK creates a separate HTTP pool per adapter and exposes no public close method.
            http_client = getattr(client.request_adapter, "_http_client", None)
            if isinstance(http_client, httpx.AsyncClient):
                await http_client.aclose()
                # AsyncGraphTransport currently inherits the no-op AsyncBaseTransport.aclose.
                wrapper = getattr(http_client, "_transport", None)
                transport = getattr(wrapper, "transport", None)
                if (
                    isinstance(transport, httpx.AsyncHTTPTransport)
                    and isinstance(wrapper, httpx.AsyncBaseTransport)
                    and type(wrapper).aclose is httpx.AsyncBaseTransport.aclose
                ):
                    await transport.aclose()


def _valid_id(value: object) -> TypeGuard[str]:
    # IDs are also interpolated into Graph collection paths and directory references.
    return isinstance(value, str) and re.fullmatch(r"[^\W_][\w.-]*", value) is not None


async def _get_pages(builder, collection: str, query_parameters=None) -> list[dict]:
    """Read every page, keeping opaque continuations on the original Graph collection."""
    rows: list[dict] = []
    seen_links = set()
    prefix = f"https://graph.microsoft.com/v1.0/{collection}?"
    count = None
    while True:
        # The SDK's normal decoder can accept HTTP 206 and coerce invalid collections to [].
        config = RequestConfiguration(
            query_parameters=query_parameters, options=[ResponseHandlerOption(NativeResponseHandler())]
        )
        try:
            response = await builder.get(request_configuration=config)
        except (ValueError, APIError):
            raise RuntimeError("Failed to query AAD") from None
        if response is None or response.status_code != 200:
            raise RuntimeError("Incomplete response from AAD")
        page = read_json_object(response)
        if (
            "error" in page
            or "errors" in page
            or "@odata.deltaLink" in page
            or not isinstance(page.get("value"), list)
            or any(not isinstance(row, dict) or "@removed" in row or "error" in row for row in page["value"])
        ):
            raise RuntimeError("Invalid collection from AAD")
        if "@odata.count" in page:
            total = page["@odata.count"]
            if type(total) is not int or total < 0 or (count is not None and total != count):
                raise RuntimeError("Invalid collection count from AAD")
            count = total
        rows.extend(page["value"])
        if "@odata.nextLink" not in page:
            if count is not None and count != len(rows):
                raise RuntimeError("Incomplete collection from AAD")
            return rows

        link = page["@odata.nextLink"]
        if (
            not isinstance(link, str)
            or not link.startswith(prefix)
            or not re.search(r"^[^=&]+=[^&]+(?:&[^=&]+=[^&]+)*$", link[len(prefix):])
            or re.search(r"%(?![0-9a-fA-F]{2})", link)
            or not link.isprintable()
            or any(c.isspace() for c in link)
            or "#" in link
            or link in seen_links
        ):
            raise RuntimeError("Invalid or repeated next link from AAD")
        seen_links.add(link)
        builder = builder.with_url(link)
        query_parameters = None


def _directory_ids(entries: Iterable[tuple[str | None, str | None]]) -> dict[str, str]:
    """Both email and directory ID must uniquely identify the same account."""
    by_email: dict[str, tuple[str, str]] = {}
    seen_ids = set()
    for email, user_id in entries:
        if not _valid_id(user_id):
            raise RuntimeError("Missing or invalid directory ID")
        if user_id.casefold() in seen_ids:
            raise RuntimeError("Conflicting directory identities")
        seen_ids.add(user_id.casefold())
        if email is None:
            continue  # Directory objects with null mail are not email identities.
        if not valid_email(email):
            raise RuntimeError("Missing or invalid directory email")
        if email_key(email) in by_email:
            raise RuntimeError("Conflicting directory identities")
        by_email[email_key(email)] = (email, user_id)
    return dict(by_email.values())


def _validate_directory_user(row: dict, fields: set[str]) -> None:
    # A missing selected name would otherwise look like a requested rename.
    name = row.get("displayName")
    if "display_name" in fields and (
        not isinstance(name, str)
        or not name.strip()
        or any(not c.isprintable() and unicodedata.category(c) != "Zs" for c in name)
    ):
        raise RuntimeError("Missing display name in AAD user")
    if (
        "mail" not in row
        or not _valid_id(row.get("id"))
        or row.get("@odata.type", "#microsoft.graph.user") != "#microsoft.graph.user"
        or any(
            row.get(k) is not None and not isinstance(row[k], str)
            for k in ("mail", "displayName", "mobilePhone", "department", "jobTitle")
        )
    ):
        raise RuntimeError("Invalid directory user in AAD")
    extensions = row.get("extensions", [])
    if not isinstance(extensions, list) or "extensions@odata.nextLink" in row:
        raise RuntimeError("Incomplete user extensions in AAD")
    seen_extensions = set()
    for extension in extensions:
        if not isinstance(extension, dict) or not _valid_id(extension.get("id")):
            raise RuntimeError("Invalid user extension in AAD")
        if extension["id"] in seen_extensions:
            raise RuntimeError("Repeated user extension in AAD")
        seen_extensions.add(extension["id"])


async def _get_aad_users(client: GraphServiceClient, fields: set[str]) -> list[User]:
    query = UsersRequestBuilder.UsersRequestBuilderGetQueryParameters(
        select=[camelize(f, False) for f in fields], expand=["extensions"], top=MAX_USERS
    )
    rows = await _get_pages(client.users, "users", query)
    if len(rows) < MIN_USERS:
        raise RuntimeError("Failed to query users from AAD")
    users = []
    for row in rows:
        _validate_directory_user(row, fields)
        try:
            users.append(JsonParseNode(row).get_object_value(User))
        except (ValueError, TypeError, KeyError, AttributeError):
            raise RuntimeError("Invalid directory user in AAD") from None
    logging.info(f"Found {len(users)} users in AAD")
    return users


async def _list_groups(client: GraphServiceClient, query) -> list[Group]:
    records = await _get_pages(client.groups, "groups", query)
    groups = []
    seen = set()
    for row in records:
        group_id, mail = row.get("id"), row.get("mail")
        if not _valid_id(group_id):
            raise RuntimeError("Missing or invalid group ID in AAD")
        if group_id.casefold() in seen:
            raise RuntimeError("Repeated group ID in AAD")
        seen.add(group_id.casefold())
        # Security groups without mail aren't candidates for an email list.
        # An omitted flag alone is no reason to ignore an incomplete record.
        if row.get("mailEnabled") is False:
            continue
        if row.get("mailEnabled", True) is not True:
            raise RuntimeError("Invalid group mail status in AAD")
        if not valid_email(mail):
            raise RuntimeError("Missing or invalid group email in AAD")
        if (
            row.get("@odata.type", "#microsoft.graph.group") != "#microsoft.graph.group"
            or (row.get("displayName") is not None and not isinstance(row["displayName"], str))
        ):
            raise RuntimeError("Invalid group in AAD")
        groups.append(Group(id=group_id, mail=mail, display_name=row.get("displayName")))
    return groups


async def _get_aad_groups(client: GraphServiceClient) -> list[Group]:
    query = GroupsRequestBuilder.GroupsRequestBuilderGetQueryParameters(
        select=["id", "displayName", "mail", "mailEnabled"]
    )
    groups = await _list_groups(client, query)
    if not groups:
        raise RuntimeError("Failed to query groups from AAD")
    logging.info(f"Found {len(groups)} groups in AAD")
    return groups


async def _get_aad_group_members(client: GraphServiceClient, group: Group) -> list[User]:
    builder = client.groups.by_group_id(group.id).members
    records = await _get_pages(builder, f"groups/{group.id}/members")
    members = []
    seen = set()
    for row in records:
        if not _valid_id(row.get("id")) or row["id"].casefold() in seen:
            raise RuntimeError("Invalid or repeated member ID in AAD")
        seen.add(row["id"].casefold())
        if (
            row.get("@odata.type", "#microsoft.graph.user") != "#microsoft.graph.user"
            or (row.get("mail") is not None and not valid_email(row["mail"]))
            or (row.get("displayName") is not None and not isinstance(row["displayName"], str))
        ):
            raise RuntimeError("Invalid member in AAD")
        members.append(User(id=row["id"], mail=row.get("mail"), display_name=row.get("displayName")))
    logging.info("Found %d members in AAD group", len(members))
    return members


async def get_group_member_names(email_prefix: str) -> list[str]:
    async with _create_client() as client:
        query = GroupsRequestBuilder.GroupsRequestBuilderGetQueryParameters(
            select=["id", "mail", "mailEnabled"], filter=f"startsWith(mail, '{email_prefix}@')"
        )
        groups = await _list_groups(client, query)
        if len(groups) != 1 or groups[0].mail.partition("@")[0].casefold() != email_prefix.casefold():
            raise ValueError("Could not find unique group with requested email prefix")
        members = await _get_aad_group_members(client, groups[0])
        if any(not (member.display_name or "").strip() for member in members):
            raise RuntimeError("Missing member display name in AAD")
        return [u.display_name for u in members]


MembershipChange = tuple[Group, set[str], set[str]]


class _DirectorySnapshot(dict[str, str]):
    """Carry the preflight result between the two calls in the same AAD activity."""

    def __init__(self, ids: dict[str, str], roster: list[MondayUser], changes: list[MembershipChange]):
        super().__init__(ids)
        self._ids = ids
        self._roster = roster
        self._changes = changes

    def take_changes(self, roster: list[MondayUser]) -> list[MembershipChange]:
        if roster != self._roster or self != self._ids:
            raise RuntimeError("Invalid or stale directory snapshot")
        changes, self._changes = self._changes, []
        return changes


async def _plan_memberships(
    client: GraphServiceClient, roster: list[MondayUser], ids: dict[str, str], *, creating_guests: bool
) -> list[MembershipChange]:
    managed = {email_list.email_prefix for email_list in EMAIL_LISTS}
    managed_keys = {prefix.casefold() for prefix in managed}
    seen_keys = set()
    groups: dict[str, Group] = {}
    for group in await _get_aad_groups(client):
        prefix = group.mail.partition("@")[0]
        # Folding detects collisions, but only an exact match authorizes a write.
        key = prefix.casefold()
        if key in managed_keys:
            if key in seen_keys:
                raise RuntimeError("Ambiguous group in AAD")
            seen_keys.add(key)
        if prefix in managed:
            groups[prefix] = group
    if managed - groups.keys():
        raise RuntimeError("Missing managed group in AAD")

    # Never reinterpret a case-only mismatch as a new guest and a departure.
    addresses = {email_key(email): email for email in ids}
    requested = {user.email for user in roster}
    for email in requested | USERS_IN_EVERY_EMAIL_LIST:
        if addresses.setdefault(email_key(email), email) != email:
            raise RuntimeError("Conflicting directory identities")
    available = set(ids)
    if creating_guests:
        available.update(requested)

    async def plan_one(email_list: EmailList) -> MembershipChange:
        group = groups[email_list.email_prefix]
        current = set()
        for member in await _get_aad_group_members(client, group):
            if not member.mail or ids.get(member.mail) != member.id:
                raise RuntimeError("Unverified member identity in AAD")
            current.add(member.mail)
        target = {u.email for u in roster if email_list.roster_filter(u)} | USERS_IN_EVERY_EMAIL_LIST
        if target - available:
            raise RuntimeError("Missing directory identity for group membership")
        return group, target - current, current - target

    return await _run_concurrently(plan_one, EMAIL_LISTS)


def _aad_roster(roster: list[MondayUser]) -> list[MondayUser] | None:
    # A direct activity call can still contain a legacy row with no address.
    # Preserve the logged skip, but never reconcile a subset as a full roster.
    if isinstance(roster, list) and any(isinstance(u, MondayUser) and u.email == "" for u in roster):
        addressed = [u for u in roster if not isinstance(u, MondayUser) or u.email != ""]
        validate_roster(addressed)
        return None
    return validate_roster(roster)


async def upsert_aad_users(roster: list[MondayUser]) -> dict[str, str]:
    """Check every affected group before invitations, then verify all IDs before patches."""
    validated = _aad_roster(roster)
    async with _create_client() as client:
        users = await _get_aad_users(client, USER_FIELDS)
        ids = _directory_ids((user.mail, user.id) for user in users)
        if validated is None:
            logging.warning("Skipping AAD user with no email address")
            return ids

        changes = await _plan_memberships(client, validated, ids, creating_guests=True)
        by_email = {user.mail: user for user in users if user.mail}

        async def invite(user: MondayUser) -> tuple[str, str]:
            user_id = await _create_AAD_guest(client, user.email, user.name)
            return user.email, user_id

        new_users = [user for user in validated if user.email not in ids]
        if new_users:
            invited = await _run_concurrently(invite, new_users)
            # Also check collisions with directory objects that have no mail.
            ids = _directory_ids([(user.mail, user.id) for user in users] + invited)
            for email, user_id in invited:
                by_email[email] = User(id=user_id, mail=email)

        async def update(user: MondayUser) -> None:
            await _update_AAD_user_if_necessary(client, by_email[user.email], _monday_user_to_msgraph_user(user))

        await _run_concurrently(update, validated)
        return _DirectorySnapshot(ids, validated, changes)


async def _run_concurrently(fn, iterable):
    async with AioPool(size=MAX_CONCURRENCY) as pool:
        results = await pool.map(fn, iterable)
        for r in results:
            if isinstance(r, Exception):
                raise r
        return results


def _monday_user_to_msgraph_user(monday_user: MondayUser) -> User:
    extension = OpenTypeExtension(
        id=EXTENSION_TYPE,
        extension_name=EXTENSION_TYPE,
        additional_data={f: getattr(monday_user, f) for f in EXTENSION_FIELDS},
    )
    msgraph_user = User(extensions=[extension])
    for monday_field, msgraph_field in MONDAY_TO_MSGRAPH_FIELD_MAPPING.items():
        setattr(msgraph_user, msgraph_field, getattr(monday_user, monday_field))
    return msgraph_user


async def _create_AAD_guest(client: GraphServiceClient, mail: str, display_name: str) -> str:
    """Create a guest user in AAD with the given email & display name. Returns the AAD directory ID of the new User."""
    logging.info("Creating AAD guest")
    request_body = Invitation()
    request_body.invited_user_email_address = mail
    request_body.invited_user_display_name = display_name
    request_body.invite_redirect_url = SERVICE_URL
    request_body.send_invitation_message = False
    config = RequestConfiguration(options=[ResponseHandlerOption(NativeResponseHandler())])
    try:
        response = await client.invitations.post(body=request_body, request_configuration=config)
    except APIError:
        raise RuntimeError("Failed to invite AAD guest") from None
    if response is None or response.status_code not in (200, 201):
        raise RuntimeError("Failed to invite AAD guest")
    user_id = _invited_user_id(read_json_object(response), mail)
    logging.info("Created AAD guest")
    return user_id


def _invited_user_id(result: dict, mail: str) -> str:
    """An ID alone is sufficient, but any returned addresses must corroborate the request."""
    guest = result.get("invitedUser")
    if (
        "error" in result
        or "errors" in result
        or result.get("invitedUserEmailAddress", mail) != mail
        or not isinstance(guest, dict)
        or not _valid_id(guest.get("id"))
        or guest.get("mail", mail) != mail
        or guest.get("@odata.type", "#microsoft.graph.user") != "#microsoft.graph.user"
    ):
        raise RuntimeError("Invalid guest identity in AAD")
    return guest["id"]


async def _update_AAD_user_if_necessary(
    client: GraphServiceClient, aad_user: User, roster_user: User
) -> None:
    await _update_AAD_user_properties(client, aad_user, roster_user)
    await _update_AAD_user_extensions(client, aad_user, roster_user)


async def _update_AAD_user_properties(client: GraphServiceClient, aad_user: User, roster_user: User) -> None:
    request_body = User()
    need_update = False
    for field in USER_FIELDS_CAN_PATCH:
        requested_field = getattr(roster_user, field)
        aad_field = getattr(aad_user, field)
        # Don't clear fields (e.g. job_title) that happen to be missing from the roster
        if requested_field and requested_field != aad_field:
            setattr(request_body, field, requested_field)
            need_update = True

    if need_update:
        logging.info("Updating AAD user properties")
        await client.users.by_user_id(aad_user.id).patch(body=request_body)
        logging.info("Updated AAD user properties")
    else:
        logging.info("AAD user properties already in sync")


async def _update_AAD_user_extensions(client: GraphServiceClient, aad_user: User, roster_user: User) -> None:
    aad_extensions_by_id = {e.id: e for e in (aad_user.extensions or [])}
    for extension in roster_user.extensions or []:
        existing = aad_extensions_by_id.get(extension.id)
        if existing is None:
            logging.info("Adding AAD user extension")
            await client.users.by_user_id(aad_user.id).extensions.post(extension)
            logging.info("Added AAD user extension")
        elif existing.additional_data != extension.additional_data:
            logging.info("Updating AAD user extension")
            await client.users.by_user_id(aad_user.id).extensions.by_extension_id(extension.id).patch(extension)
            logging.info("Updated AAD user extension")
        else:
            logging.info("AAD user extension already in sync")


async def sync_all_group_membership(
    roster: list[MondayUser], email_to_user_id: dict[str, str] | None = None
) -> None:
    validated = _aad_roster(roster)
    async with _create_client() as client:
        if email_to_user_id is None:
            users = await _get_aad_users(client, USER_KEYS)
            ids = _directory_ids((user.mail, user.id) for user in users)
        else:
            if not isinstance(email_to_user_id, dict) or not email_to_user_id or None in email_to_user_id:
                raise RuntimeError("Invalid directory mapping")
            ids = _directory_ids(email_to_user_id.items())

        if validated is None:
            if USERS_IN_EVERY_EMAIL_LIST - ids.keys():
                logging.warning("Skipping AAD group addition because the user was not found")
            logging.warning("Skipping AAD membership sync for incomplete roster")
            return

        changes = email_to_user_id.take_changes(validated) if isinstance(email_to_user_id, _DirectorySnapshot) else []
        if not changes:
            changes = await _plan_memberships(client, validated, ids, creating_guests=False)

        async def add_group_member(group: Group, email: str) -> None:
            user_id = ids[email]
            logging.info("Adding AAD group member")
            request_body = ReferenceCreate()
            request_body.odata_id = f"https://graph.microsoft.com/v1.0/directoryObjects/{user_id}"
            await client.groups.by_group_id(group.id).members.ref.post(body=request_body)
            logging.info("Added AAD group member")

        async def remove_group_member(group: Group, email: str) -> None:
            logging.info("Removing AAD group member")
            user_id = ids[email]
            await client.groups.by_group_id(group.id).members.by_directory_object_id(user_id).ref.delete()
            logging.info("Removed AAD group member")

        async with AioPool(size=MAX_CONCURRENCY) as pool:
            writes = []
            for group, emails_to_add, emails_to_remove in changes:
                for email in emails_to_add:
                    writes.append(pool.spawn_n(add_group_member(group, email)))
                for email in emails_to_remove:
                    writes.append(pool.spawn_n(remove_group_member(group, email)))
            await asyncio.gather(*writes)


async def get_group_email_prefixes() -> list[str]:
    async with _create_client() as client:
        groups = await _get_aad_groups(client)
        return [g.mail.split("@")[0] for g in groups]


async def main():
    logging.basicConfig(level=logging.INFO)
    roster = [
        MondayUser(
            email="test@cantorinewyork.com",
            name="Test User Internal",
            voice_part="",
            chorus_emails="",
            social_emails=YES,
            section_leader="",
            section_coordinator="",
        ),
    ]
    email_to_user_id = await upsert_aad_users(roster)
    await sync_all_group_membership(roster, email_to_user_id)


if __name__ == "__main__":
    asyncio.run(main(), debug=True)
