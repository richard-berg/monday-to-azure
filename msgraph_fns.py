import asyncio
import logging
from contextlib import asynccontextmanager
from typing import AsyncIterator, Iterable

from asyncio_pool import AioPool
from azure.identity.aio import DefaultAzureCredential
from inflection import camelize
from kiota_abstractions.base_request_configuration import RequestConfiguration
from kiota_abstractions.native_response_handler import NativeResponseHandler
from kiota_http.middleware.options import ResponseHandlerOption
from msgraph import GraphServiceClient
from msgraph.generated.groups.groups_request_builder import GroupsRequestBuilder
from msgraph.generated.models.group import Group
from msgraph.generated.models.invitation import Invitation
from msgraph.generated.models.open_type_extension import OpenTypeExtension
from msgraph.generated.models.reference_create import ReferenceCreate
from msgraph.generated.models.user import User
from msgraph.generated.users.users_request_builder import UsersRequestBuilder


from email_lists import EMAIL_LISTS, USERS_IN_EVERY_EMAIL_LIST, YES, EmailList
from monday_fns import MondayUser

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
        yield GraphServiceClient(credentials=credential, scopes=MSGRAPH_SCOPES)


async def _get_aad_users(client: GraphServiceClient, fields) -> list[User]:
    request_configuration = UsersRequestBuilder.UsersRequestBuilderGetRequestConfiguration(
        query_parameters=UsersRequestBuilder.UsersRequestBuilderGetQueryParameters(
            select=[camelize(f, False) for f in fields],
            expand=["extensions"],
            top=MAX_USERS,
        )
    )
    aad_users = []

    results = await client.users.get(request_configuration=request_configuration)
    if results and results.value:
        aad_users.extend(results.value)

    while results is not None and results.odata_next_link is not None:
        results = await client.users.with_url(results.odata_next_link).get()
        if results and results.value:
            aad_users.extend(results.value)

    num_users = len(aad_users)
    logging.info(f"Found {num_users} users in AAD")
    if num_users >= MIN_USERS:
        return aad_users
    else:
        raise RuntimeError("Failed to query users from AAD")


def _directory_ids(entries: Iterable[tuple[str | None, str | None]]) -> dict[str, str]:
    """Require a one-to-one directory mapping before planning writes by email."""
    by_email = {}
    by_id = {}
    for email, user_id in entries:
        if not email:
            continue  # Directory objects without mail cannot be reconciled by email.
        if not user_id or not user_id.strip() or user_id != user_id.strip():
            raise RuntimeError("Missing or invalid directory ID")
        pair = (email, user_id)
        if (
            by_email.setdefault(email.casefold(), pair) != pair
            or by_id.setdefault(user_id.casefold(), pair) != pair
        ):
            raise RuntimeError("Conflicting directory identities")
    return dict(by_email.values())


async def upsert_aad_users(roster: list[MondayUser]) -> dict[str, str]:
    """Given a desired roster, create and/or update AAD users as needed.

    Returns a map from email address -> AAD directory ID
    """
    async with _create_client() as client:
        # Keep the first occurrence of each exact record, including distinct records that share an email.
        roster_users = [_monday_user_to_msgraph_user(u) for u in dict.fromkeys(roster)]
        aad_users = await _get_aad_users(client, USER_FIELDS)
        email_to_aad_user = {u.mail: u for u in aad_users}
        email_to_aad_directory_id = _directory_ids((u.mail, u.id) for u in aad_users)

        async def upsert_aad_user(roster_user: User) -> None:
            if not roster_user.mail:
                logging.warn(f"'{roster_user.display_name}' has no email address -- skipping!")
                return
            try:
                aad_user = email_to_aad_user[roster_user.mail]
            except KeyError:
                new_user_id = await _create_AAD_guest(client, roster_user.mail, roster_user.display_name)
                aad_user = User(id=new_user_id, mail=roster_user.mail)
                email_to_aad_directory_id[aad_user.mail] = aad_user.id

            await _update_AAD_user_if_necessary(client, aad_user, roster_user)

        await _run_concurrently(upsert_aad_user, roster_users)
        return email_to_aad_directory_id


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
    logging.info(f"Will add {mail} as AAD guest")
    request_body = Invitation()
    request_body.invited_user_email_address = mail
    request_body.invited_user_display_name = display_name
    request_body.invite_redirect_url = SERVICE_URL
    request_body.send_invitation_message = False
    result = await client.invitations.post(body=request_body)
    logging.info(f"Added {mail} as AAD guest with ID {result.invited_user.id}")

    return result.invited_user.id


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
        logging.info(f"Will update properties on {aad_user.mail}")
        await client.users.by_user_id(aad_user.id).patch(body=request_body)
        logging.info(f"Updated properties on {aad_user.mail}")
    else:
        logging.info(f"Properties of {aad_user.mail} are already in sync")


async def _update_AAD_user_extensions(client: GraphServiceClient, aad_user: User, roster_user: User) -> None:
    aad_extensions_by_id = {e.id: e for e in (aad_user.extensions or [])}
    for extension in roster_user.extensions or []:
        try:
            aad_extension = aad_extensions_by_id[extension.id]
            if extension.additional_data == aad_extension.additional_data:
                logging.info(f"Extended properties of {aad_user.mail}/{extension.id} are already in sync")
            else:
                logging.info(f"Will update extended properties on {aad_user.mail}/{extension.id}")
                await client.users.by_user_id(aad_user.id).extensions.by_extension_id(extension.id).patch(
                    extension
                )

                logging.info(f"Updated extended properties on {aad_user.mail}/{extension.id}")
        except KeyError:
            logging.info(f"Will add extended properties to {aad_user.mail}/{extension.id}")
            await client.users.by_user_id(aad_user.id).extensions.post(extension)
            logging.info(f"Added extended properties to {aad_user.mail}/{extension.id}")


async def sync_all_group_membership(roster: list[MondayUser], email_to_user_id: dict[str, str] = {}) -> None:
    async with _create_client() as client:
        if not email_to_user_id:
            aad_users = await _get_aad_users(client, USER_KEYS)
            email_to_user_id = _directory_ids((u.mail, u.id) for u in aad_users)
        else:
            # This mapping may include guests created since the directory read.
            email_to_user_id = _directory_ids(email_to_user_id.items())

        aad_groups = await _get_aad_groups(client)
        managed = {email_list.email_prefix for email_list in EMAIL_LISTS}
        email_prefix_to_aad_group: dict[str, Group] = {}
        for group in aad_groups:
            prefix = group.mail.partition("@")[0].casefold()
            if prefix not in managed:
                continue
            previous = email_prefix_to_aad_group.get(prefix)
            if previous and previous.id != group.id:
                raise RuntimeError(f"Ambiguous group for {prefix}")
            email_prefix_to_aad_group[prefix] = group
        if managed - email_prefix_to_aad_group.keys():
            raise RuntimeError("Missing managed group in AAD")

        async def add_group_member(group: Group, email: str) -> None:
            try:
                user_id = email_to_user_id[email]
            except KeyError:
                logging.warn(f"Cannot add '{email}' to {group.display_name} because it's not in AAD!")
                return

            logging.info(f"Will add {email} to {group.display_name}")
            request_body = ReferenceCreate()
            request_body.odata_id = f"https://graph.microsoft.com/v1.0/directoryObjects/{user_id}"
            await client.groups.by_group_id(group.id).members.ref.post(body=request_body)
            logging.info(f"Added {email} to {group.display_name}")

        async def remove_group_member(group: Group, email: str) -> None:
            logging.info(f"Will remove {email} from {group.display_name}")
            user_id = email_to_user_id[email]
            await client.groups.by_group_id(group.id).members.by_directory_object_id(user_id).ref.delete()
            logging.info(f"Removed {email} from {group.display_name}")

        async def membership_changes(email_list: EmailList) -> tuple[Group, set[str], set[str]]:
            aad_group = email_prefix_to_aad_group[email_list.email_prefix]
            current_members = await _get_aad_group_members(client, aad_group)

            current_emails = set()
            for member in current_members:
                if not member.mail or not member.id or email_to_user_id.get(member.mail) != member.id:
                    raise RuntimeError(f"Unverified member identity in {aad_group.mail} membership")
                current_emails.add(member.mail)

            roster_emails = {u.email for u in roster if email_list.roster_filter(u)}
            target_emails = roster_emails | USERS_IN_EVERY_EMAIL_LIST
            return aad_group, target_emails - current_emails, current_emails - target_emails

        # Finish every membership read before scheduling any changes.
        changes = await _run_concurrently(membership_changes, EMAIL_LISTS)
        async with AioPool(size=MAX_CONCURRENCY) as pool:
            writes = []
            for group, emails_to_add, emails_to_remove in changes:
                for email in emails_to_add:
                    writes.append(pool.spawn_n(add_group_member(group, email)))
                for email in emails_to_remove:
                    writes.append(pool.spawn_n(remove_group_member(group, email)))
            await asyncio.gather(*writes)


async def _get_group_pages(builder, collection: str, query_parameters=None) -> list:
    items = []
    seen_links = set()
    # Keep the SDK's opaque query intact, bound to this exact collection.
    continuation_prefix = f"https://graph.microsoft.com/v1.0/{collection}?"
    while True:
        # The default SDK decoder accepts partial HTTP responses and can
        # coerce malformed collections to an empty list. Inspect the wire data.
        config = RequestConfiguration(
            query_parameters=query_parameters, options=[ResponseHandlerOption(NativeResponseHandler())]
        )
        response = await builder.get(request_configuration=config)
        if response is None or response.status_code != 200:
            raise RuntimeError(f"Incomplete response for {collection} from AAD")
        try:
            raw = response.json()
        except ValueError as exc:
            raise RuntimeError(f"Invalid response for {collection} from AAD") from exc
        if (
            not isinstance(raw, dict)
            or "error" in raw
            or not isinstance(raw.get("value"), list)
            or any(not isinstance(row, dict) for row in raw["value"])
        ):
            raise RuntimeError(f"Failed to query {collection} from AAD")

        items.extend(raw["value"])
        if "@odata.nextLink" not in raw:
            return items
        next_link = raw["@odata.nextLink"]
        if (
            not isinstance(next_link, str)
            or not next_link.startswith(continuation_prefix)
            or not next_link[len(continuation_prefix):].strip()
            or "#" in next_link
            or next_link in seen_links
        ):
            raise RuntimeError(f"Invalid or repeated next link for {collection}")
        seen_links.add(next_link)
        builder = builder.with_url(next_link)
        query_parameters = None


async def _list_groups(client: GraphServiceClient, query) -> list[Group]:
    records = await _get_group_pages(client.groups, "groups", query)
    groups = []
    # A repeated object can indicate that the collection changed mid-read.
    # Never plan two membership reconciliations for the same directory ID.
    seen = set()
    for row in records:
        group_id, mail = row.get("id"), row.get("mail")
        if not isinstance(group_id, str) or not group_id or group_id != group_id.strip():
            raise RuntimeError("Missing or invalid group ID in AAD")
        key = group_id.casefold()
        if key in seen:
            raise RuntimeError("Repeated group ID in AAD")
        seen.add(key)
        local, _, domain = mail.partition("@") if isinstance(mail, str) else ("", "", "")
        if not local or not domain or "@" in domain or any(c.isspace() for c in mail):
            raise RuntimeError("Missing or invalid group email in AAD")
        groups.append(Group(id=group_id, mail=mail, display_name=row.get("displayName")))
    return groups


async def _get_aad_groups(client: GraphServiceClient) -> list[Group]:
    query = GroupsRequestBuilder.GroupsRequestBuilderGetQueryParameters(select=["id", "displayName", "mail"])
    aad_groups = await _list_groups(client, query)
    if not aad_groups:
        raise RuntimeError("Failed to query groups from AAD")
    logging.info(f"Found {len(aad_groups)} groups in AAD")
    return aad_groups


async def _get_aad_group_members(client: GraphServiceClient, group: Group) -> list[User]:
    builder = client.groups.by_group_id(group.id).members
    records = await _get_group_pages(builder, f"groups/{group.id}/members")
    members = []
    for row in records:
        if not isinstance(row.get("id"), str) or not row["id"].strip():
            raise RuntimeError("Missing member ID in AAD")
        if any(row.get(k) is not None and not isinstance(row[k], str) for k in ("mail", "displayName")):
            raise RuntimeError("Invalid member in AAD")
        members.append(User(id=row["id"], mail=row.get("mail"), display_name=row.get("displayName")))
    logging.info(f"Found {len(members)} members of {group.mail}")
    return members


async def get_group_member_names(email_prefix: str) -> list[str]:
    async with _create_client() as client:
        query = GroupsRequestBuilder.GroupsRequestBuilderGetQueryParameters(
            select=["id", "mail"], filter=f"startsWith(mail, '{email_prefix}@')"
        )
        groups = await _list_groups(client, query)
        if len(groups) != 1 or groups[0].mail.partition("@")[0].casefold() != email_prefix.casefold():
            raise ValueError(f"Could not find unique group with email prefix {email_prefix}@")
        members = await _get_aad_group_members(client, groups[0])
        if any(not (member.display_name or "").strip() for member in members):
            raise RuntimeError("Missing member display name in AAD")
        return [u.display_name for u in members]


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
