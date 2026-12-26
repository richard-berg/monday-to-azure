import asyncio
from dataclasses import dataclass
import logging
import os
from typing import Any, Coroutine
from urllib.parse import quote

import httpx
from email_lists import (
    EMAIL_LISTS,
    YES,
    EmailList,
    EmailListMember,
    pivot_by_email,
)
from monday_fns import MondayUser

# Gaggle normally responds in about a second, but now and then a request hangs
MAX_CONCURRENCY = 2
TIMEOUT_SECONDS = 10
RETRY_DELAYS_SECONDS = (1, 5)


@dataclass(frozen=True)
class GroupMember(EmailListMember):
    # deliveryMode: str
    # membershipId: str
    # membershipPageUrl: str
    pass


def _list_email(email_list: EmailList) -> str:
    return f"{email_list.email_prefix}@gaggle.cantorinewyork.com"


def _list_url(email_list: EmailList) -> str:
    return f"https://api.gaggle.email/api/v3/group/{_list_email(email_list)}"


def _member_url(email_list: EmailList, email: str) -> str:
    return f"{_list_url(email_list)}/member/{quote(email, safe='')}"


async def _request(client: httpx.AsyncClient, method: str, url: str, json: object = None) -> httpx.Response:
    """Sends a request, retrying if Gaggle is unresponsive. Safe because all of our requests are idempotent."""
    for delay in (*RETRY_DELAYS_SECONDS, None):
        try:
            response = await client.request(method, url, json=json)
            if response.status_code != 429 and response.status_code < 500:
                break
            problem = f"HTTP {response.status_code}"
        except httpx.TransportError as e:
            if delay is None:
                raise
            problem = type(e).__name__
        if delay is None:
            break
        logging.warning("Gaggle %s failed (%s), retrying in %ss", method, problem, delay)
        await asyncio.sleep(delay)
    response.raise_for_status()
    return response


async def _get_group_members(client: httpx.AsyncClient, email_list: EmailList) -> list[GroupMember]:
    url = f"{_list_url(email_list)}/members"
    response = await _request(client, "GET", url)
    if response.status_code == httpx.codes.PARTIAL_CONTENT:
        raise ValueError(f"HTTP 206 returned partial membership for {email_list.email_prefix}")
    payload = response.json()
    if not isinstance(payload, list):
        raise ValueError(f"Expected a membership array for {email_list.email_prefix}")
    members = [GroupMember(email=d["email"], name=d["name"]) for d in payload]
    logging.info("Found %d members in Gaggle group", len(members))
    return members


async def _add_group_members(
    client: httpx.AsyncClient, email_list: EmailList, members_to_add: list[EmailListMember]
):
    if not members_to_add:
        return
    logging.info("Adding members to Gaggle group (count=%d)", len(members_to_add))
    url = f"{_list_url(email_list)}/members"
    await _request(client, "PUT", url, json=[m.as_dict() for m in members_to_add])


async def _update_group_member(client: httpx.AsyncClient, email_list: EmailList, member: EmailListMember):
    logging.info("Updating Gaggle group member")
    url = _member_url(email_list, member.email)
    await _request(client, "POST", url, json=member.as_dict())


async def _remove_group_member(client: httpx.AsyncClient, email_list: EmailList, member: EmailListMember):
    logging.info("Removing Gaggle group member")
    url = _member_url(email_list, member.email)
    try:
        await _request(client, "DELETE", url)
    except httpx.HTTPStatusError as e:
        if e.response.status_code != 404:  # already gone, e.g. if we're retrying a delete that did work
            raise


async def sync_all_group_membership(api_key: str, roster: list[MondayUser]) -> None:
    """Syncs as much as possible; if anything still failed after retrying, raises at the end"""
    headers = {"x-api-key": api_key}
    timeout = httpx.Timeout(TIMEOUT_SECONDS, pool=None)  # waiting our turn doesn't count
    limits = httpx.Limits(max_connections=MAX_CONCURRENCY)
    async with httpx.AsyncClient(headers=headers, timeout=timeout, limits=limits) as client:

        async def sync_one_group(email_list: EmailList) -> None:
            current_members = pivot_by_email(await _get_group_members(client, email_list))
            target_members = pivot_by_email(email_list.get_members(roster))

            members_to_add = [
                member for email, member in target_members.items() if email not in current_members
            ]
            members_to_update = [
                member
                for email, member in target_members.items()
                # USERS_IN_EVERY_EMAIL_LIST might not be on the roster, in which case we don't know their name
                if member.name and email in current_members and member.name != current_members[email].name
            ]
            members_to_remove = [
                member for email, member in current_members.items() if email not in target_members
            ]

            await _gather_all(
                _add_group_members(client, email_list, members_to_add),
                *(_update_group_member(client, email_list, m) for m in members_to_update),
                *(_remove_group_member(client, email_list, m) for m in members_to_remove),
            )

        await _gather_all(*(sync_one_group(email_list) for email_list in EMAIL_LISTS))


async def _gather_all(*coroutines: Coroutine[Any, Any, None]) -> None:
    """Like asyncio.gather, but lets everything finish before raising"""
    results = await asyncio.gather(*coroutines, return_exceptions=True)
    errors = [r for r in results if isinstance(r, BaseException)]
    if errors:
        raise RuntimeError(f"{len(errors)} Gaggle update(s) failed: " + "; ".join(repr(e) for e in errors)) from errors[0]


async def main():
    logging.basicConfig(level=logging.INFO)
    roster = [
        MondayUser(
            email="music@richardberg.net",
            name="Richard Berg",
            voice_part="Bass 2",
            chorus_emails="",
            social_emails="",
            section_leader="",
        ),
        MondayUser(
            email="tristan.lesso@cantorinewyork.com",
            name="Tristan Lesso",
            voice_part="",
            chorus_emails="",
            social_emails="",
            section_leader="",
        ),
        MondayUser(
            email="test@cantorinewyork.com",
            name="Test User Internal",
            voice_part="",
            chorus_emails="",
            social_emails=YES,
            section_leader="",
        ),
    ]
    api_key = os.environ["GAGGLE_API_KEY"]
    await sync_all_group_membership(api_key, roster)


if __name__ == "__main__":
    asyncio.run(main(), debug=True)
