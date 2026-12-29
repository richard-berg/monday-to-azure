"""Runs every deployed function against fake_cloud, from Monday.com's raw response to the
resulting Entra ID (AAD) & Gaggle updates.

These are the tests to trust when upgrading Python or any dependency.
"""

import asyncio
import json
import logging
import sys
import traceback
from dataclasses import replace
from typing import Any
from unittest import skipIf
from unittest.mock import MagicMock, patch

import azure.functions as func
import httpx
from aiohttp import web
from azure.durable_functions import DurableOrchestrationContext
from azure.durable_functions.models.utils import http_utils
from azure.functions.durable_functions import ActivityTriggerConverter
from azure.functions.meta import Datum
from azure.functions.timer import TimerRequest
from msgraph.generated.models.o_data_errors.o_data_error import ODataError

import function_app
import gaggle_fns
import msgraph_fns
from email_lists import EMAIL_LISTS
from fake_cloud import Call, FakeCloudTestCase
from monday_fns import MondayUser

GRAPH = "graph.microsoft.com"
GAGGLE = "api.gaggle.email"
EXTENSION = "com.cantorinewyork.sync"
DEFAULT_BOARD = 101
ORCHESTRATOR = "monday_sync_orchestrator"

FUNCTIONS = {f.get_function_name(): f for f in function_app.app.get_functions()}

# What the Functions host passes to a durable_client_input
DURABLE_CLIENT = json.dumps(
    {
        "taskHubName": "TestHub",
        "creationUrls": {"createNewInstancePostUri": "http://durable.test/start"},
        "managementUrls": {
            "id": "INSTANCEID",
            "statusQueryGetUri": "http://durable.test/instances/INSTANCEID?code=key",
        },
        "baseUrl": "http://durable.test/webhooks/durabletask",
        "requiredQueryStringParameters": "code=key",
        "rpcBaseUrl": "http://durable.test/durabletask/",
    }
)


def _user(name: str, voice_part: str, **overrides: str) -> MondayUser:
    fields = dict(chorus_emails="Yes", social_emails="", section_leader="", section_coordinator="")
    return MondayUser(name=name, email=f"{name.split()[0].lower()}@example.com", voice_part=voice_part, **(fields | overrides))


SAM = _user("Sam Soprano", "Soprano 1", social_emails="Yes", section_leader="Yes")
ZOE = _user("Zoë Alto", "Alto 2")
TESS = _user("Tess Tenor", "Tenor 1", section_coordinator="Yes")
BEN = _user("Ben Bass", "Bass 2")
QUIET = _user("Quinn Quiet", "Alto 1", chorus_emails="")
ROSTER = [SAM, ZOE, TESS, BEN, QUIET]

# Roster members selected by each list's filter.
EXPECTED_LISTS = {
    "active": [SAM, ZOE, TESS, BEN],
    "social": [SAM],
    "sectionleaders": [SAM],
    "sectioncoordinators": [TESS],
    "sopranos": [SAM],
    "altos": [ZOE],
    "tenors": [TESS],
    "basses": [BEN],
}


class SyncTestCase(FakeCloudTestCase):
    """Upstreams start out perfectly in sync with ROSTER; each test then perturbs something"""

    maxDiff = None
    secrets = {"monday-api-key": "monday!", "gaggle-api-key": "gaggle!"}

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self._patch(patch("monday_fns.DEFAULT_BOARD_ID", DEFAULT_BOARD))
        # Six off-roster members keep the two-page directory above the sync's ten-user minimum.
        self.every_list_emails = {f"every-list-{i}@example.com" for i in range(6)}
        # Graph imports the set directly, while Gaggle uses it through email_lists.
        self._patch(patch("email_lists.USERS_IN_EVERY_EMAIL_LIST", self.every_list_emails))
        self._patch(patch("msgraph_fns.USERS_IN_EVERY_EMAIL_LIST", self.every_list_emails))

        self.roster = list(ROSTER)
        self.boards_queried: list[Any] = []
        self.aad_users = {u.email: _aad_user(u) for u in ROSTER}
        for email in self.every_list_emails | {"former@example.com"}:
            self.aad_users[email] = {"id": _user_id(email), "mail": email, "displayName": email.split("@")[0]}
        self.group_emails = {
            name: {u.email for u in users} | self.every_list_emails for name, users in EXPECTED_LISTS.items()
        }
        names = {u.email: u.name for u in ROSTER}
        self.gaggle_names = {
            name: {email: names.get(email, "") for email in emails} for name, emails in self.group_emails.items()
        }

        self.route("POST", "api.monday.com/v2", self._monday)
        self.route("GET", f"{GRAPH}/v1.0/users", self._users)
        self.route("GET", f"{GRAPH}/v1.0/groups", self._groups)
        for name in EXPECTED_LISTS:
            self.route("GET", f"{GRAPH}/v1.0/groups/id-{name}/members", self._group_members)
            self.route("GET", f"{GAGGLE}/api/v3/group/{name}@gaggle.cantorinewyork.com/members", self._gaggle_members)

    async def activity(self, name: str, payload: Any) -> Any:
        """Runs an activity as the Durable Functions host would, i.e. with JSON in & JSON out"""
        encoded = ActivityTriggerConverter.encode(payload, expected_type=None)
        function = FUNCTIONS[name]
        param = function.get_trigger().get_dict_repr()["name"]
        argument = ActivityTriggerConverter.decode(Datum(encoded.value, "json"), trigger_metadata=None)
        result = await function.get_user_function()(**{param: argument})
        encoded = ActivityTriggerConverter.encode(result, expected_type=None)
        return ActivityTriggerConverter.decode(Datum(encoded.value, "json"), trigger_metadata=None)

    def _assert_safe_application_logs(self, records: list[logging.LogRecord], roster: list[MondayUser]) -> str:
        # The HTTP libraries and the fake server also log requests on the root logger.
        formatter = logging.Formatter()
        logs = "\n".join(
            formatter.format(record)
            for record in records
            if record.module in {"function_app", "msgraph_fns", "gaggle_fns"}
        )
        for user in roster:
            self.assertNotIn(user.name, logs)
        self.assertNotIn("@", logs)
        self.assertNotIn("https://", logs)
        self.assertNotIn("id-", logs)  # All synthetic user and group IDs use this prefix.
        self.assertNotIn(EXTENSION, logs)
        return logs

    async def _sync_logs(self, activity: str, roster: list[MondayUser]) -> str:
        with self.assertLogs(level="INFO") as captured:
            await self.activity(activity, roster)
        return self._assert_safe_application_logs(captured.records, roster)

    async def _run_sync(self, event: dict) -> None:
        """Replays the orchestrator as the Durable Functions host would, running each activity it asks for"""
        orchestrate = FUNCTIONS[ORCHESTRATOR].get_user_function()
        payload = json.dumps(event)
        history = [_event(12), _event(0, Name=ORCHESTRATOR, Input=payload, Version=None)]
        activities_run: list[str] = []

        for _ in range(10):
            state = json.loads(orchestrate(func.OrchestrationContext(_orchestration_context(history, payload))))
            self.assertIsNone(state.get("error"))
            if state["isDone"]:
                break
            # Activities with a retry policy come wrapped in a compound action
            (action,) = state["actions"][0][-1]["compoundActions"]
            name, task_id = action["functionName"], len(activities_run)
            activities_run.append(name)
            result = await self._run_from_json(name, action["input"])
            history += [
                _event(4, task_id, Name=name),
                _event(13),
                _event(12),
                _event(5, TaskScheduledId=task_id, Result=result),
            ]

        self.assertTrue(state["isDone"])
        self.assertEqual(state["output"], [])
        self.assertEqual(activities_run, ["pull_from_monday", "push_to_gaggle", "push_to_aad"])

    async def _run_from_json(self, name: str, payload: str) -> str:
        decoded = ActivityTriggerConverter.decode(Datum(payload, "json"), trigger_metadata=None)
        result = await self.activity(name, decoded)
        return ActivityTriggerConverter.encode(result, expected_type=None).value

    def writes_to(self, host: str) -> list[tuple[str, str]]:
        calls = self.calls_to(host, "POST", "PUT", "PATCH", "DELETE")
        return sorted((c.method, c.url.path) for c in calls)

    def _monday(self, call: Call):
        assert call.headers["authorization"] == "monday!"
        self.boards_queried.append(call.json["variables"]["boardId"])
        return _monday_board(self.roster)

    def _check_graph_auth(self, call: Call) -> None:
        assert call.headers["authorization"] == "Bearer token-for-graph.microsoft.com"

    def _users(self, call: Call):
        self._check_graph_auth(call)
        users = list(self.aad_users.values())
        if "$skiptoken" in call.url.query:
            return {"value": users[7:]}
        assert call.url.query["$expand"] == "extensions"
        assert {"id", "mail", "displayName", "department"} <= set(call.url.query["$select"].split(","))
        return {"value": users[:7], "@odata.nextLink": f"https://{GRAPH}/v1.0/users?$skiptoken=page2"}

    def _groups(self, call: Call):
        self._check_graph_auth(call)
        groups = [
            {"id": f"id-{name}", "displayName": name.title(), "mail": f"{name}@cantorinewyork.com"}
            for name in EXPECTED_LISTS
        ]
        if "$filter" in call.url.query:
            groups = [g for g in groups if call.url.query["$filter"] == f"startsWith(mail, '{g['mail'].split('@')[0]}@')"]
        return {"value": groups}

    def _group_members(self, call: Call):
        self._check_graph_auth(call)
        emails = sorted(self.group_emails[call.url.path.split("/")[3].removeprefix("id-")])
        return {"value": [{"@odata.type": "#microsoft.graph.user", **self.aad_users[e]} for e in emails]}

    def _gaggle_members(self, call: Call):
        assert call.headers["x-api-key"] == "gaggle!"
        members = self.gaggle_names[call.url.path.split("/")[4].split("@")[0]]
        return web.json_response([{"email": e, "name": n, "deliveryMode": "all"} for e, n in members.items()])


def _user_id(email: str) -> str:
    return "id-" + email.split("@")[0]


def _aad_user(user: MondayUser) -> dict:
    return {
        "id": _user_id(user.email),
        "mail": user.email,
        "displayName": user.name,
        "department": user.voice_part,
        "extensions": [{"@odata.type": "#microsoft.graph.openTypeExtension", "id": EXTENSION, **_extension(user)}],
    }


def _extension(user: MondayUser) -> dict:
    fields = ("chorus_emails", "social_emails", "section_leader", "section_coordinator")
    return {"extensionName": EXTENSION, **{f: getattr(user, f) for f in fields}}


def _monday_board(roster: list[MondayUser]) -> dict:
    items = [
        {
            "name": u.name,
            "column_values": [
                {"column": {"title": "Email"}, "text": u.email},
                {"column": {"title": "Voice Part"}, "text": u.voice_part},
                {"column": {"title": "Chorus Emails"}, "text": u.chorus_emails},
                {"column": {"title": "Social Emails"}, "text": u.social_emails},
                {"column": {"title": "Section Leader"}, "text": u.section_leader},
                {"column": {"title": "Section Coordinator"}, "text": u.section_coordinator},
                {"column": {"title": "Dec 20, 2026"}, "text": "Yes"},
            ],
        }
        for u in roster
    ]
    return {"data": {"boards": [{"items_page": {"items": items, "cursor": None}}]}}


class FunctionRegistrationTests(SyncTestCase):
    def test_every_function_is_indexed_with_its_bindings(self):
        """An app whose functions fail to index deploys "successfully", and then does nothing"""
        actual = {
            name: sorted(b.get_dict_repr()["type"] for b in function.get_bindings())
            for name, function in FUNCTIONS.items()
        }
        self.assertEqual(
            actual,
            {
                "get_group_members": ["http", "httpTrigger"],
                "get_groups": ["http", "httpTrigger"],
                "monday_webhook": ["durableClient", "http", "httpTrigger"],
                "scheduled_sync": ["durableClient", "timerTrigger"],
                "monday_sync_orchestrator": ["orchestrationTrigger"],
                "pull_from_monday": ["activityTrigger"],
                "push_to_aad": ["activityTrigger"],
                "push_to_gaggle": ["activityTrigger"],
            },
        )

    @skipIf(sys.version_info < (3, 13), "Azure's loader is only published for Python 3.13+")
    def test_azure_can_load_every_function(self):
        """The loader is stricter than the decorators, e.g. about parameters' type annotations"""
        from azure_functions_runtime.bindings.meta import load_binding_registry
        from azure_functions_runtime.functions import Registry
        from azure_functions_runtime.loader import process_indexed_function

        protos = MagicMock()  # the host's gRPC message types, of which only these values matter here
        protos.BindingInfo.configure_mock(out=1, inout=2, undefined=0)
        load_binding_registry()
        metadata, _ = process_indexed_function(protos, Registry(), list(FUNCTIONS.values()), ".")
        self.assertEqual(len(metadata), len(FUNCTIONS))

    def test_triggers(self):
        def trigger(name: str) -> dict:
            return FUNCTIONS[name].get_trigger().get_dict_repr()

        self.assertEqual(trigger("scheduled_sync")["schedule"], "42 42 */6 * * *")
        self.assertEqual(trigger("monday_webhook")["route"], "monday-webhook")
        self.assertEqual(trigger("get_groups")["route"], "groups")
        self.assertEqual(trigger("get_group_members")["route"], "group/{group:alpha}")


class HttpFunctionTests(SyncTestCase):
    async def _get(self, name: str, **route_params: str) -> func.HttpResponse:
        req = func.HttpRequest("GET", "https://localhost/api", body=b"", route_params=route_params)
        return await FUNCTIONS[name].get_user_function()(req=req)

    async def test_get_groups(self):
        response = await self._get("get_groups")
        self.assertEqual(response.get_body().decode().split("\n"), sorted(EXPECTED_LISTS))

    async def test_get_group_members(self):
        response = await self._get("get_group_members", group="altos")
        names = response.get_body().decode().split("\n")
        self.assertIn("Zoë Alto", names)
        self.assertEqual(len(names), 1 + len(self.every_list_emails))

    async def test_unknown_group_is_404(self):
        self.assertEqual((await self._get("get_group_members", group="kazoos")).status_code, 404)


class GraphPaginationTests(SyncTestCase):
    more_groups = f"https://{GRAPH}/v1.0/groups?$skiptoken=more"

    def _paged(self, call: Call, rows: list[dict], late_ids: set[str]):
        url = f"https://{GRAPH}{call.url.path}?$skiptoken="
        token = call.url.query.get("$skiptoken")
        if token is None:
            return {
                "value": [row for row in rows if row["id"] not in late_ids],
                "@odata.nextLink": url + "middle",
            }
        self.assertEqual(dict(call.url.query), {"$skiptoken": token})
        if token == "middle":
            return {"value": [], "@odata.nextLink": url + "last%2Bpage%3D"}
        self.assertEqual(token, "last+page=")
        return {"value": [row for row in rows if row["id"] in late_ids]}

    def _groups(self, call: Call):
        return self._paged(call, super()._groups(call)["value"], {"id-altos"})

    def _group_members(self, call: Call):
        members = super()._group_members(call)
        if call.url.path == "/v1.0/groups/id-altos/members":
            return self._paged(call, members["value"], {_user_id(ZOE.email), "id-former"})
        return members

    async def test_group_prefixes_include_later_groups(self):
        self.assertCountEqual(await msgraph_fns.get_group_email_prefixes(), EXPECTED_LISTS)
        self.assertEqual(dict(self.calls_to(GRAPH)[0].url.query), {"$select": "id,displayName,mail,mailEnabled"})

    async def test_filtered_lookup_and_member_names_follow_later_pages(self):
        names = await msgraph_fns.get_group_member_names("altos")
        self.assertCountEqual(names, [self.aad_users[e]["displayName"] for e in self.group_emails["altos"]])
        self.assertEqual(
            dict(self.calls_to(GRAPH)[0].url.query),
            {"$select": "id,mail,mailEnabled", "$filter": "startsWith(mail, 'altos@')"},
        )

    def _set_group_continuation(self, reply):
        first_page = super()._groups

        def groups(call: Call):
            if "$skiptoken" in call.url.query:
                self._check_graph_auth(call)
                self.assertEqual(len(self.calls_to(GRAPH)), 2, "Repeated continuation request")
                return reply
            return {**first_page(call), "@odata.nextLink": self.more_groups}

        self.route("GET", f"{GRAPH}/v1.0/groups", groups)

    async def test_filtered_lookup_checks_uniqueness_across_pages(self):
        self._set_group_continuation({"value": [{"id": "id-other", "mail": "altos@example.com"}]})
        with self.assertRaisesRegex(ValueError, "unique group"):
            await msgraph_fns.get_group_member_names("altos")
        self.assertEqual(self.writes_to(GRAPH), [])

    async def test_sync_rejects_ambiguous_managed_prefix_before_writes(self):
        self._set_group_continuation({"value": [{"id": "id-other", "mail": "ALTOS@example.com"}]})
        with self.assertRaisesRegex(RuntimeError, "Ambiguous group"):
            await msgraph_fns.sync_all_group_membership(ROSTER, {u.email: _user_id(u.email) for u in ROSTER})
        self.assertEqual(self.writes_to(GRAPH), [])

    async def test_folded_prefix_alone_cannot_authorize_membership_deletion(self):
        self.group_emails["basses"].add("former@example.com")
        self.route("DELETE", f"{GRAPH}/v1.0/groups/id-basses/members/id-former/$ref", None)

        def groups(call: Call):
            page = self._groups(call)
            for group in page["value"]:
                if group["id"] == "id-basses":
                    group["mail"] = "baßes@example.com"
            return page

        self.route("GET", f"{GRAPH}/v1.0/groups", groups)
        with self.assertRaisesRegex(RuntimeError, "Missing managed group"):
            await self.activity("push_to_aad", ROSTER)
        self.assertFalse(any(c.url.path.endswith("/members") for c in self.calls_to(GRAPH)))
        self.assertEqual(self.writes_to(GRAPH), [])

    async def test_later_security_group_does_not_block_account_or_membership_updates(self):
        self.aad_users[BEN.email]["displayName"] = "Old Name"
        self.group_emails["basses"].remove(BEN.email)
        patch_path = "/v1.0/users/id-ben"
        add_path = "/v1.0/groups/id-basses/members/$ref"
        self.route("PATCH", GRAPH + patch_path, None)
        self.route("POST", GRAPH + add_path, None)

        first_page = super()._groups

        def groups(call: Call):
            if "$skiptoken" in call.url.query:
                self._check_graph_auth(call)
                return {"value": [{"id": "id-security", "mailEnabled": False, "mail": None}]}
            self.assertIn("mailEnabled", call.url.query["$select"].split(","))
            return {**first_page(call), "@odata.nextLink": self.more_groups}

        self.route("GET", f"{GRAPH}/v1.0/groups", groups)
        await self.activity("push_to_aad", ROSTER)
        self.assertEqual(sum(c.url.path == "/v1.0/groups" for c in self.calls_to(GRAPH)), 2)
        self.assertEqual(self.writes_to(GRAPH), [("PATCH", patch_path), ("POST", add_path)])

    async def test_later_unrelated_mail_alias_does_not_block_managed_membership(self):
        self._set_group_continuation({
            "value": [{"id": "id-other", "mailEnabled": True, "mail": "c#team@example.com"},
                      {"id": "id-punycode", "mailEnabled": True, "mail": "team@xn--fa-hia.example"},
                      {"id": "id-international", "mailEnabled": True, "mail": "team@उदाहरण.भारत"}]
        })
        self.group_emails["basses"].remove(BEN.email)
        add_path = "/v1.0/groups/id-basses/members/$ref"
        self.route("POST", GRAPH + add_path, None)
        ids = {email: user["id"] for email, user in self.aad_users.items()}

        await msgraph_fns.sync_all_group_membership(ROSTER, ids)

        self.assertEqual(sum(c.url.path == "/v1.0/groups" for c in self.calls_to(GRAPH)), 2)
        self.assertEqual(self.writes_to(GRAPH), [("POST", add_path)])

    async def test_public_listing_rejects_missing_name(self):
        self.route("GET", f"{GRAPH}/v1.0/groups/id-altos/members", {
            "value": [{"@odata.type": "#microsoft.graph.user", "id": "id-incomplete"}]
        })
        with self.assertRaisesRegex(RuntimeError, "display name"):
            await msgraph_fns.get_group_member_names("altos")
        self.assertEqual(self.writes_to(GRAPH), [])

    async def test_sync_rejects_one_group_id_under_two_prefixes(self):
        def groups(call: Call):
            page = self._groups(call)
            if call.url.query.get("$skiptoken") == "last+page=":
                self.assertEqual(page["value"][0]["id"], "id-altos")
                page["value"][0]["id"] = "id-tenors"
            return page

        self.route("GET", f"{GRAPH}/v1.0/groups", groups)
        with self.assertRaisesRegex(RuntimeError, "Repeated group ID"):
            await msgraph_fns.sync_all_group_membership(ROSTER, {u.email: _user_id(u.email) for u in ROSTER})
        self.assertEqual(self.writes_to(GRAPH), [])

    async def test_sync_rejects_incomplete_later_group_before_pending_removal(self):
        self.group_emails["active"].add("former@example.com")
        self.route("DELETE", f"{GRAPH}/v1.0/groups/id-active/members/id-former/$ref", None)
        ids = {email: user["id"] for email, user in self.aad_users.items()}
        for group in (
            {"displayName": "Incomplete"}, {"id": "other"}, {"mail": "other@example.com"},
            {"id": "other", "mailEnabled": True, "mail": None},
            {"id": "other", "mailEnabled": True},
            {"id": "id/other", "mail": "other@example.com"}, {"id": "other", "mail": "bad@@example.com"},
        ):
            with self.subTest(group=group):
                self.calls.clear()
                self._set_group_continuation({"value": [group]})
                with self.assertRaisesRegex(RuntimeError, "Missing or invalid group"):
                    await msgraph_fns.sync_all_group_membership(ROSTER, ids)
                self.assertEqual(self.writes_to(GRAPH), [])

    async def test_incomplete_group_listing_never_returns_partial_results(self):
        for reply in (
            None,
            {},
            {"value": [], "@odata.nextLink": 42},
            {"value": [], "@odata.nextLink": None},
            {"value": [], "@odata.nextLink": "  "},
            {"value": [], "@odata.nextLink": "https://invalid.example/groups"},
            web.json_response({"value": []}, status=206),
            {"value": [], "@odata.nextLink": f"https://{GRAPH}/v1.0/users?$skiptoken=other"},
            {"value": [], "@odata.nextLink": self.more_groups},
            {"value": [], "@odata.nextLink": f"https://{GRAPH}/v1.0/groups?$skiptoken="},
            {"value": [], "@odata.nextLink": f"https://{GRAPH}/v1.0/groups?$skiptoken=%x"},
        ):
            with self.subTest(page=reply):
                self.calls.clear()
                self._set_group_continuation(reply)
                with self.assertRaises(RuntimeError):
                    await msgraph_fns.get_group_email_prefixes()
                self.assertEqual(len(self.calls_to(GRAPH)), 2)
                self.assertEqual(self.writes_to(GRAPH), [])

    async def test_group_can_have_no_members_across_all_pages(self):
        self.group_emails["altos"].clear()
        self.assertEqual(await msgraph_fns.get_group_member_names("altos"), [])

    async def test_sync_uses_later_members_and_is_idempotent(self):
        self.group_emails["altos"].add("former@example.com")
        members = "/v1.0/groups/id-altos/members"
        removal = f"{members}/id-former/$ref"
        self.route("POST", f"{GRAPH}{members}/$ref", None)
        self.route("DELETE", GRAPH + removal, None)

        await self.activity("push_to_aad", ROSTER)
        self.assertEqual(self.calls_to(GRAPH, "POST"), [])
        self.assertEqual(self.writes_to(GRAPH), [("DELETE", removal)])

        self.group_emails["altos"].remove("former@example.com")
        self.calls.clear()
        await self.activity("push_to_aad", ROSTER)
        self.assertEqual(self.writes_to(GRAPH), [])

    async def test_retained_and_departed_addresses_cannot_share_a_directory_id(self):
        self.aad_users["former@example.com"]["id"] = _user_id(ZOE.email)
        self.group_emails["altos"].add("former@example.com")
        with self.assertRaisesRegex(RuntimeError, "Conflicting directory identities"):
            await self.activity("push_to_aad", ROSTER)
        self.assertEqual(self.writes_to(GRAPH), [])

        ids = {email: user["id"] for email, user in self.aad_users.items()}
        with self.assertRaisesRegex(RuntimeError, "Conflicting directory identities"):
            await msgraph_fns.sync_all_group_membership(ROSTER, ids)
        self.assertEqual(self.writes_to(GRAPH), [])

    async def test_two_directory_ids_cannot_supply_the_same_email(self):
        self.aad_users["former@example.com"]["mail"] = ZOE.email
        with self.assertRaisesRegex(RuntimeError, "Conflicting directory identities"):
            await self.activity("push_to_aad", ROSTER)
        self.assertEqual(self.writes_to(GRAPH), [])

    async def test_invalid_member_page_prevents_all_membership_writes(self):
        self.group_emails["active"].add("former@example.com")
        self.route("DELETE", f"{GRAPH}/v1.0/groups/id-active/members/id-former/$ref", None)
        # A membership failure must also precede account creation and patches.
        self.aad_users[BEN.email]["displayName"] = "Old Name"
        pending = ROSTER + [_user("New Comer", "Alto 1")]

        def members(call: Call):
            if "$skiptoken" in call.url.query:
                self._check_graph_auth(call)
                return bad_page
            return self._group_members(call)

        self.route("GET", f"{GRAPH}/v1.0/groups/id-altos/members", members)
        for bad_page in (
            None,
            {},
            {"value": None},
            {"value": "invalid"},
            web.json_response({"value": []}, status=206),
            {"value": [{"@odata.type": "#microsoft.graph.user", "id": _user_id(ZOE.email), "mail": "former@example.com"}]},
            {"value": [], "@odata.nextLink": None},
            {"value": [], "@odata.nextLink": f"https://{GRAPH}/v1.0/groups/id-tenors/members?$skiptoken=other"},
            {"value": [{"@odata.type": "#microsoft.graph.user", "id": "id-incomplete"}]},
            {"value": [{"id": " ../private", "mail": ZOE.email}]},
            {"value": [{"id": 1, "mail": ZOE.email}]},
        ):
            with self.subTest(page=bad_page):
                with self.assertRaises(RuntimeError):
                    await self.activity("push_to_aad", pending)
                self.assertEqual(self.writes_to(GRAPH), [])
                self.assertEqual(self.writes_to(GAGGLE), [])


class StartOrchestrationTests(SyncTestCase):
    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self.route(
            "POST",
            f"durable.test/durabletask/orchestrators/{ORCHESTRATOR}",
            lambda call: web.json_response({"id": "abc123"}, status=202),
        )
        self.addAsyncCleanup(self._close_shared_session)

    async def _close_shared_session(self) -> None:
        """Newer versions share one session per process, but each test has its own event loop"""
        session = getattr(http_utils, "_client_session", None)
        if session is not None:
            await session.close()

    def _started_with(self) -> list[Any]:
        # The client sends its input as a string of JSON, itself encoded as JSON
        return [json.loads(c.json) for c in self.calls_to("durable.test", "POST")]

    async def test_timer(self):
        function = FUNCTIONS["scheduled_sync"].get_user_function()
        await function(mytimer=TimerRequest(past_due=False), client=DURABLE_CLIENT)
        self.assertEqual(self._started_with(), [{}])

    async def test_webhook_starts_sync_and_echoes_challenge(self):
        body = json.dumps({"challenge": "echo me", "event": {"boardId": 42}}).encode()
        req = func.HttpRequest("POST", "https://monday-sync.test/api/monday-webhook", body=body)
        response = await FUNCTIONS["monday_webhook"].get_user_function()(req=req, client=DURABLE_CLIENT)

        self.assertEqual(self._started_with(), [{"boardId": 42}])
        self.assertEqual(response.status_code, 202)
        payload = json.loads(response.get_body())
        self.assertEqual(payload["challenge"], "echo me")
        self.assertEqual(payload["id"], "abc123")

    async def test_repeated_webhook_updates_names_only_once(self) -> None:
        renamed = replace(ZOE, name="Zoë Singer")
        self.roster[self.roster.index(ZOE)] = renamed
        graph_path = f"/v1.0/users/{_user_id(renamed.email)}"
        groups_by_path = {
            f"/api/v3/group/{group}@gaggle.cantorinewyork.com/member/{renamed.email}": group
            for group in ("active", "altos")
        }
        self.route("PATCH", GRAPH + graph_path, None)
        for path in groups_by_path:
            self.route("POST", GAGGLE + path, None)

        event = {"boardId": 42}
        body = json.dumps({"challenge": "echo me", "event": event}).encode()

        async def deliver(attempt: int) -> None:
            req = func.HttpRequest("POST", "https://monday-sync.test/api/monday-webhook", body=body)
            response = await FUNCTIONS["monday_webhook"].get_user_function()(req=req, client=DURABLE_CLIENT)
            self.assertEqual(response.status_code, 202)
            payload = json.loads(response.get_body())
            self.assertEqual(payload["challenge"], "echo me")
            self.assertEqual(payload["id"], "abc123")
            inputs = self._started_with()
            self.assertEqual(inputs, [event] * attempt)

            before = len(self.calls)
            await self._run_sync(inputs[-1])
            self.assertEqual(self.boards_queried, [event["boardId"]] * attempt)
            reads = {c.url.host for c in self.calls[before:] if c.method == "GET"}
            self.assertIn(GRAPH, reads)
            self.assertIn(GAGGLE, reads)
            self.assertEqual(self.writes_to(GRAPH), [("PATCH", graph_path)])
            self.assertCountEqual(self.writes_to(GAGGLE), [("POST", path) for path in groups_by_path])

        await deliver(1)

        # Make the successful writes visible to the next sync using the actual request bodies.
        (user_patch,) = self.calls_to(GRAPH, "PATCH")
        fields = {k: v for k, v in user_patch.json.items() if k != "@odata.type"}
        self.assertEqual(fields, {"displayName": renamed.name})
        self.aad_users[renamed.email].update(fields)
        for post in self.calls_to(GAGGLE, "POST"):
            member = post.json
            self.assertEqual(member, {"email": renamed.email, "name": renamed.name})
            self.gaggle_names[groups_by_path[post.url.path]][member["email"]] = member["name"]

        await deliver(2)

    async def test_webhook_tolerates_garbage(self):
        req = func.HttpRequest("POST", "https://monday-sync.test/api/monday-webhook", body=b"not json")
        response = await FUNCTIONS["monday_webhook"].get_user_function()(req=req, client=DURABLE_CLIENT)
        self.assertEqual(self._started_with(), [{}])
        self.assertEqual(json.loads(response.get_body())["challenge"], "")


class PullFromMondayTests(SyncTestCase):
    async def _assert_rejected(self, reply, reason=".", event=None):
        self.route("POST", "api.monday.com/v2", reply)
        context = MagicMock()
        context.get_input.return_value = {} if event is None else event
        steps = FUNCTIONS[ORCHESTRATOR].get_user_function().orchestrator_function(context)
        next(steps)
        pull, _, payload = context.call_activity_with_retry.call_args.args
        self.assertEqual(pull._function._name, "pull_from_monday")
        with self.assertRaisesRegex(RuntimeError, reason) as failure:
            await self.activity("pull_from_monday", payload)
        for private in ("private detail", SAM.email, SAM.name):
            self.assertNotIn(private, str(failure.exception))
        with self.assertRaises(RuntimeError):
            steps.throw(failure.exception)
        context.call_activity_with_retry.assert_called_once()
        self.assertEqual(self.writes_to(GRAPH) + self.writes_to(GAGGLE), [])
        self.assertEqual(self.calls_to(GRAPH) + self.calls_to(GAGGLE), [])

    async def test_empty_board_stops_before_either_push_even_on_retry(self):
        for body in (_monday_board([]), _monday_board([]) | {"errors": []}):
            self.route("POST", "api.monday.com/v2", body)
            context = MagicMock()
            context.get_input.return_value = {}
            steps = FUNCTIONS[ORCHESTRATOR].get_user_function().orchestrator_function(context)
            next(steps)
            pull, _, payload = context.call_activity_with_retry.call_args.args
            self.assertEqual(pull._function._name, "pull_from_monday")
            roster = await self.activity("pull_from_monday", payload)
            self.assertEqual(roster, [])
            with self.assertRaisesRegex(RuntimeError, "empty"):
                steps.send(roster)
            context.call_activity_with_retry.assert_called_once()
            context.call_activity.assert_not_called()
            self.assertEqual(self.writes_to(GRAPH) + self.writes_to(GAGGLE), [])
            self.assertEqual(self.calls_to(GRAPH) + self.calls_to(GAGGLE), [])
        self.assertEqual(len(self.calls_to("api.monday.com")), 2)

    async def test_conflicting_normalized_emails_stop_before_either_push(self):
        for duplicate in (
            replace(SAM, name="Other Name"),
            replace(SAM, chorus_emails=""),
            replace(SAM, email=SAM.email.upper(), voice_part="Tenor 1"),
            replace(SAM, email=SAM.email.upper()),
            replace(SAM, email=f" {SAM.email} ", social_emails=""),
        ):
            with self.subTest(duplicate=duplicate):
                await self._assert_rejected(_monday_board(ROSTER + [duplicate]))

    async def test_incomplete_rosters_stop_before_either_push(self):
        for status, cursor in [(206, None), (200, "more"), (200, ""), (200, False), (200, 0), (200, {})]:
            with self.subTest(status=status, cursor=cursor):
                body = _monday_board([SAM])
                body["data"]["boards"][0]["items_page"]["cursor"] = cursor
                await self._assert_rejected(web.json_response(body, status=status))

    async def test_http_failure_rejects_usable_roster(self):
        partial = web.json_response(_monday_board([SAM]), status=500, reason="private detail")
        await self._assert_rejected(partial, r"^Monday roster request failed \(HTTP 500\)$")

    async def test_graphql_errors_reject_partial_roster(self):
        partial = _monday_board([SAM])
        partial["errors"] = [{"message": "private detail"}]
        await self._assert_rejected(partial, "^Monday roster query returned errors$")

    async def test_malformed_or_truncated_board_never_reaches_destinations(self):
        body = _monday_board([SAM])
        board = body["data"]["boards"][0]
        items = board["items_page"]["items"]
        for reply in (
            None, "", "null", [], {}, "private detail", json.dumps(body)[:-2],
            web.json_response(body, headers={"Content-Range": "bytes 0-5/10"}),
            {"data": None}, {"data": {"boards": None}}, {"data": {"boards": []}},
            {"data": {"boards": [board, board]}}, {"data": {"boards": [{}]}},
            {"data": {"boards": [{"items_page": {"items": items}}]}},
            {"data": {"boards": [{"items_page": {"cursor": None, "items": {}}}]}},
            {"data": {"boards": [{"items_page": {"cursor": None, "items": None}}]}},
            {**body, "errors": "private detail"}, {**body, "hasNext": True},
            json.dumps(body).replace('"cursor": null', '"cursor": "private detail", "cursor": null'),
        ):
            with self.subTest(reply=reply):
                await self._assert_rejected(reply)

    async def test_invalid_board_identifiers(self):
        for board_id in ("", " 42", "private detail", -2, 0, True, None, []):
            with self.subTest(board_id=board_id):
                await self._assert_rejected(_monday_board([SAM]), "identifier", {"boardId": board_id})
        self.assertEqual(self.calls_to("api.monday.com"), [])

    async def test_malformed_later_row_cannot_turn_into_a_partial_roster(self):
        body = _monday_board([SAM, BEN])
        items = body["data"]["boards"][0]["items_page"]["items"]
        row = items[-1]
        columns = row["column_values"]
        for bad in (
            None, [], {}, {**row, "name": None}, {**row, "name": " "}, {**row, "name": "bad\x00name"},
            {**row, "column_values": None}, {**row, "column_values": columns[1:]},
            {**row, "column_values": columns + [columns[0]]},
            {**row, "column_values": columns + [{"column": None, "text": "private detail"}]},
            {**row, "column_values": columns + [{"column": {"title": "Name"}, "text": "private detail"}]},
        ):
            with self.subTest(row=bad):
                items[-1] = bad
                await self._assert_rejected(body)
        items[-1] = row
        for column in columns[:6]:
            original = column["text"]
            for value in (None, 1, [], {}):
                with self.subTest(column=column["column"]["title"], value=value):
                    column["text"] = value
                    await self._assert_rejected(body)
            column["text"] = original

    async def test_invalid_roster_email_never_reaches_destinations(self):
        for email in ("", "  ", "private detail", "x@", "@example.com", "a b@example.com",
                      "x@@example.com", "a@example..com", "a/b@example.com", "a\n@example.com",
                      "c#team@example.com", "a?b@example.com",
                      ".x@example.com", "x.@example.com", "a..b@example.com", "x@-example.com",
                      "ben@-é.example", "ben@é-.example", "ben@test。-é.example", "ben@é_.example",
                      "x@xn--0.example", "x@sub.xn--0.example", "x@example-.com", "a%2Fb@example.com", "x@example.com.", "x@exam_ple.com",
                      f"{'a' * 65}@example.com", f"x@{'a' * 64}.example.com", "x@" + "a." * 125 + "com"):
            with self.subTest(email=email):
                await self._assert_rejected(_monday_board([SAM, replace(BEN, email=email)]))

    async def test_equivalent_domain_spellings_cannot_split_an_identity(self):
        for domain, alias in (("example.com", "example。com"), ("é.example", "xn--9ca.example")):
            with self.subTest(domain=domain):
                users = [replace(BEN, email="ben@" + domain), replace(SAM, email="ben@" + alias)]
                await self._assert_rejected(_monday_board(users))

    async def test_maximum_length_domain_label_is_accepted(self):
        self.roster = [replace(SAM, email=f"x@{'a' * 63}.example.com")]
        self.assertEqual(await self.activity("pull_from_monday", {}), self.roster)

    async def test_exact_repeats_preserve_valid_board_and_both_destinations(self):
        self.roster = ROSTER + [SAM, BEN]
        for _ in range(2):
            roster = await self.activity("pull_from_monday", {"boardId": 42})
            self.assertEqual(roster, ROSTER)
            await self.activity("push_to_gaggle", roster)
            await self.activity("push_to_aad", roster)
            self.assertEqual(self.writes_to(GRAPH) + self.writes_to(GAGGLE), [])
        self.assertEqual(self.boards_queried, [42, 42])
        self.assertIn("cursor", self.calls_to("api.monday.com")[0].json["query"])

    async def test_valid_name_change_reaches_both_destinations_without_membership_changes(self):
        renamed = replace(BEN, name="Benny Bass")
        self.roster = [renamed if u is BEN else u for u in ROSTER]
        paths = [
            f"/api/v3/group/{group}@gaggle.cantorinewyork.com/member/{BEN.email}"
            for group in ("active", "basses")
        ]
        for path in paths:
            self.route("POST", GAGGLE + path, None)
        self.route("PATCH", f"{GRAPH}/v1.0/users/id-ben", None)

        roster = await self.activity("pull_from_monday", {"boardId": 42})
        self.assertEqual(roster, self.roster)
        await self.activity("push_to_gaggle", roster)
        await self.activity("push_to_aad", roster)

        self.assertEqual(self.writes_to(GAGGLE), [("POST", path) for path in paths])
        for call in self.calls_to(GAGGLE, "POST"):
            self.assertEqual(call.json, {"email": BEN.email, "name": renamed.name})
        self.assertEqual(self.writes_to(GRAPH), [("PATCH", "/v1.0/users/id-ben")])
        self.assertEqual(self.calls_to(GRAPH, "PATCH")[0].json["displayName"], renamed.name)

    async def test_nonbreaking_space_in_roster_name_reaches_both_destinations(self):
        renamed = replace(BEN, name="Ben\u00a0Bass")
        self.roster = [renamed if u is BEN else u for u in ROSTER]
        paths = [
            f"/api/v3/group/{group}@gaggle.cantorinewyork.com/member/{BEN.email}"
            for group in ("active", "basses")
        ]
        for path in paths:
            self.route("POST", GAGGLE + path, None)
        self.route("PATCH", f"{GRAPH}/v1.0/users/id-ben", None)

        roster = await self.activity("pull_from_monday", {"boardId": 42})
        self.assertEqual(roster, self.roster)
        await self.activity("push_to_gaggle", roster)
        await self.activity("push_to_aad", roster)

        self.assertEqual(self.writes_to(GAGGLE), [("POST", path) for path in paths])
        for call in self.calls_to(GAGGLE, "POST"):
            self.assertEqual(call.json, {"email": BEN.email, "name": renamed.name})
        self.assertEqual(self.writes_to(GRAPH), [("PATCH", "/v1.0/users/id-ben")])
        self.assertEqual(self.calls_to(GRAPH, "PATCH")[0].json["displayName"], renamed.name)

    async def test_roster_survives_the_trip_between_activities(self):
        self.assertEqual(await self.activity("pull_from_monday", {}), ROSTER)
        self.assertEqual(self.boards_queried, [DEFAULT_BOARD])

    async def test_board_from_webhook(self):
        await self.activity("pull_from_monday", {"boardId": 42})
        self.assertEqual(self.boards_queried, [42])

    async def _assert_pull_rejected(self, response: web.Response, *private_values: str) -> None:
        self.route("POST", "api.monday.com/v2", response)
        payload = "{}"
        history = [_event(12), _event(0, Name=ORCHESTRATOR, Input=payload, Version=None)]
        context = MagicMock(wraps=DurableOrchestrationContext.from_json(_orchestration_context(history, payload)))
        steps = FUNCTIONS[ORCHESTRATOR].get_user_function().orchestrator_function(context)
        action = next(steps).actions.to_json()
        self.assertEqual(action["functionName"], "pull_from_monday")

        previous_calls = len(self.calls_to("api.monday.com", "POST"))
        with self.assertRaises(RuntimeError) as failure:
            await self._run_from_json(action["functionName"], action["input"])
        self.assertGreater(len(self.calls_to("api.monday.com", "POST")), previous_calls)
        if response.status != 200:
            self.assertIn(str(response.status), str(failure.exception))

        # After retries are exhausted, the orchestrator must fail before scheduling either push.
        with self.assertRaises(RuntimeError) as terminal:
            steps.throw(failure.exception)
        context.call_activity_with_retry.assert_called_once()
        context.call_activity.assert_not_called()

        for error in (failure.exception, terminal.exception):
            diagnostic = "".join(traceback.format_exception(error))
            for value in (SAM.name, SAM.email, *private_values):
                self.assertNotIn(value, diagnostic)

    async def test_http_error_with_partial_roster(self):
        response = web.json_response(_monday_board([SAM]), status=503, reason=BEN.email)
        await self._assert_pull_rejected(response, BEN.email)

    async def test_partial_content_with_plausible_roster(self):
        await self._assert_pull_rejected(web.json_response(_monday_board([SAM]), status=206))

    async def test_redirect_with_private_location(self):
        location = f"https://redirect.test/{TESS.email}"
        response = web.json_response(_monday_board([SAM]), status=302, headers={"Location": location})
        await self._assert_pull_rejected(response, TESS.email)

    async def test_graphql_errors_with_partial_roster(self):
        message = "Synthetic column lookup failure"
        body = _monday_board([SAM]) | {"errors": [{"message": message}]}
        await self._assert_pull_rejected(web.json_response(body), message)

    async def test_malformed_roster_collections(self):
        board = _monday_board([SAM])["data"]["boards"][0]
        for problem, boards in {
            "boards object": {},
            "missing board": [],
            "multiple boards": [board, board],
            "null board": [None],
            "null page": [{"items_page": None}],
            "items object": [{"items_page": {"items": {}}}],
            "items string": [{"items_page": {"items": ""}}],
            "null item": [{"items_page": {"items": [None]}}],
        }.items():
            with self.subTest(problem=problem):
                await self._assert_pull_rejected(web.json_response({"data": {"boards": boards}}))

    async def test_empty_items_array_without_errors_is_valid(self):
        self.route("POST", "api.monday.com/v2", _monday_board([]) | {"errors": []})
        self.assertEqual(await self.activity("pull_from_monday", {}), [])


class PushToAadTests(SyncTestCase):
    async def test_duplicate_new_singer_is_invited_and_added_to_groups_once(self):
        newbie = _user("New Comer", "Alto 1")
        self.route("POST", f"{GRAPH}/v1.0/invitations", {"invitedUser": {"id": "id-new"}})
        self.route("PATCH", f"{GRAPH}/v1.0/users/id-new", None)
        self.route("POST", f"{GRAPH}/v1.0/users/id-new/extensions", _extension(newbie))
        for group in ("active", "altos"):
            self.route("POST", f"{GRAPH}/v1.0/groups/id-{group}/members/$ref", None)

        await self.activity("push_to_aad", ROSTER + [newbie, newbie])

        self.assertEqual(
            self.writes_to(GRAPH),
            [
                ("PATCH", "/v1.0/users/id-new"),
                ("POST", "/v1.0/groups/id-active/members/$ref"),
                ("POST", "/v1.0/groups/id-altos/members/$ref"),
                ("POST", "/v1.0/invitations"),
                ("POST", "/v1.0/users/id-new/extensions"),
            ],
        )

    async def test_contradictory_invitation_prevents_all_follow_up_writes(self):
        newbie = _user("New Comer", "Alto 1")
        self.aad_users[BEN.email]["displayName"] = "Old Name"
        self.group_emails["active"].add("former@example.com")
        for reply in (
            {"invitedUser": {}},
            {"invitedUser": {"id": "id-new/other"}},
            {"invitedUser": {"id": "id-new"}, "error": {"message": "private detail"}},
            {"invitedUser": {"id": "id-new", "mail": SAM.email}},
            {"invitedUser": {"id": "id-new", "mail": "other@example.com"}},
            {"invitedUser": {"id": "id-new"}, "invitedUserEmailAddress": SAM.email},
            {"invitedUser": {"id": _user_id(SAM.email), "mail": newbie.email}},
        ):
            with self.subTest(reply=reply):
                self.calls.clear()
                self.route("POST", f"{GRAPH}/v1.0/invitations", reply)
                with self.assertRaises(RuntimeError) as failure:
                    await self.activity("push_to_aad", ROSTER + [newbie])
                self.assertNotIn("@", str(failure.exception))
                self.assertNotIn("id-", str(failure.exception))
                self.assertEqual(self.writes_to(GRAPH), [("POST", "/v1.0/invitations")])
                (invitation,) = self.calls_to(GRAPH, "POST")
                self.assertEqual(invitation.json["invitedUserEmailAddress"], newbie.email)

    async def test_invitation_cannot_reuse_id_of_directory_user_without_mail(self):
        self.aad_users["former@example.com"]["mail"] = None
        self.route("POST", f"{GRAPH}/v1.0/invitations", {"invitedUser": {"id": "ID-FORMER"}})
        with self.assertRaisesRegex(RuntimeError, "Conflicting directory identities"):
            await self.activity("push_to_aad", ROSTER + [_user("New Comer", "Alto 1")])
        self.assertEqual(self.writes_to(GRAPH), [("POST", "/v1.0/invitations")])

    async def test_invited_guests_cannot_share_a_directory_id(self):
        self.route("POST", f"{GRAPH}/v1.0/invitations", {"invitedUser": {"id": "id-shared"}})
        pending = ROSTER + [_user("New Comer", "Alto 1"), _user("Another Singer", "Bass 1")]
        with self.assertRaisesRegex(RuntimeError, "Conflicting directory identities"):
            await self.activity("push_to_aad", pending)
        self.assertEqual(self.writes_to(GRAPH), [("POST", "/v1.0/invitations")] * 2)

    async def test_direct_aad_missing_email_does_not_reconcile_a_subset(self):
        incomplete = [replace(u, email="") if u is SAM else u for u in ROSTER]
        self.aad_users[BEN.email]["displayName"] = "Old Name"
        await self.activity("push_to_aad", incomplete + [_user("New Comer", "Alto 1")])
        self.assertEqual(self.writes_to(GRAPH), [])

    async def test_direct_aad_push_rejects_ambiguous_or_empty_input(self):
        for roster in ([], ROSTER + [replace(BEN, email=BEN.email.upper(), voice_part="Tenor 1")]):
            with self.subTest(size=len(roster)):
                with self.assertRaises(RuntimeError):
                    await self.activity("push_to_aad", roster)
                with self.assertRaises(RuntimeError):
                    await msgraph_fns.sync_all_group_membership(roster)
                self.assertEqual(self.calls_to(GRAPH), [])

    async def test_bad_user_continuation_cannot_use_an_apparently_full_first_page(self):
        link = f"https://{GRAPH}/v1.0/users?$skiptoken=more"

        def users(call: Call):
            self._check_graph_auth(call)
            if "$skiptoken" in call.url.query:
                self.assertEqual(len(self.calls_to(GRAPH)), 2)
                return bad_page
            return {"value": list(self.aad_users.values()), "@odata.nextLink": link}

        self.route("GET", f"{GRAPH}/v1.0/users", users)
        for bad_page in (
            None, {}, "private detail", '{"value": [', {"value": None}, {"value": "invalid"},
            {"value": [], "error": {"message": "private detail"}}, {"value": [None]},
            {"value": [], "@odata.count": 99}, {"value": [], "@odata.nextLink": None},
            {"value": [], "@odata.nextLink": link}, {"value": [], "@odata.nextLink": link + "#fragment"},
            {"value": [], "@odata.nextLink": f"https://{GRAPH}/v1.0/groups?$skiptoken=other"},
            web.json_response({"value": []}, status=206), web.json_response({"value": []}, status=400),
        ):
            with self.subTest(page=bad_page):
                self.calls.clear()
                with self.assertRaises(RuntimeError) as failure:
                    await self.activity("push_to_aad", ROSTER + [_user("New Comer", "Alto 1")])
                self.assertNotIn("private detail", str(failure.exception))
                self.assertEqual(len(self.calls_to(GRAPH)), 2)
                self.assertEqual(self.writes_to(GRAPH) + self.writes_to(GAGGLE), [])

    async def test_invalid_directory_rows_prevent_account_and_membership_writes(self):
        original = self.aad_users["former@example.com"]
        self.aad_users[BEN.email]["displayName"] = "Old Name"
        for fields in (
            {"id": None}, {"id": ""}, {"id": 12}, {"id": " "}, {"id": " id-private"},
            {"id": "id-private "}, {"id": "id/private"}, {"id": "id?private"},
            {"id": _user_id(SAM.email).upper()}, {"mail": SAM.email.upper()},
            {"mail": " private@example.com"}, {"mail": []}, {"extensions": {}},
            {"mail": "private@@example.com"}, {"mail": "private@example..com"},
            {"extensions@odata.nextLink": "private detail"},
        ):
            with self.subTest(fields=fields):
                self.aad_users["former@example.com"] = {**original, **fields}
                with self.assertRaises(RuntimeError) as failure:
                    await self.activity("push_to_aad", ROSTER + [_user("New Comer", "Alto 1")])
                self.assertNotIn("private", str(failure.exception))
                self.assertEqual(self.writes_to(GRAPH) + self.writes_to(GAGGLE), [])

    async def test_unicode_space_in_off_roster_name_allows_membership_update(self):
        self.aad_users["former@example.com"]["displayName"] = "Former\u00a0Singer"
        self.group_emails["basses"].remove(BEN.email)
        add_path = "/v1.0/groups/id-basses/members/$ref"
        self.route("POST", GRAPH + add_path, None)

        await self.activity("push_to_aad", ROSTER)

        self.assertEqual(self.writes_to(GRAPH), [("POST", add_path)])

    async def test_missing_selected_name_cannot_trigger_attribute_updates(self):
        original = self.aad_users[SAM.email]
        without_name = {k: v for k, v in original.items() if k != "displayName"}
        for fields in (
            {}, {"displayName": None}, {"displayName": ""}, {"displayName": "  "},
            {"displayName": "\u00a0"}, {"displayName": "Sam\nSoprano"}, {"displayName": "Sam\x00Soprano"},
        ):
            with self.subTest(fields=fields):
                self.aad_users[SAM.email] = {**without_name, **fields}
                with self.assertRaisesRegex(RuntimeError, "^Missing display name in AAD user$"):
                    await self.activity("push_to_aad", ROSTER)
                self.assertEqual(self.writes_to(GRAPH), [])
                self.assertFalse(any(c.url.path.startswith("/v1.0/groups") for c in self.calls_to(GRAPH)))

    async def test_membership_only_query_accepts_just_user_keys(self):
        def keys(call: Call):
            self._check_graph_auth(call)
            self.assertCountEqual(call.url.query["$select"].split(","), ["id", "mail"])
            return {"value": [{"mail": u["mail"], "id": u["id"]} for u in self.aad_users.values()]}

        self.route("GET", f"{GRAPH}/v1.0/users", keys)
        await msgraph_fns.sync_all_group_membership(ROSTER)
        self.assertEqual(self.writes_to(GRAPH), [])
        self.assertEqual(sum(c.url.path == "/v1.0/users" for c in self.calls_to(GRAPH)), 1)

    async def test_equivalent_directory_domains_cannot_invite_or_remove(self):
        self.aad_users[SAM.email]["mail"] = "ben@bücher.example"
        self.aad_users[BEN.email]["mail"] = "ben@xn--bcher-kva.example"
        with self.assertRaises(RuntimeError):
            await self.activity("push_to_aad", ROSTER)
        self.assertEqual(self.writes_to(GRAPH), [])

    async def test_case_only_directory_difference_cannot_invite_or_remove(self):
        self.aad_users[SAM.email]["mail"] = SAM.email.upper()
        with self.assertRaisesRegex(RuntimeError, "Conflicting directory identities"):
            await self.activity("push_to_aad", ROSTER)
        self.assertEqual(self.writes_to(GRAPH), [])

    async def test_missing_managed_group_stops_pending_account_updates(self):
        self.aad_users[BEN.email]["displayName"] = "Old Name"
        self.route("GET", f"{GRAPH}/v1.0/groups", {"value": [{"id": "id-active", "mail": "active@example.com"}]})
        with self.assertRaisesRegex(RuntimeError, "Missing managed group"):
            await self.activity("push_to_aad", ROSTER + [_user("New Comer", "Alto 1")])
        self.assertEqual(self.writes_to(GRAPH), [])

    async def test_supplied_directory_mapping_cannot_override_identity_checks(self):
        ids = {email: user["id"] for email, user in self.aad_users.items()}
        for mapping in (
            {}, {**ids, SAM.email: "id/other"}, {**ids, SAM.email.upper(): "other"},
            {**ids, "former@example.com": _user_id(SAM.email).upper()},
        ):
            with self.subTest(size=len(mapping)):
                with self.assertRaises(RuntimeError):
                    await msgraph_fns.sync_all_group_membership(ROSTER, mapping)
                self.assertEqual(self.writes_to(GRAPH), [])

    async def test_no_writes_when_already_in_sync(self):
        await self.activity("push_to_aad", ROSTER)
        self.assertEqual(self.writes_to(GRAPH), [])

    async def test_new_singer_is_invited_and_added_to_groups(self):
        newbie = _user("New Comer", "Alto 1")
        self.route("POST", f"{GRAPH}/v1.0/invitations", {"invitedUser": {"id": "id-new"}})
        self.route("PATCH", f"{GRAPH}/v1.0/users/id-new", None)
        self.route("POST", f"{GRAPH}/v1.0/users/id-new/extensions", _extension(newbie))
        for group in ("active", "altos"):
            self.route("POST", f"{GRAPH}/v1.0/groups/id-{group}/members/$ref", None)

        await self.activity("push_to_aad", ROSTER + [newbie])

        self.assertCountEqual(
            self.writes_to(GRAPH),
            [
                ("POST", "/v1.0/invitations"),
                ("PATCH", "/v1.0/users/id-new"),
                ("POST", "/v1.0/users/id-new/extensions"),
                ("POST", "/v1.0/groups/id-active/members/$ref"),
                ("POST", "/v1.0/groups/id-altos/members/$ref"),
            ],
        )
        bodies = {(c.method, c.url.path): c.json for c in self.calls_to(GRAPH, "POST", "PATCH")}
        reference = {"@odata.id": f"https://{GRAPH}/v1.0/directoryObjects/id-new"}
        extension = bodies.pop(("POST", "/v1.0/users/id-new/extensions"))
        self.assertEqual({k: v for k, v in extension.items() if k in _extension(newbie)}, _extension(newbie))
        patch = bodies.pop(("PATCH", "/v1.0/users/id-new"))
        self.assertEqual(
            {k: v for k, v in patch.items() if k != "@odata.type"},
            {"displayName": "New Comer", "department": "Alto 1"},
        )
        self.assertEqual(
            bodies,
            {
                ("POST", "/v1.0/invitations"): {
                    "invitedUserEmailAddress": "new@example.com",
                    "invitedUserDisplayName": "New Comer",
                    "inviteRedirectUrl": "https://sync.cantorinewyork.com",
                    "sendInvitationMessage": False,
                },
                ("POST", "/v1.0/groups/id-active/members/$ref"): reference,
                ("POST", "/v1.0/groups/id-altos/members/$ref"): reference,
            },
        )

    async def test_changed_singer_is_patched_and_moved(self):
        moved = _user("Ben Bass", "Tenor 2", social_emails="Yes")
        self.route("PATCH", f"{GRAPH}/v1.0/users/id-ben", None)
        self.route("PATCH", f"{GRAPH}/v1.0/users/id-ben/extensions/{EXTENSION}", None)
        self.route("POST", f"{GRAPH}/v1.0/groups/id-tenors/members/$ref", None)
        self.route("POST", f"{GRAPH}/v1.0/groups/id-social/members/$ref", None)
        self.route("DELETE", f"{GRAPH}/v1.0/groups/id-basses/members/id-ben/$ref", None)

        await self.activity("push_to_aad", [moved if u is BEN else u for u in ROSTER])

        self.assertEqual(
            self.writes_to(GRAPH),
            [
                ("DELETE", "/v1.0/groups/id-basses/members/id-ben/$ref"),
                ("PATCH", "/v1.0/users/id-ben"),
                ("PATCH", f"/v1.0/users/id-ben/extensions/{EXTENSION}"),
                ("POST", "/v1.0/groups/id-social/members/$ref"),
                ("POST", "/v1.0/groups/id-tenors/members/$ref"),
            ],
        )
        patches = {c.url.path: c.json for c in self.calls_to(GRAPH, "PATCH")}
        self.assertEqual(patches["/v1.0/users/id-ben"]["department"], "Tenor 2")
        self.assertNotIn("displayName", patches["/v1.0/users/id-ben"])
        self.assertEqual(patches[f"/v1.0/users/id-ben/extensions/{EXTENSION}"]["social_emails"], "Yes")

    def _route_social_opt_in(self, patch_response: web.Response | None) -> None:
        self.roster[self.roster.index(BEN)] = replace(BEN, social_emails="Yes")
        self.route("PATCH", f"{GRAPH}/v1.0/users/id-ben/extensions/{EXTENSION}", patch_response)
        self.route("POST", f"{GRAPH}/v1.0/groups/id-social/members/$ref", None)

    async def test_failed_extension_patch_prevents_membership_writes(self) -> None:
        error = {"error": {"code": "Request_BadRequest", "message": "Invalid social preference"}}
        self._route_social_opt_in(web.json_response(error, status=400))

        with self.assertRaises(ODataError) as failure:
            await self.activity("push_to_aad", self.roster)

        self.assertEqual(failure.exception.response_status_code, 400)
        self.assertEqual(self.writes_to(GRAPH), [("PATCH", f"/v1.0/users/id-ben/extensions/{EXTENSION}")])
        (extension,) = self.calls_to(GRAPH, "PATCH")
        self.assertEqual(extension.json["social_emails"], "Yes")

    async def test_successful_extension_patch_adds_social_membership(self) -> None:
        self._route_social_opt_in(None)

        self.assertEqual(await self.activity("push_to_aad", self.roster), [])

        self.assertEqual(
            self.writes_to(GRAPH),
            [
                ("PATCH", f"/v1.0/users/id-ben/extensions/{EXTENSION}"),
                ("POST", "/v1.0/groups/id-social/members/$ref"),
            ],
        )
        extension, addition = self.calls_to(GRAPH, "PATCH", "POST")
        self.assertEqual(extension.json["social_emails"], "Yes")
        self.assertEqual(addition.json, {"@odata.id": f"https://{GRAPH}/v1.0/directoryObjects/id-ben"})

    async def test_departed_member_is_removed(self):
        self.group_emails["active"].add("former@example.com")
        self.route("DELETE", f"{GRAPH}/v1.0/groups/id-active/members/id-former/$ref", None)
        await self.activity("push_to_aad", ROSTER)
        self.assertEqual(self.writes_to(GRAPH), [("DELETE", "/v1.0/groups/id-active/members/id-former/$ref")])

    async def test_aad_logs_operations_without_roster_or_directory_details(self) -> None:
        newbie = _user("New Comer", "Alto 1")
        self.route("POST", f"{GRAPH}/v1.0/invitations", {"invitedUser": {"id": "id-new"}})
        self.route("PATCH", f"{GRAPH}/v1.0/users/id-new", None)
        self.route("POST", f"{GRAPH}/v1.0/users/id-new/extensions", _extension(newbie))
        for group in ("active", "altos"):
            self.route("POST", f"{GRAPH}/v1.0/groups/id-{group}/members/$ref", None)
        self.aad_users[SAM.email]["extensions"][0]["social_emails"] = ""
        self.route("PATCH", f"{GRAPH}/v1.0/users/id-sam/extensions/{EXTENSION}", None)
        self.group_emails["active"].add("former@example.com")
        self.route("DELETE", f"{GRAPH}/v1.0/groups/id-active/members/id-former/$ref", None)

        logs = await self._sync_logs("push_to_aad", ROSTER + [newbie])

        for group in EXPECTED_LISTS:
            self.assertNotIn(group.title(), logs)
        self.assertNotIn("former", logs)
        self.assertIn("Created AAD guest", logs)
        self.assertIn("Updated AAD user properties", logs)
        self.assertIn("Added AAD user extension", logs)
        self.assertIn("Updated AAD user extension", logs)
        self.assertIn("Added AAD group member", logs)
        self.assertIn("Removed AAD group member", logs)
        self.assertIn("Found 11 members in AAD group", logs)

    async def test_aad_logs_skip_reasons_without_names_or_addresses(self) -> None:
        no_email = replace(QUIET, name="Unnamed Singer", email="")
        self.every_list_emails.add("missing@example.com")

        logs = await self._sync_logs("push_to_aad", ROSTER + [no_email])

        self.assertIn("Skipping AAD user with no email address", logs)
        self.assertIn("Skipping AAD group addition because the user was not found", logs)
        self.assertEqual(self.writes_to(GRAPH), [])

    async def test_refuses_to_proceed_if_directory_looks_empty(self):
        self.aad_users = dict(list(self.aad_users.items())[:3])
        with self.assertRaisesRegex(RuntimeError, "Failed to query users"):
            await self.activity("push_to_aad", ROSTER)
        self.assertEqual(self.writes_to(GRAPH), [])


class PushToGaggleTests(SyncTestCase):
    def _url(self, group: str, suffix: str) -> str:
        return f"/api/v3/group/{group}@gaggle.cantorinewyork.com/{suffix}"

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self._patch(patch.multiple(gaggle_fns, TIMEOUT_SECONDS=0.5, RETRY_DELAYS_SECONDS=(0, 0)))

    def _misbehave(self, method: str, path: str, misbehavior: Any, times: int) -> None:
        """Makes the first few requests go wrong, before reverting to whatever was already routed"""
        normal = self.routes.get((method, GAGGLE + path))
        attempts = 0

        def handler(call: Call):
            nonlocal attempts
            attempts += 1
            if attempts <= times:
                return misbehavior()
            return normal(call) if callable(normal) else normal

        self.route(method, GAGGLE + path, handler)

    async def test_gaggle_logs_counts_operations_and_retries_without_member_details(self) -> None:
        del self.gaggle_names["active"][SAM.email]
        del self.gaggle_names["active"][TESS.email]
        self.gaggle_names["active"][BEN.email] = "Previous Name"
        self.gaggle_names["active"]["former@example.com"] = "Former Member"
        add = self._url("active", "members")
        update = self._url("active", f"member/{BEN.email}")
        remove = self._url("active", "member/former@example.com")
        self.route("PUT", GAGGLE + add, None)
        self.route("POST", GAGGLE + update, None)
        self.route("DELETE", GAGGLE + remove, None)
        self._misbehave("POST", update, lambda: web.Response(status=429), times=1)

        logs = await self._sync_logs("push_to_gaggle", ROSTER)

        self.assertNotIn("Previous Name", logs)
        self.assertNotIn("Former Member", logs)
        self.assertIn("Found 9 members in Gaggle group", logs)
        self.assertIn("Adding members to Gaggle group (count=2)", logs)
        self.assertIn("Updating Gaggle group member", logs)
        self.assertIn("Removing Gaggle group member", logs)
        self.assertIn("Gaggle POST failed (HTTP 429), retrying in 0s", logs)
        self.assertEqual(
            self.writes_to(GAGGLE),
            [("DELETE", remove), ("POST", update), ("POST", update), ("PUT", add)],
        )

    async def test_transport_retry_logs_exclude_exception_text(self) -> None:
        def timeout(request: httpx.Request) -> httpx.Response:
            raise httpx.ReadTimeout(f"Timeout for {BEN.name} at {request.url}")

        path = self._url("active", f"member/{BEN.email}")
        url = f"https://{GAGGLE}{path}"
        async with httpx.AsyncClient(transport=httpx.MockTransport(timeout)) as client:
            with self.assertLogs(level="INFO") as captured, self.assertRaises(httpx.ReadTimeout):
                await gaggle_fns._request(client, "DELETE", url)

        logs = self._assert_safe_application_logs(captured.records, [BEN])
        retry = "Gaggle DELETE failed (ReadTimeout), retrying in 0s"
        self.assertEqual(logs.count(retry), len(gaggle_fns.RETRY_DELAYS_SECONDS))

    async def test_hung_request_is_retried(self):
        del self.gaggle_names["altos"][ZOE.email]
        self.route("PUT", GAGGLE + self._url("altos", "members"), None)

        async def hang():
            await asyncio.sleep(1)

        self._misbehave("GET", self._url("altos", "members"), hang, times=1)
        await self.activity("push_to_gaggle", ROSTER)
        self.assertEqual(self.writes_to(GAGGLE), [("PUT", self._url("altos", "members"))])

    async def test_persistent_failure_is_reported_after_syncing_everything_else(self):
        self.gaggle_names["social"]["former@example.com"] = "Former Member"
        self.route("DELETE", GAGGLE + self._url("social", "member/former@example.com"), None)
        self._misbehave("GET", self._url("active", "members"), lambda: web.Response(status=503), times=99)

        with self.assertRaisesRegex(RuntimeError, "1 Gaggle update.*503.*active@"):
            await self.activity("push_to_gaggle", ROSTER)

        self.assertEqual(self.writes_to(GAGGLE), [("DELETE", self._url("social", "member/former@example.com"))])
        gets = [c for c in self.calls_to(GAGGLE, "GET") if "/active@" in c.url.path]
        self.assertEqual(len(gets), 3)

    def _route_active_members(self, status: int, payload: object) -> None:
        # These bulk additions should include only roster members.
        self.every_list_emails.clear()
        self.gaggle_names = {
            name: {user.email: user.name for user in users} for name, users in EXPECTED_LISTS.items()
        }
        self.route(
            "GET", GAGGLE + self._url("active", "members"), lambda call: web.json_response(payload, status=status)
        )

    async def _assert_rejected_membership(self, status: int, payload: object) -> None:
        self._route_active_members(status, payload)
        del self.gaggle_names["altos"][ZOE.email]
        self.route("PUT", GAGGLE + self._url("altos", "members"), None)

        with self.assertRaisesRegex(RuntimeError, "1 Gaggle update.*active"):
            await self.activity("push_to_gaggle", ROSTER)

        self.assertEqual(self.writes_to(GAGGLE), [("PUT", self._url("altos", "members"))])

    async def test_rejects_partial_membership_response(self) -> None:
        members = [
            {"email": SAM.email, "name": "Previous Name"},
            {"email": "former@example.com", "name": "Former Member"},
        ]
        await self._assert_rejected_membership(206, members)

    async def test_rejects_partial_page_with_duplicate_addresses(self) -> None:
        member = {"email": SAM.email, "name": SAM.name}
        await self._assert_rejected_membership(206, [member, member])

    async def test_rejects_empty_membership_object(self) -> None:
        await self._assert_rejected_membership(200, {})

    async def test_rejects_empty_membership_string(self) -> None:
        await self._assert_rejected_membership(200, "")

    async def test_empty_membership_array_allows_bulk_add(self) -> None:
        members: list[dict[str, str]] = []
        self._route_active_members(200, members)
        path = self._url("active", "members")
        self.route("PUT", GAGGLE + path, None)

        await self.activity("push_to_gaggle", ROSTER)

        self.assertEqual(self.writes_to(GAGGLE), [("PUT", path)])
        (put,) = self.calls_to(GAGGLE, "PUT")
        self.assertCountEqual(put.json, [{"email": u.email, "name": u.name} for u in EXPECTED_LISTS["active"]])

        members.extend(put.json)
        await self.activity("push_to_gaggle", ROSTER)
        self.assertEqual(self.writes_to(GAGGLE), [("PUT", path)])

    async def test_bad_request_is_not_retried(self):
        self._misbehave("GET", self._url("active", "members"), lambda: web.Response(status=401), times=99)
        with self.assertRaisesRegex(RuntimeError, "401"):
            await self.activity("push_to_gaggle", ROSTER)
        self.assertEqual(len([c for c in self.calls_to(GAGGLE, "GET") if "/active@" in c.url.path]), 1)

    async def test_removing_someone_already_gone_is_fine(self):
        path = self._url("active", "member/former@example.com")
        self.gaggle_names["active"]["former@example.com"] = "Former Member"
        self.route("DELETE", GAGGLE + path, lambda call: web.Response(status=404))
        await self.activity("push_to_gaggle", ROSTER)
        self.assertEqual(self.writes_to(GAGGLE), [("DELETE", path)])

    async def test_no_writes_when_already_in_sync(self):
        await self.activity("push_to_gaggle", ROSTER)
        self.assertEqual(self.writes_to(GAGGLE), [])
        self.assertEqual(len(self.calls_to(GAGGLE, "GET")), len(EMAIL_LISTS))

    async def test_add_and_remove(self):
        del self.gaggle_names["altos"][ZOE.email]
        self.gaggle_names["active"]["former@example.com"] = "Former Member"
        self.route("PUT", GAGGLE + self._url("altos", "members"), None)
        self.route("DELETE", GAGGLE + self._url("active", "member/former@example.com"), None)

        await self.activity("push_to_gaggle", ROSTER)

        self.assertEqual(
            self.writes_to(GAGGLE),
            [
                ("DELETE", self._url("active", "member/former@example.com")),
                ("PUT", self._url("altos", "members")),
            ],
        )
        (put,) = self.calls_to(GAGGLE, "PUT")
        self.assertEqual(put.json, [{"email": ZOE.email, "name": "Zoë Alto"}])

    async def test_changed_name_is_updated(self):
        self.gaggle_names["altos"][ZOE.email] = "Zoë Maiden-Name"
        path = self._url("altos", f"member/{ZOE.email}")
        self.route("POST", GAGGLE + path, None)

        await self.activity("push_to_gaggle", ROSTER)

        self.assertEqual(self.writes_to(GAGGLE), [("POST", path)])
        (post,) = self.calls_to(GAGGLE, "POST")
        self.assertEqual(post.json, {"email": ZOE.email, "name": "Zoë Alto"})

    async def test_name_update_encodes_member_address_as_one_segment(self) -> None:
        member = replace(QUIET, email="quinn#tag/one+%2F@example.com", social_emails="Yes")
        self.roster[self.roster.index(QUIET)] = member
        self.gaggle_names["social"][member.email] = "Previous Name"
        path = self._url("social", f"member/{member.email}")
        self.route("POST", GAGGLE + path, None)

        await self.activity("push_to_gaggle", self.roster)

        self.assertEqual(self.writes_to(GAGGLE), [("POST", path)])
        (post,) = self.calls_to(GAGGLE, "POST")
        self.assertEqual(post.url.raw_path, self._url("social", "member/quinn%23tag%2Fone%2B%252F%40example.com"))
        self.assertFalse(post.url.query)
        self.assertEqual(post.json, {"email": member.email, "name": member.name})

    async def test_removal_encodes_member_address_as_one_segment(self) -> None:
        email = "former?team=one/two#tag@example.com"
        self.gaggle_names["active"][email] = "Former Member"
        path = self._url("active", f"member/{email}")
        self.route("DELETE", GAGGLE + path, None)

        await self.activity("push_to_gaggle", ROSTER)

        self.assertEqual(self.writes_to(GAGGLE), [("DELETE", path)])
        (delete,) = self.calls_to(GAGGLE, "DELETE")
        self.assertEqual(delete.url.raw_path, self._url("active", "member/former%3Fteam%3Done%2Ftwo%23tag%40example.com"))
        self.assertFalse(delete.url.query)
        self.assertEqual(delete.body, b"")

    def _assert_name_update_attempts(self, path: str, attempts: int) -> None:
        self.assertEqual(self.writes_to(GAGGLE), [("POST", path)] * attempts)
        self.assertEqual(self.writes_to(GRAPH), [])
        posts = self.calls_to(GAGGLE, "POST")
        self.assertEqual(posts[0].json, {"email": ZOE.email, "name": ZOE.name})
        for retry in posts[1:]:
            self.assertEqual(retry.body, posts[0].body)

    async def test_rate_limited_name_update_succeeds_on_retry(self) -> None:
        self.gaggle_names["altos"][ZOE.email] = "Zoë Maiden-Name"
        path = self._url("altos", f"member/{ZOE.email}")
        self.route("POST", GAGGLE + path, None)
        self._misbehave("POST", path, lambda: web.Response(status=429), times=1)

        self.assertEqual(await self.activity("push_to_gaggle", ROSTER), [])

        self._assert_name_update_attempts(path, attempts=2)

    async def test_persistent_rate_limit_fails_name_update_after_three_attempts(self) -> None:
        self.gaggle_names["altos"][ZOE.email] = "Zoë Maiden-Name"
        path = self._url("altos", f"member/{ZOE.email}")
        self.route("POST", GAGGLE + path, lambda call: web.Response(status=429))

        with self.assertRaisesRegex(RuntimeError, "1 Gaggle update.*429.*altos@"):
            await self.activity("push_to_gaggle", ROSTER)

        self._assert_name_update_attempts(path, attempts=3)

    async def test_adds_only_synthetic_members_outside_the_roster(self) -> None:
        self.gaggle_names["altos"] = {ZOE.email: ZOE.name}
        path = self._url("altos", "members")
        self.route("PUT", GAGGLE + path, None)

        await self.activity("push_to_gaggle", ROSTER)

        (put,) = self.calls_to(GAGGLE, "PUT")
        self.assertTrue(all(member["email"].endswith("@example.com") for member in put.json))
        self.assertCountEqual(put.json, [{"email": email, "name": ""} for email in self.every_list_emails])

    async def test_names_missing_from_roster_are_not_erased(self):
        email = min(self.every_list_emails)
        self.gaggle_names["altos"][email] = "Named In Gaggle"
        await self.activity("push_to_gaggle", ROSTER)
        self.assertEqual(self.writes_to(GAGGLE), [])


class OrchestrationTests(SyncTestCase):
    def test_failed_pull_stops_before_either_push(self):
        context = MagicMock()
        steps = FUNCTIONS[ORCHESTRATOR].get_user_function().orchestrator_function(context)
        next(steps)
        with self.assertRaisesRegex(RuntimeError, "pull failed"):
            steps.throw(RuntimeError("pull failed"))
        context.call_activity_with_retry.assert_called_once()

    async def test_invalid_directory_stops_graph_after_gaggle_succeeds(self):
        del self.aad_users[SAM.email]["displayName"]
        self.gaggle_names["social"][SAM.email] = "Old Name"
        path = f"/api/v3/group/social@gaggle.cantorinewyork.com/member/{SAM.email}"
        self.route("POST", GAGGLE + path, None)

        context = MagicMock()
        context.get_input.return_value = {}
        steps = FUNCTIONS[ORCHESTRATOR].get_user_function().orchestrator_function(context)

        async def run_step(expected: str):
            activity, _, payload = context.call_activity_with_retry.call_args.args
            self.assertEqual(activity._function._name, expected)
            return await self.activity(expected, payload)

        next(steps)
        steps.send(await run_step("pull_from_monday"))
        steps.send(await run_step("push_to_gaggle"))
        with self.assertRaises(RuntimeError) as failure:
            await run_step("push_to_aad")
        with self.assertRaisesRegex(RuntimeError, "^Missing display name in AAD user$"):
            steps.throw(failure.exception)
        self.assertEqual(self.writes_to(GAGGLE), [("POST", path)])
        self.assertEqual(self.writes_to(GRAPH), [])

    async def test_full_sync(self):
        await self._run_sync({})
        self.assertEqual(self.writes_to(GRAPH) + self.writes_to(GAGGLE), [])

    async def test_full_sync_social_opt_out_removes_only_social_memberships(self) -> None:
        opted_out = replace(SAM, social_emails="")
        self.roster[self.roster.index(SAM)] = opted_out
        user_id = _user_id(SAM.email)
        extension_path = f"/v1.0/users/{user_id}/extensions/{EXTENSION}"
        graph_member = f"/v1.0/groups/id-social/members/{user_id}/$ref"
        gaggle_member = f"/api/v3/group/social@gaggle.cantorinewyork.com/member/{SAM.email}"
        self.route("PATCH", GRAPH + extension_path, None)
        self.route("DELETE", GRAPH + graph_member, None)
        self.route("DELETE", GAGGLE + gaggle_member, None)

        await self._run_sync({})

        self.assertEqual(self.writes_to(GRAPH), [("DELETE", graph_member), ("PATCH", extension_path)])
        self.assertEqual(self.writes_to(GAGGLE), [("DELETE", gaggle_member)])

        (extension,) = self.calls_to(GRAPH, "PATCH")
        body = extension.json
        optional_metadata = {"id": EXTENSION, "@odata.type": "#microsoft.graph.openTypeExtension"}
        expected = _extension(opted_out) | {k: v for k, v in optional_metadata.items() if k in body}
        self.assertEqual(body, expected)

    def test_one_destination_failing_does_not_stop_the_other(self):
        orchestrator = FUNCTIONS[ORCHESTRATOR].get_user_function().orchestrator_function
        context = MagicMock()
        steps = orchestrator(context)

        def pushed() -> str:
            return context.call_activity_with_retry.call_args.args[0]._function._name

        next(steps)
        steps.send(ROSTER)
        self.assertEqual(pushed(), "push_to_gaggle")
        steps.throw(Exception("Gaggle is down"))
        self.assertEqual(pushed(), "push_to_aad")
        with self.assertRaisesRegex(RuntimeError, "Gaggle is down"):
            steps.send([])


def _event(event_type: int, event_id: int = -1, **fields: Any) -> dict:
    timestamp = "2026-10-09T02:00:00.0000000Z"
    return {"EventType": event_type, "EventId": event_id, "IsPlayed": False, "Timestamp": timestamp, **fields}


def _orchestration_context(history: list[dict], payload: str) -> str:
    return json.dumps(
        {
            "history": history,
            "input": payload,
            "instanceId": "abc123",
            "isReplaying": False,
            "parentInstanceId": None,
            "upperSchemaVersion": 2,
        }
    )
