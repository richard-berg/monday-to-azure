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
    return {"data": {"boards": [{"items_page": {"items": items}}]}}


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
