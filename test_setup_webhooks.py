import json

from aiohttp import web

import setup_webhooks
from fake_cloud import Call, FakeCloudTestCase

TITLES = [
    "Name", "Email", "Voice Part", "Chorus Emails", "Social Emails", "Section Leader", "Section Coordinator", "Notes"
]  # fmt: skip


class SetupWebhooksTests(FakeCloudTestCase):
    secrets = {"monday-api-key": "monday!"}

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self.titles = list(TITLES)
        self.created: list[dict] = []
        self.route("POST", "api.monday.com/v2", self._monday)

    def _monday(self, call: Call):
        assert call.headers["authorization"] == "monday!"
        if "create_webhook" in call.json["query"]:
            self.created.append(call.json["variables"])
            return {"data": {"create_webhook": {"id": str(len(self.created))}}}
        columns = [{"id": f"id_{t}", "title": t} for t in self.titles]
        return {"data": {"boards": [{"columns": columns}]}}

    async def test_covers_everything_we_sync(self):
        key = await setup_webhooks.get_api_key()
        ids = await setup_webhooks.create_webhooks(key, 42, "https://example.com/hook")
        self.assertEqual(len(ids), 9)
        self.assertEqual({(c["board"], c["url"]) for c in self.created}, {("42", "https://example.com/hook")})
        self.assertEqual(
            [c["event"] for c in self.created if c["config"] is None], ["create_item", "item_deleted", "change_name"]
        )
        self.assertEqual(
            {json.loads(c["config"])["columnId"] for c in self.created if c["config"]},
            {f"id_{t}" for t in TITLES} - {"id_Name", "id_Notes"},
        )

    async def test_creates_nothing_if_a_column_was_renamed(self):
        self.titles.remove("Voice Part")
        with self.assertRaisesRegex(RuntimeError, "voice_part"):
            await setup_webhooks.create_webhooks("monday!", 42, "https://example.com/hook")
        self.assertEqual(self.created, [])

    async def _assert_creation_stops_after_column_query(self):
        with self.assertRaises(RuntimeError):
            await setup_webhooks.create_webhooks("monday!", 42, "https://example.com/hook")
        calls = self.calls_to("api.monday.com")
        self.assertEqual(len(calls), 1)
        query = calls[0].json["query"]
        self.assertIn("columns", query)
        self.assertNotIn("create_webhook", query)

    async def test_rejects_complete_columns_with_graphql_errors(self):
        def partial_result(call: Call):
            return self._monday(call) | {"errors": [{"message": "Column lookup failed"}]}

        self.route("POST", "api.monday.com/v2", partial_result)
        await self._assert_creation_stops_after_column_query()

    async def test_rejects_complete_columns_with_http_503(self):
        def unavailable(call: Call):
            return web.json_response(self._monday(call), status=503)

        self.route("POST", "api.monday.com/v2", unavailable)
        await self._assert_creation_stops_after_column_query()

    async def test_reports_webhooks_that_were_not_deleted(self):
        def delete(call: Call):
            id = call.json["variables"]["id"]
            return {"data": {"delete_webhook": {"id": id} if id != "2" else None}}

        self.route("POST", "api.monday.com/v2", delete)
        with self.assertRaisesRegex(RuntimeError, "did not delete 2\\."):
            await setup_webhooks.delete_webhooks("monday!", ["1", "2", "3"])
        self.assertEqual(len(self.calls), 3)

    async def test_errors_are_raised(self):
        self.route("POST", "api.monday.com/v2", {"errors": [{"message": "Not authorized"}]})
        with self.assertRaisesRegex(RuntimeError, "Not authorized"):
            await setup_webhooks.delete_webhooks("monday!", ["1"])
