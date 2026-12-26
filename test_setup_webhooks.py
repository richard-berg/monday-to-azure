import json
from contextlib import suppress
from io import StringIO
from unittest.mock import patch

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

    async def test_negative_limit_rejected_before_creation(self):
        with self.assertRaisesRegex(ValueError, "limit must be non-negative"):
            await setup_webhooks.create_webhooks("monday!", 42, "https://example.com/hook", limit=-1)
        self.assertEqual(self.created, [])

    async def test_cli_rejects_negative_limit_before_any_requests(self):
        with (
            patch("sys.argv", ["setup_webhooks.py", "create", "--limit", "-1"]),
            patch("sys.stderr", new_callable=StringIO) as stderr,
            self.assertRaises(SystemExit) as error,
        ):
            await setup_webhooks.main()
        self.assertEqual(error.exception.code, 2)
        self.assertIn("--limit must be non-negative", stderr.getvalue())
        self.assertEqual(self.calls, [])

    async def test_zero_limit_creates_nothing(self):
        ids = await setup_webhooks.create_webhooks("monday!", 42, "https://example.com/hook", limit=0)
        self.assertEqual(ids, [])
        self.assertEqual(self.created, [])

    async def test_positive_limit_creates_only_the_requested_prefix(self):
        ids = await setup_webhooks.create_webhooks("monday!", 42, "https://example.com/hook", limit=4)
        self.assertEqual(ids, ["1", "2", "3", "4"])
        self.assertEqual(
            [c["event"] for c in self.created],
            ["create_item", "item_deleted", "change_name", "change_specific_column_value"],
        )
        self.assertEqual(json.loads(self.created[3]["config"]), {"columnId": "id_Chorus Emails"})

    async def test_covers_everything_we_sync(self):
        key = await setup_webhooks.get_api_key()
        ids = await setup_webhooks.create_webhooks(key, 42, "https://example.com/hook")
        self.assertEqual(len(ids), 9)
        self.assertEqual(len(self.created), 9)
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

    async def test_creates_nothing_for_ambiguous_synced_columns(self):
        for titles in (["Voice_Part", *TITLES], [*TITLES, "Voice_Part"]):
            with self.subTest(titles=titles):
                self.titles = titles
                with self.assertRaisesRegex(RuntimeError, "ambiguous.*voice_part"):
                    await setup_webhooks.create_webhooks("monday!", 42, "https://example.com/hook")
                self.assertEqual(self.created, [])
                for call in self.calls_to("api.monday.com"):
                    self.assertNotRegex(call.json["query"], r"\b(mutation|create_webhook)\b")

    async def test_unrelated_duplicates_and_repeated_column_ids_leave_creation_unchanged(self):
        await setup_webhooks.create_webhooks("monday!", 42, "https://example.com/hook")
        expected = self.created.copy()
        self.assertEqual(len(expected), 9)

        for extra_title in ("NOTES", "Voice Part"):
            with self.subTest(extra_title=extra_title):
                self.titles = [*TITLES, extra_title]
                self.created.clear()
                await setup_webhooks.create_webhooks("monday!", 42, "https://example.com/hook")
                self.assertEqual(self.created, expected)

    async def _assert_no_mutations_on_column_error(self, *, graphql_error: bool = False, status: int = 200) -> None:
        column_reads: list[Call] = []

        def monday(call: Call):
            result = self._monday(call)
            query = call.json["query"]
            if "boards" in query and "columns" in query:
                column_reads.append(call)
                if graphql_error:
                    result["errors"] = [{"message": "Column lookup failed"}]
                return web.json_response(result, status=status)
            return result

        self.route("POST", "api.monday.com/v2", monday)
        # The safety check applies whether creation raises or returns.
        with suppress(Exception):
            await setup_webhooks.create_webhooks("monday!", 42, "https://example.com/hook")

        self.assertTrue(column_reads, "Expected a board column query")
        for call in self.calls_to("api.monday.com"):
            self.assertNotRegex(call.json["query"], r"\b(mutation|create_webhook)\b")
        self.assertEqual(self.created, [])

    async def test_creates_nothing_if_column_query_has_graphql_errors(self):
        await self._assert_no_mutations_on_column_error(graphql_error=True)

    async def test_creates_nothing_if_column_query_returns_503(self):
        await self._assert_no_mutations_on_column_error(status=503)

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
