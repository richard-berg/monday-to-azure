"""Test support: a stand-in for every remote service our code talks to.

Dependency upgrades are only validated if the real dependencies run.  So rather than
mocking SDK objects, we let httpx, msgraph, azure-identity, azure-keyvault, etc. build,
sign, send, and parse real HTTP -- and merely redirect their sockets to a local server.

Anything a test didn't explicitly route is an error, so tests can't touch production.
"""

import asyncio
import gc
import inspect
import json
import os
import time
from dataclasses import dataclass
from typing import Any, Callable, Union
from unittest import IsolatedAsyncioTestCase
from unittest.mock import patch
from urllib.parse import parse_qsl

import aiohttp
import httpx
import yarl
from aiohttp import web

IDENTITY_URL = "http://identity.test/msi/token"
IDENTITY_SECRET = "identity-header-secret"
VAULT_HOST = "cantorivault.vault.azure.net"


@dataclass(frozen=True)
class Call:
    method: str
    url: yarl.URL
    headers: dict[str, str]
    body: bytes

    @property
    def json(self) -> Any:
        return json.loads(self.body)

    @property
    def form(self) -> dict[str, str]:
        return dict(parse_qsl(self.body.decode(), keep_blank_values=True))


# What a route may return: a str/bytes body, something JSON-able, or a full Response
Reply = Union[str, bytes, dict, list, None, web.Response]
Handler = Callable[[Call], Reply]


class FakeCloudTestCase(IsolatedAsyncioTestCase):
    """Routes are keyed by (METHOD, "host/path"); values are a Reply, or a function Call -> Reply."""

    secrets: dict[str, str] = {}

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self.calls: list[Call] = []
        self.unexpected: list[str] = []
        self.leaks: list[str] = []
        asyncio.get_running_loop().set_exception_handler(self._on_loop_error)
        self.routes: dict[tuple[str, str], Union[Reply, Handler]] = {}
        self.route("GET", "identity.test/msi/token", self._issue_token)
        for name in self.secrets:
            self.route("GET", f"{VAULT_HOST}/secrets/{name}/", self._read_secret)

        # A TCPSite, rather than aiohttp's TestServer, because the latter's client-side
        # helpers would themselves go through the patched aiohttp session.
        runner = web.AppRunner(self._app())
        await runner.setup()
        self.addAsyncCleanup(runner.cleanup)
        await web.TCPSite(runner, "127.0.0.1", 0).start()
        self._port: int = runner.addresses[0][1]

        self._redirect_httpx()
        self._redirect_aiohttp()
        self._use_managed_identity()

    async def asyncTearDown(self) -> None:
        self.assertEqual(self.unexpected, [], "Code made requests that the test didn't expect")
        gc.collect()  # aiohttp reports unclosed sessions when they're garbage collected
        self.assertEqual(self.leaks, [], "Code leaked connections")
        await super().asyncTearDown()

    def _on_loop_error(self, loop: asyncio.AbstractEventLoop, context: dict) -> None:
        self.leaks.append(context["message"])

    def route(self, method: str, url: str, reply: Union[Reply, Handler]) -> None:
        self.routes[(method, url)] = reply

    def calls_to(self, host: str, *methods: str) -> list[Call]:
        return [c for c in self.calls if c.url.host == host and (not methods or c.method in methods)]

    def _app(self) -> web.Application:
        app = web.Application()
        app.router.add_route("*", "/{tail:.*}", self._serve)
        return app

    async def _serve(self, request: web.Request) -> web.Response:
        path, *query_string = request.raw_path.split("?", 1)
        path = path.replace("//", "/")  # some msgraph versions emit "/v1.0//users"; Graph doesn't mind
        query = "".join(f"?{q}" for q in query_string)
        call = Call(
            method=request.method,
            url=yarl.URL(f"https://{request.headers['Host']}{path}{query}", encoded=True),
            headers={k.lower(): v for k, v in request.headers.items()},
            body=await request.read(),
        )
        self.calls.append(call)
        key = (call.method, f"{call.url.host}{call.url.path}")
        if key not in self.routes:
            self.unexpected.append(" ".join(key))
            return web.json_response({"error": {"code": "NotRouted", "message": str(key)}}, status=400)
        reply = self.routes[key]
        if callable(reply):
            try:
                reply = reply(call)
                if inspect.isawaitable(reply):
                    reply = await reply
            except Exception as e:
                self.unexpected.append(f"{' '.join(key)}: {e!r}")
                return web.json_response({"error": {"code": "Rejected", "message": repr(e)}}, status=400)
        return _to_response(reply)

    def _redirect_httpx(self) -> None:
        original = httpx.AsyncHTTPTransport.handle_async_request
        port = self._port

        async def redirected(transport, request: httpx.Request) -> httpx.Response:
            real_url = request.url
            request.url = real_url.copy_with(scheme="http", host="127.0.0.1", port=port)
            try:
                return await original(transport, request)  # the Host header still has the real host
            finally:
                request.url = real_url

        self._patch(patch.object(httpx.AsyncHTTPTransport, "handle_async_request", redirected))

    def _redirect_aiohttp(self) -> None:
        original = aiohttp.ClientSession._request
        port = self._port

        async def redirected(session, method, str_or_url, **kwargs):
            real_url = yarl.URL(str_or_url)
            headers = dict(kwargs.pop("headers", None) or {})
            headers["Host"] = real_url.host
            url = real_url.with_scheme("http").with_host("127.0.0.1").with_port(port)
            return await original(session, method, url, headers=headers, **kwargs)

        self._patch(patch.object(aiohttp.ClientSession, "_request", redirected))

    def _use_managed_identity(self) -> None:
        """Authenticate the way Azure Functions does, not via the developer's own `az login`."""
        env = {k: v for k, v in os.environ.items() if not k.startswith(("AZURE_", "MSI_", "IDENTITY_"))}
        env.update(IDENTITY_ENDPOINT=IDENTITY_URL, IDENTITY_HEADER=IDENTITY_SECRET)
        self._patch(patch.dict(os.environ, env, clear=True))

    def _patch(self, patcher) -> None:
        patcher.start()
        self.addCleanup(patcher.stop)

    def _issue_token(self, call: Call) -> Reply:
        assert call.headers["x-identity-header"] == IDENTITY_SECRET
        resource = call.url.query["resource"]
        return {
            "access_token": f"token-for-{yarl.URL(resource).host}",
            "expires_on": str(int(time.time()) + 86400),
            "resource": resource,
            "token_type": "Bearer",
        }

    def _read_secret(self, call: Call) -> Reply:
        authorization = call.headers.get("authorization")
        if authorization is None:  # Key Vault clients discover how to authenticate from the first 401
            challenge = 'Bearer authorization="https://login.microsoftonline.com/tenant", resource="https://vault.azure.net"'
            return web.json_response({}, status=401, headers={"WWW-Authenticate": challenge})
        assert authorization == "Bearer token-for-vault.azure.net", authorization
        name = call.url.path.strip("/").split("/")[1]
        return {
            "value": self.secrets[name],
            "id": f"https://{VAULT_HOST}/secrets/{name}/version",
            "attributes": {"enabled": True},
        }


def _to_response(reply: Any) -> web.Response:
    if isinstance(reply, web.Response):
        return reply
    if reply is None:
        return web.Response(status=204)
    if isinstance(reply, bytes):
        return web.Response(body=reply)
    if isinstance(reply, str):
        return web.Response(text=reply, content_type="text/html")
    return web.json_response(reply)
