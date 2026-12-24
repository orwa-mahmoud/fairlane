"""The application that a web framework mounts."""

import logging
from collections.abc import Collection
from dataclasses import dataclass
from http import HTTPStatus
from typing import Final
from urllib.parse import urlsplit

from fairlane.errors import (
    ConfigurationError,
    SchemaError,
    StoreError,
)
from fairlane.sdk.client import Client
from fairlane.sdk.documents import Document
from fairlane.ui.access import Access, Action, Guard, actions_named
from fairlane.ui.api import ROUTES, STATUS_OF, Call, Route
from fairlane.ui.fields import Body, Query
from fairlane.ui.live import Live, Stream
from fairlane.ui.page import page_files, send_file, send_to_folder
from fairlane.ui.web import (
    Application,
    Message,
    Receive,
    Request,
    RequestError,
    Send,
    read_body,
    refuse_other_websites,
    respond,
)

logger = logging.getLogger("fairlane.ui")

DATABASE_AWAY: Final = "The jobs cannot be read or changed at the moment. Try again in a minute."


def fairlane_ui(
    client: Client,
    *,
    guard: Guard,
    disabled: Collection[Action | str] = (),
    origins: Collection[str] = (),
    live: Live = Live.POLL,
) -> Application:
    """Return the admin page and its API as an ASGI application, to mount at your own address.

    The page is at that address, and the API is below ``api/``. The page's files hold no jobs, so
    they are sent to everybody. Everything about a job comes from the API.

    ``guard`` is asked before every action whether the user behind the request may take it. An
    error that it raises goes on to your framework, so it can also send a user to your login.

    ``disabled`` names actions that nobody may take, whatever the guard says, such as
    ``["change_schedule", "add_schedule", "run_schedule"]``. The page does not show them.

    Requests that a page of another website sends are refused. When your own pages have another
    address than the API, name theirs in ``origins``, such as ``https://app.example.com``. Your
    framework has to send the CORS headers that allow those pages to read the answers.

    ``live`` says how an open page learns about changes. ``Live.SSE`` keeps one connection open for
    each visible page. A server that stops waits for open connections, so give it a limit, for
    example ``uvicorn --timeout-graceful-shutdown 5``. The pages connect again by themselves.
    """
    for origin in origins:
        parts = urlsplit(origin)
        if origin != f"{parts.scheme}://{parts.netloc}" or not parts.scheme or not parts.netloc:
            raise ConfigurationError(
                f"{origin!r} is not an origin. Write it like https://app.example.com."
            )
    if live not in tuple(Live):
        raise ConfigurationError(f"live must be one of: {', '.join(Live)}.")
    return _AdminApi(client, guard, actions_named(disabled), frozenset(origins), Live(live))


@dataclass(frozen=True, slots=True)
class _AdminApi:
    client: Client
    guard: Guard
    disabled: frozenset[Action]
    origins: frozenset[str]
    live: Live

    async def __call__(self, scope: Message, receive: Receive, send: Send) -> None:
        if scope["type"] == "websocket":
            await receive()
            await send({"type": "websocket.close"})
            return
        if scope["type"] != "http":
            raise ValueError(f"The admin API does not serve {scope['type']!r}.")
        request = Request(scope)
        if not request.path:
            await send_to_folder(send, request)
            return
        try:
            if file := page_files().get(request.path):
                await send_file(send, request, file)
                return
            answer = await self._answer(request, receive)
        except RequestError as exc:
            await respond(send, exc.status, {"error": str(exc)}, headers=exc.headers)
        except tuple(STATUS_OF) as exc:
            status = next(status for kind, status in STATUS_OF.items() if isinstance(exc, kind))
            await respond(send, status, {"error": str(exc)})
        except StoreError as exc:
            logger.exception("%s %s could not use the database", request.method, request.path)
            # Time does not bring the tables. Somebody has to run the command that the error names.
            message = str(exc) if isinstance(exc, SchemaError) else DATABASE_AWAY
            await respond(send, HTTPStatus.SERVICE_UNAVAILABLE, {"error": message})
        else:
            if isinstance(answer, Stream):
                await answer.run(receive, send)
            else:
                await respond(send, HTTPStatus.OK, answer)

    async def _answer(self, request: Request, receive: Receive) -> Document | Stream:
        refuse_other_websites(request, self.origins)
        route = _route(request)
        query = Query(request.scope.get("query_string") or b"", route.query)
        body = Body(await read_body(request, receive), route.body)
        access = Access(self.guard, request, self.disabled)
        return await route.answer(
            Call(client=self.client, access=access, query=query, body=body, live=self.live)
        )


def _route(request: Request) -> Route:
    methods = ROUTES.get(request.path)
    if methods is None:
        raise RequestError(HTTPStatus.NOT_FOUND, "There is nothing at this address.")
    route = methods.get(request.method)
    if route is None:
        allowed = ", ".join(methods)
        raise RequestError(
            HTTPStatus.METHOD_NOT_ALLOWED,
            f"This address takes {allowed}.",
            headers=[(b"allow", allowed.encode())],
        )
    return route
