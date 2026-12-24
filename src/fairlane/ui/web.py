"""Reads requests and writes answers for any server that speaks ASGI."""

import json
import logging
from collections.abc import Awaitable, Callable, Collection, MutableMapping
from dataclasses import dataclass
from http import HTTPMethod, HTTPStatus
from typing import Any, Final
from urllib.parse import quote, urlsplit

type Message = MutableMapping[str, Any]
type Receive = Callable[[], Awaitable[Message]]
type Send = Callable[[Message], Awaitable[None]]
type Application = Callable[[Message, Receive, Send], Awaitable[None]]

logger = logging.getLogger("fairlane.ui")

LARGEST_BODY: Final = 64 * 1024
"""The most bytes a request may send. Every body holds a few short fields."""

_HEADERS: Final = (
    (b"content-type", b"application/json"),
    (b"cache-control", b"no-store"),
    (b"x-content-type-options", b"nosniff"),
)
"""Answers are private, so nothing between the server and the page may keep one."""


class RequestError(Exception):
    """A request that is answered with a status and a sentence for the person who sent it."""

    def __init__(
        self, status: HTTPStatus, message: str, *, headers: Collection[tuple[bytes, bytes]] = ()
    ) -> None:
        super().__init__(message)
        self.status = status
        self.headers = headers


@dataclass(frozen=True, slots=True)
class Request:
    """What the browser sent, so that a guard can find out who is asking."""

    scope: Message
    """The ASGI scope. Frameworks build their own request from it, for example
    ``starlette.requests.Request(request.scope)``."""

    @property
    def method(self) -> str:
        """The HTTP method in capital letters."""
        return str(self.scope["method"])

    @property
    def path(self) -> str:
        """The path below the address that the application is mounted at."""
        path, mounted_at = str(self.scope["path"]), str(self.scope.get("root_path") or "")
        below = path.removeprefix(mounted_at)
        if below and not below.startswith("/"):
            below = path  # Some frameworks have already taken the address of the mount off.
        if below == "/" and not path_as_sent(self.scope).endswith(b"/"):
            return ""
        # Some frameworks end every path with a slash, and no address of the page has one.
        return below.rstrip("/") or below

    def header(self, name: str) -> str | None:
        """Return a header, whatever the case of its name, or None when it was not sent."""
        wanted = name.lower().encode("latin-1")
        values = [value for key, value in self.scope["headers"] if key.lower() == wanted]
        return b", ".join(values).decode("latin-1") if values else None


def path_as_sent(scope: Message) -> bytes:
    """Return the whole path as the browser wrote it."""
    return scope.get("raw_path") or quote(str(scope["path"])).encode()


def refuse_other_websites(request: Request, origins: Collection[str]) -> None:
    """Stop a request that a page of another website makes with the user's login.

    Browsers name the sending page in ``Sec-Fetch-Site`` or ``Origin``, and no page can change
    either. A program that is not a browser sends neither, and holds no login of a user.
    """
    origin = request.header("origin")
    if origin is not None and origin in origins:
        return
    relation = request.header("sec-fetch-site")
    if relation is not None:
        same = relation in ("same-origin", "none")
    else:
        same = origin is None or urlsplit(origin).netloc == (request.header("host") or "").lower()
    if not same:
        logger.warning(
            "Refused %s %s from the website %r, because the page is served as %r. If both are "
            "yours, let the proxy pass the Host header on, or name the website in origins.",
            request.method,
            request.path,
            origin,
            request.header("host"),
        )
        raise RequestError(HTTPStatus.FORBIDDEN, "Another website sent this request.")


async def read_body(request: Request, receive: Receive) -> dict[str, object]:
    """Read the JSON object that a request sends. A request without a body sends no fields."""
    if request.method == HTTPMethod.GET:
        return {}
    body = bytearray()
    more = True
    while more:
        message = await receive()
        if message["type"] == "http.disconnect":
            raise RequestError(HTTPStatus.BAD_REQUEST, "The request ended before it was complete.")
        body += message.get("body", b"")
        if len(body) > LARGEST_BODY:
            raise RequestError(
                HTTPStatus.REQUEST_ENTITY_TOO_LARGE, f"The limit is {LARGEST_BODY} bytes."
            )
        more = message.get("more_body", False)
    if not body:
        return {}
    try:
        fields = json.loads(body)
    except (ValueError, RecursionError) as exc:
        raise RequestError(HTTPStatus.BAD_REQUEST, "The body is not valid JSON.") from exc
    if not isinstance(fields, dict):
        raise RequestError(HTTPStatus.BAD_REQUEST, "The body must be a JSON object.")
    return fields


async def until_disconnected(receive: Receive) -> None:
    """Return when the browser has gone. The request has no body that is still wanted."""
    message = await receive()
    while message["type"] != "http.disconnect":
        message = await receive()


async def respond(
    send: Send,
    status: HTTPStatus,
    document: object,
    *,
    headers: Collection[tuple[bytes, bytes]] = (),
) -> None:
    """Send one JSON document."""
    body = json.dumps(document).encode()
    length = (b"content-length", str(len(body)).encode())
    await send(
        {
            "type": "http.response.start",
            "status": int(status),
            "headers": [*_HEADERS, length, *headers],
        }
    )
    await send({"type": "http.response.body", "body": body})
