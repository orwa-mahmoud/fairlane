"""The admin page on its own, behind one user name and password."""

import base64
import hmac
import logging
import socket
from collections.abc import Collection
from contextlib import nullcontext
from dataclasses import dataclass, field
from http import HTTPStatus
from typing import Any, Final
from urllib.parse import urlunsplit

from fairlane.bootstrap.backends import WEB_SERVER
from fairlane.domain.jobs.entities import All
from fairlane.errors import ConfigurationError
from fairlane.sdk.client import Client
from fairlane.ui.access import Action
from fairlane.ui.app import fairlane_ui
from fairlane.ui.live import Live
from fairlane.ui.web import Application, Message, Receive, Request, Send, respond

logger = logging.getLogger("fairlane.ui")

SECONDS_TO_END_REQUESTS: Final = 3
"""How long a stopping server waits for open requests."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Admin:
    """The one user of the page. This user may do everything."""

    name: str
    password: str = field(repr=False)
    sees_data: bool = True
    """Whether the server ever sends what jobs were given, what they returned, the kept
    messages of their errors, and the texts a handler wrote in the progress and in a
    ``JobFailedError``."""

    def __post_init__(self) -> None:
        if not self.password:
            raise ConfigurationError("The admin page needs a password.")
        if not self.name or ":" in self.name:
            raise ConfigurationError("The admin's name cannot be empty or hold a colon.")

    async def guard(
        self, _request: Request, action: Action, _tenant: str | All | None, _owner: str | All | None
    ) -> str | None:
        refused = action is Action.VIEW_DATA and not self.sees_data
        return None if refused else self.name

    def is_named_by(self, authorization: str | None) -> bool:
        """Compare in constant time, so that an answer's delay tells nothing about the password."""
        wanted = base64.b64encode(f"{self.name}:{self.password}".encode())
        scheme, _, given = (authorization or "").partition(" ")
        return scheme.lower() == "basic" and hmac.compare_digest(given.strip().encode(), wanted)


@dataclass(frozen=True, slots=True)
class PasswordProtected:
    """Asks for the password before anything else, the page's own files included."""

    inside: Application
    admin: Admin

    async def __call__(self, scope: Message, receive: Receive, send: Send) -> None:
        if scope["type"] == "http":
            request = Request(scope)
            given = request.header("authorization")
            if not self.admin.is_named_by(given):
                if given is not None:
                    address = (scope.get("client") or ("an unknown address",))[0]
                    logger.warning("Refused a wrong name or password from %s", address)
                ask = (b"www-authenticate", b'Basic realm="Fairlane", charset="UTF-8"')
                message = {"error": "Log in with the name and the password of the admin."}
                await respond(send, HTTPStatus.UNAUTHORIZED, message, headers=[ask])
                return
        await self.inside(scope, receive, send)


def protected_page(
    client: Client,
    admin: Admin,
    *,
    disabled: Collection[Action | str] = (),
    live: Live = Live.POLL,
) -> Application:
    """Return the page and its API for one admin, for any server that speaks ASGI."""
    return PasswordProtected(
        fairlane_ui(client, guard=admin.guard, disabled=disabled, live=live), admin
    )


def open_socket(host: str, port: int) -> socket.socket:
    """Take the address before anything starts, so that a wrong one is reported at once."""
    if not host:  # The system would take it for every address.
        raise ConfigurationError("The host is empty. Use 0.0.0.0 to listen on every address.")
    try:
        (family, _, _, _, address), *_ = socket.getaddrinfo(
            host, port, type=socket.SOCK_STREAM, flags=socket.AI_PASSIVE
        )
        return socket.create_server(address[:2], family=family)
    except (OSError, OverflowError) as exc:
        raise ConfigurationError(f"{host} port {port} cannot be used: {exc}") from exc


def address_of(host: str, listening: socket.socket) -> str:
    """Return the address to open in a browser. Port 0 let the system choose the port."""
    port = listening.getsockname()[1]
    name = f"[{host}]" if ":" in host else host
    return urlunsplit(("http", f"{name}:{port}", "/", "", ""))


def web_server(application: Application) -> Any:
    """Prepare uvicorn's server. The caller stops it by setting ``should_exit``."""
    uvicorn = WEB_SERVER.load()
    server = uvicorn.Server(
        uvicorn.Config(
            application,
            log_config=None,
            access_log=False,
            lifespan="off",
            server_header=False,
            timeout_graceful_shutdown=SECONDS_TO_END_REQUESTS,
        )
    )
    # The command that runs the server listens for the signals, as it does for a worker.
    server.capture_signals = nullcontext
    return server
