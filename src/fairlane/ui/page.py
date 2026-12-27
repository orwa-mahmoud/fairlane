"""Serves the page: one HTML document and the files of the web component."""

from dataclasses import dataclass
from functools import cache
from hashlib import sha256
from http import HTTPMethod, HTTPStatus
from importlib.resources import files
from typing import Final

from fairlane.ui.web import Request, RequestError, Send, path_as_sent

CONTENT_TYPES: Final = {
    ".html": b"text/html; charset=utf-8",
    ".css": b"text/css; charset=utf-8",
    ".js": b"text/javascript; charset=utf-8",
}
_POLICY: Final = (
    b"default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; "
    b"img-src data:; base-uri 'none'; form-action 'none'; frame-ancestors 'self'"
)
"""The page loads its own files, calls its own API, and is shown in no other website."""


@dataclass(frozen=True, slots=True)
class File:
    content: bytes
    kind: bytes
    tag: bytes


@cache
def page_files() -> dict[str, File]:
    """Read every file of the page once, by its address. No other file can be asked for."""
    here = files("fairlane.ui")
    found = {"/": here / "index.html", "/page/index.css": here / "index.css"}
    found |= {f"/page/{module.name}": module for module in (here / "page").iterdir()}
    served = {}
    for address, file in found.items():
        kind = CONTENT_TYPES.get(f".{file.name.rpartition('.')[2]}")
        if kind is not None:
            content = file.read_bytes()
            tag = f'"{sha256(content).hexdigest()[:32]}"'.encode()
            served[address] = File(content, kind, tag)
    return served


async def send_file(send: Send, request: Request, file: File) -> None:
    """Send a file, or say that the browser's copy is still right."""
    if request.method not in (HTTPMethod.GET, HTTPMethod.HEAD):
        raise RequestError(HTTPStatus.METHOD_NOT_ALLOWED, "This address takes GET and HEAD.")
    known = (request.header("if-none-match") or "").encode()
    status = HTTPStatus.NOT_MODIFIED if known == file.tag else HTTPStatus.OK
    headers = [
        (b"content-type", file.kind),
        (b"content-security-policy", _POLICY),
        (b"x-content-type-options", b"nosniff"),
        (b"referrer-policy", b"no-referrer"),
        (b"cache-control", b"no-cache"),
        (b"etag", file.tag),
    ]
    if status is HTTPStatus.OK:
        headers.append((b"content-length", str(len(file.content)).encode()))
    await send({"type": "http.response.start", "status": int(status), "headers": headers})
    wanted = status is HTTPStatus.OK and request.method == HTTPMethod.GET
    await send({"type": "http.response.body", "body": file.content if wanted else b""})


async def send_to_folder(send: Send, request: Request) -> None:
    """Add the slash that the page's own addresses start from, whatever stands in front of it."""
    last = path_as_sent(request.scope).rpartition(b"/")[2]
    headers = [(b"location", last + b"/"), (b"content-length", b"0")]
    status = int(HTTPStatus.TEMPORARY_REDIRECT)
    await send({"type": "http.response.start", "status": status, "headers": headers})
    await send({"type": "http.response.body", "body": b""})
