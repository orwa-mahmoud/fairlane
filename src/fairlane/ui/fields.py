"""Reads the fields of a request, and says which one is wrong."""

from collections.abc import Collection, Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from http import HTTPStatus
from typing import Final
from urllib.parse import parse_qsl

from fairlane.domain.jobs.entities import (
    ALL,
    MAX_KEY_LENGTH,
    All,
    validate_name,
    validate_owner,
    validate_tenant,
)
from fairlane.ui.access import Whose
from fairlane.ui.web import RequestError

LARGEST_NUMBER: Final = 2**63 - 1
"""The largest whole number that every database can compare with."""
LONGEST_AGE_DAYS: Final = 36_500
MOST_JOBS_AT_ONCE: Final = 100


@dataclass(frozen=True, slots=True, kw_only=True)
class ChosenJob:
    """A job as somebody saw it in a list."""

    id: str
    tenant: str | None
    generation: int


def _wrong(message: str) -> RequestError:
    return RequestError(HTTPStatus.BAD_REQUEST, message)


def _refuse_unknown(names: Collection[str], known: Collection[str]) -> None:
    """A misspelled field would otherwise change the meaning of a request without a word."""
    if unknown := sorted(set(names) - set(known)):
        raise _wrong(f"This request has no field {unknown[0]!r}.")


def _member[KindT: StrEnum](kind: type[KindT], name: str, value: object) -> KindT:
    if isinstance(value, str) and value in kind:
        return kind(value)
    raise _wrong(f"{name} must be one of: {', '.join(kind)}.")


class Query:
    """The fields in the address of a request."""

    def __init__(self, query: bytes, known: Collection[str]) -> None:
        self._values: dict[str, list[str]] = {}
        try:
            pairs = parse_qsl(query.decode("ascii"), keep_blank_values=True, errors="strict")
        except ValueError as exc:
            raise _wrong("The fields in the address are not valid.") from exc
        for name, value in pairs:
            self._values.setdefault(name, []).append(value)
        _refuse_unknown(self._values, known)

    def tenant(self) -> str | None:
        """Leaving it out means no tenant, never any tenant."""
        tenant = self._one("tenant")
        validate_tenant(tenant)
        return tenant

    def tenants(self) -> str | All | None:
        """Read one tenant or none, or ALL when ``all_tenants=true`` asks for it by name."""
        tenant, every = self.tenant(), self._one("all_tenants")
        if every is None:
            return tenant
        if every != "true" or tenant is not None:
            raise _wrong("Give either a tenant or all_tenants=true.")
        return ALL

    def owner(self) -> str | None:
        owner = self._one("owner")
        validate_owner(owner)
        return owner

    def whose(self) -> Whose:
        """Leaving the owner out means every owner, as it does in the client."""
        owner = self.owner()
        return Whose(self.tenants(), ALL if owner is None else owner)

    def text(self, name: str) -> str | None:
        value = self._one(name)
        if value is not None:
            validate_name(name, value, limit=MAX_KEY_LENGTH)
        return value

    def required(self, name: str) -> str:
        value = self.text(name)
        if value is None:
            raise _wrong(f"{name} is missing.")
        return value

    def number(self, name: str) -> int | None:
        value = self._one(name)
        if value is None:
            return None
        short = value.isdecimal() and len(value) <= len(str(LARGEST_NUMBER))
        if not short or not 1 <= int(value) <= LARGEST_NUMBER:
            raise _wrong(f"{name} must be a whole number from 1.")
        return int(value)

    def moment(self, name: str) -> datetime | None:
        value = self._one(name)
        if value is None:
            return None
        try:
            moment = datetime.fromisoformat(value)
        except ValueError:
            moment = None
        if moment is None or moment.tzinfo is None:
            raise _wrong(f"{name} must be a time with its zone, such as 2026-01-31T08:00:00Z.")
        return moment

    def member[KindT: StrEnum](self, name: str, default: KindT) -> KindT:
        value = self._one(name)
        return default if value is None else _member(type(default), name, value)

    def members[KindT: StrEnum](self, name: str, kind: type[KindT]) -> list[KindT]:
        """Read a field that may be repeated."""
        return list(
            dict.fromkeys(_member(kind, name, value) for value in self._values.get(name, []))
        )

    def _one(self, name: str) -> str | None:
        values = self._values.get(name, [])
        if len(values) > 1:
            raise _wrong(f"{name} is given more than once.")
        return values[0] if values else None


class Body:
    """The fields in the JSON object that a request sends."""

    def __init__(self, fields: Mapping[str, object], known: Collection[str]) -> None:
        _refuse_unknown(fields, known)
        self._fields = fields

    def text(self, name: str) -> str | None:
        """Leaving a text out, null and an empty input field all mean that none is given."""
        value = self._fields.get(name)
        if value is None or value == "":
            return None
        validate_name(name, value, limit=MAX_KEY_LENGTH)
        return str(value)

    def required(self, name: str) -> str:
        value = self.text(name)
        if value is None:
            raise _wrong(f"{name} is missing.")
        return value

    def number(self, name: str) -> int:
        value = self._fields.get(name)
        if type(value) is not int:
            raise _wrong(f"{name} must be a whole number.")
        return value

    def member[KindT: StrEnum](self, name: str, kind: type[KindT]) -> KindT:
        return _member(kind, name, self._fields.get(name))

    def jobs(self) -> list[ChosenJob]:
        listed = self._fields.get("jobs")
        if not isinstance(listed, list) or not 1 <= len(listed) <= MOST_JOBS_AT_ONCE:
            raise _wrong(f"jobs must be a list of 1 to {MOST_JOBS_AT_ONCE} jobs.")
        return [_chosen(each) for each in listed]

    def ages(self) -> dict[str, float | None]:
        """Read the given ages in days. Null keeps that kind of work for ever."""
        ages: dict[str, float | None] = {}
        for name, value in self._fields.items():
            if value is not None and not (
                isinstance(value, int | float)
                and not isinstance(value, bool)
                and 0 <= value <= LONGEST_AGE_DAYS
            ):
                raise _wrong(f"{name} must be a number of days from 0 to {LONGEST_AGE_DAYS}.")
            ages[name] = value
        return ages


def _chosen(listed: object) -> ChosenJob:
    if not isinstance(listed, dict):
        raise _wrong("Each job needs an id, a tenant and a generation.")
    fields = Body(listed, ("id", "tenant", "generation"))
    job_id, tenant = fields.text("id"), listed.get("tenant")
    if job_id is None:
        raise _wrong("Each job needs an id.")
    validate_tenant(tenant)
    return ChosenJob(id=job_id, tenant=tenant, generation=fields.number("generation"))
