"""Messages that did not become a job, in portable SQL."""

import json
from base64 import b64decode, b64encode
from collections.abc import Sequence
from hashlib import sha256

from fairlane.domain.bridges.brokers import Delivery
from fairlane.domain.bridges.refusals import MessageRefusedError, RefusalReason, RefusedMessage
from fairlane.domain.jobs.entities import ALL, All
from fairlane.errors import DuplicateRowError
from fairlane.infrastructure.persistence.schema import from_micros
from fairlane.infrastructure.persistence.sql_base import (
    Row,
    Session,
    SqlBase,
    acting_for,
    for_tenant,
    only,
    tenant_name,
    tenant_value,
)


class RefusalQueries(SqlBase):
    """Keeps refused messages until an operator has decided about them."""

    async def refuse(
        self, intake: str, delivery: Delivery, refusal: MessageRefusedError, *, keep_content: bool
    ) -> None:
        message_id = _id(intake, delivery)
        tenant = tenant_value(refusal.tenant)
        headers = json.dumps(dict(delivery.headers) if keep_content else {})
        body = b64encode(delivery.body).decode() if keep_content else None

        async def work(session: Session) -> None:
            now = await self._now(session)
            known = await session.run(
                "UPDATE fairlane_refused_messages SET tenant = ?, reason = ?, detail = ?,"
                " refused_at = ?, try_again = 0 WHERE id = ?",
                tenant,
                refusal.reason.value,
                str(refusal),
                now,
                message_id,
            )
            if known:
                return
            await session.run(
                "INSERT INTO fairlane_refused_messages (id, intake, tenant, position, reason,"
                " detail, headers, body, refused_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                message_id,
                intake,
                tenant,
                delivery.position,
                refusal.reason.value,
                str(refusal),
                headers,
                body,
                now,
            )

        with acting_for(ALL):
            try:
                await self._transact(work)
            except DuplicateRowError:
                return  # The broker gave the message to two intakes, and the other was first.

    @for_tenant
    async def refused_messages(
        self, *, tenant: str | All | None, intake: str | None, before: int | None, limit: int
    ) -> Sequence[RefusedMessage]:
        condition, values = only(tenant=tenant, intake=intake)
        if before is not None:
            condition, values = condition + " AND sequence < ?", [*values, before]
        return await self._messages(condition, values, "sequence DESC", limit)

    async def messages_to_try(self, intake: str, *, limit: int) -> Sequence[RefusedMessage]:
        condition = " AND intake = ? AND try_again = 1"
        with acting_for(ALL):
            return await self._messages(condition, [intake], "sequence", limit)

    @for_tenant
    async def try_message_again(self, message_id: str, *, tenant: str | None) -> bool:
        return await self._change(
            "UPDATE fairlane_refused_messages SET try_again = 1"
            " WHERE id = ? AND tenant = ? AND body IS NOT NULL",
            message_id,
            tenant,
        )

    @for_tenant
    async def forget_message(self, message_id: str, *, tenant: str | None) -> bool:
        return await self._change(
            "DELETE FROM fairlane_refused_messages WHERE id = ? AND tenant = ?",
            message_id,
            tenant,
        )

    async def _messages(
        self, condition: str, values: Sequence[object], order: str, limit: int
    ) -> list[RefusedMessage]:
        find = ("SELECT * FROM fairlane_refused_messages WHERE 1 = 1", condition, " ORDER BY ")
        statement = "".join((*find, order, " LIMIT ?"))
        rows = await self._look(lambda session: session.rows(statement, *values, limit))
        return [_message(row) for row in rows]

    async def _change(self, statement: str, message_id: str, tenant: str | None) -> bool:
        async def work(session: Session) -> bool:
            return await session.run(statement, message_id, tenant_value(tenant)) == 1

        return await self._transact(work)


def _id(intake: str, delivery: Delivery) -> str:
    """Name a message, so that the same one is kept once when it comes again."""
    digest = sha256(json.dumps([intake, delivery.position]).encode())
    digest.update(delivery.body)
    return digest.hexdigest()


def _message(row: Row) -> RefusedMessage:
    return RefusedMessage(
        sequence=row["sequence"],
        id=row["id"],
        intake=row["intake"],
        position=row["position"],
        tenant=tenant_name(row["tenant"]),
        reason=RefusalReason(row["reason"]),
        detail=row["detail"],
        body=None if row["body"] is None else b64decode(row["body"]),
        headers=json.loads(row["headers"]),
        refused_at=from_micros(row["refused_at"]),
        try_again=bool(row["try_again"]),
    )
