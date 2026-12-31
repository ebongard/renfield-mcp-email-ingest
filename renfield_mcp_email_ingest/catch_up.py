"""On request: offer the backend the mail of a past period, once.

The watcher of a read-only mailbox never looks at mail from before its
``start_at``. This is the owner's way to say "that month as well". Every
attachment takes the ordinary push, so the backend judges it, recognises what it
already holds and files the rest; nothing is decided here.

It runs in the background, since judging takes seconds per attachment, and
reports NUMBERS only. Senders, subjects and file names are written by strangers
and must not reach the assistant that asked.
"""

from __future__ import annotations

import asyncio
import logging
from collections import Counter
from datetime import date, datetime, time, timedelta

from .contract import IngestStatus
from .engine import MessageEngine
from .providers.base import MailboxProvider, MessageError
from .pusher import PushOutcome

logger = logging.getLogger("renfield-mcp-email-ingest.catch-up")

MAX_DAYS = 366

#: Tries per message, and how many messages in a row may fail to load without a
#: word from the server before the run gives up.
FETCH_ATTEMPTS = 3
MAX_LOST_IN_A_ROW = 3

#: For the assistant that asked: without it a model polls until its loop guard stops it.
WAIT = (
    "Runs in the background for several minutes. Do NOT ask for the status again now. Answer the "
    "user: the import is running, they can ask for its result in a few minutes."
)

#: What the counts mean; the keys of ``result`` in the answer.
IMPORTED = "newly_imported"
KNOWN = "already_imported"
REVIEW = "waiting_for_review"
PRIVATE = "private_invoice_not_imported"
NO_INVOICE = "no_invoice"
EARLIER = "invoice_decided_earlier_not_imported"
FAILED = "failed"
OPEN = "not_finished_try_again"
SKIPPED = "skipped_type_or_size"


def outcome_of(outcome: PushOutcome) -> str:
    """One attachment's answer in the words of the report."""
    if outcome.status == IngestStatus.INGESTED:
        return IMPORTED
    if outcome.status == IngestStatus.DUPLICATE:
        return KNOWN
    if outcome.status == IngestStatus.FAILED:
        return FAILED
    if outcome.status != IngestStatus.TRIAGED:
        return OPEN
    if outcome.document_id is not None:
        return KNOWN
    # The backend's verdict; one it did not name is not guessed at.
    return {
        "other": NO_INVOICE,
        "unsure": REVIEW,
        "no_recipient": REVIEW,
        "private": PRIVATE,
        "invoice": EARLIER,
        "credit_note": EARLIER,
    }.get(outcome.detail or "", OPEN)


class CatchUp:
    """The latest run for one mailbox. Kept in memory: after a restart it is
    simply asked for again, and the backend recognises what it already has."""

    def __init__(
        self,
        provider: MailboxProvider,
        engine: MessageEngine,
        *,
        max_attempts: int = 5,
        retry_base_seconds: float = 5.0,
    ):
        self._provider = provider
        self._engine = engine
        self._max_attempts = max_attempts
        self._retry_base = retry_base_seconds
        self._task: asyncio.Task | None = None
        self._first: date | None = None
        self._last: date | None = None
        self._state = "never_started"
        self._error: str | None = None
        self._folders = self._messages = self._done = self._unreadable = self._not_loaded = 0
        self._counts: Counter[str] = Counter()

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    def start(self, first: date, last: date) -> bool:
        """False: another run is still going and goes on unchanged."""
        if self.running:
            return False
        self._first, self._last = first, last
        self._state, self._error = "running", None
        self._folders = self._messages = self._done = self._unreadable = self._not_loaded = 0
        self._counts = Counter()
        self._task = asyncio.create_task(self._run(first, last))
        return True

    async def stop(self) -> None:
        if self._task is not None and self.running:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._state = "stopped"

    def report(self) -> dict:
        report: dict = {"state": self._state}
        if self._state == "running":
            report["next_step"] = WAIT
        if self._first is not None and self._last is not None:
            report |= {"first_day": self._first.isoformat(), "last_day": self._last.isoformat()}
            if self.running and not self._folders:
                # Zeros would read like a result.
                return report | {"progress": "still searching the mail folders"}
            report |= {
                "folders_searched": self._folders,
                "messages_with_attachments": self._messages,
                "messages_done": self._done,
                "messages_unreadable": self._unreadable,
                "messages_not_loaded_try_again": self._not_loaded,
                "attachments": dict(self._counts),
            }
        if self._error is not None:
            report["error"] = self._error
        return report

    async def _run(self, first: date, last: date) -> None:
        name = self._provider.mailbox_id
        try:
            zone = self._provider.day_zone
            since = datetime.combine(first, time.min, zone)
            before = datetime.combine(last + timedelta(days=1), time.min, zone)
            self._folders, uids = await self._provider.list_between(since, before)
            self._messages = len(uids)
            logger.info("mailbox %s: catching up on %d message(s)", name, len(uids))
            lost_in_a_row = 0
            for uid in uids:
                try:
                    raw = await self._fetch(uid)
                    lost_in_a_row = 0
                except Exception as exc:  # noqa: BLE001 - one message must not end the run
                    lost_in_a_row = 0 if isinstance(exc, MessageError) else lost_in_a_row + 1
                    if lost_in_a_row >= MAX_LOST_IN_A_ROW:
                        raise
                    reason = exc if isinstance(exc, MessageError) else type(exc).__name__
                    logger.warning("mailbox %s: a message could not be loaded: %s", name, reason)
                    self._not_loaded += 1
                    continue
                if raw is None:
                    self._unreadable += 1
                elif not await self._offer(raw):
                    self._state, self._error = "failed", "backend refused the ingest token"
                    return
                self._done += 1
            self._state = "finished"
            logger.info("mailbox %s: catch-up finished: %s", name, dict(self._counts))
        except Exception as exc:  # noqa: BLE001 - reported to whoever asks
            self._state, self._error = "failed", type(exc).__name__
            logger.warning("mailbox %s: catch-up failed: %s", name, type(exc).__name__)

    async def _fetch(self, uid: str) -> bytes | None:
        for attempt in range(1, FETCH_ATTEMPTS + 1):
            try:
                return await self._provider.fetch_between(uid)
            except Exception:  # noqa: BLE001 - the last one is the caller's
                if attempt == FETCH_ATTEMPTS:
                    raise
                await asyncio.sleep(self._retry_base * attempt)

    async def _offer(self, raw: bytes) -> bool:
        """Push one message's attachments until each is settled. False = fatal."""
        attachments, skipped = self._engine.accepted_attachments(raw)
        if skipped:
            self._counts[SKIPPED] += skipped
        settled: dict[str, str] = {}
        for attempt in range(self._max_attempts):
            if attempt:
                await asyncio.sleep(self._retry_base * 2 ** (attempt - 1))
            for parsed, attachment in attachments:
                if settled.get(attachment.sha256, OPEN) != OPEN:
                    continue
                outcome = await self._engine.push_attachment(parsed, attachment)
                if outcome.fatal:
                    return False
                settled[attachment.sha256] = outcome_of(outcome)
            if OPEN not in settled.values():
                break
        self._counts.update(settled.values())
        return True
