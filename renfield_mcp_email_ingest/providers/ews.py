"""A read-only Exchange (EWS) mailbox.

For a mailbox somebody works in: it is never changed. This module issues only
FindItem and GetItem, which leave the read state alone; ``move_message`` and
``mark_seen`` just remember that a message is dealt with.

Two differences from IMAP follow from that:

* Exchange has no IDLE for a client like this, so the inbox is asked every
  ``poll_seconds``.
* Nothing on the server says what was handled. The memory is this process plus
  the backend, which judges an attachment once however often it is pushed. After
  a restart the last ``_LOOKBACK`` is offered again, never anything received
  before the mailbox's ``start_at``. Only ``list_between``, asked for by the
  owner, goes further back.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from ..config import Mailbox
from .base import MailboxProvider, MessageError, NewMessage

logger = logging.getLogger("renfield-mcp-email-ingest.ews")

_LOOKBACK = timedelta(days=14)
_CALL_TIMEOUT_S = 180
#: A message whose retries ran out (the model is down, say) comes back after this.
_GIVE_UP_PAUSE_S = 1800


def _ews_time(moment: datetime):
    from exchangelib import UTC, EWSDateTime

    utc = moment.astimezone(timezone.utc)
    return EWSDateTime(utc.year, utc.month, utc.day, utc.hour, utc.minute, utc.second, tzinfo=UTC)


class EwsProvider(MailboxProvider):
    can_catch_up = True

    def __init__(self, mailbox: Mailbox):
        super().__init__(mailbox.id)
        self._mailbox = mailbox
        self._account = None
        self._done: set[str] = set()
        self._not_before: dict[str, float] = {}
        self._connected = False
        self._last_error: str | None = None
        self._stopped = asyncio.Event()
        self.day_zone = ZoneInfo(mailbox.time_zone) if mailbox.time_zone else mailbox.start_at.tzinfo

    # -- blocking Exchange calls (run in a thread) --

    def _open(self):
        if self._account is None:
            from exchangelib import DELEGATE, NTLM, Account, Configuration, Credentials

            creds = self._mailbox.credentials()
            self._account = Account(
                creds.username,
                autodiscover=False,
                access_type=DELEGATE,
                config=Configuration(
                    service_endpoint=self._mailbox.url,
                    credentials=Credentials(creds.username, creds.password),
                    auth_type=NTLM,
                    max_connections=2,
                ),
            )
        return self._account

    def _since(self) -> datetime:
        return max(self._mailbox.start_at, datetime.now(timezone.utc) - _LOOKBACK)

    def _list(self) -> list[str]:
        return self._find(self._open().inbox, datetime_received__gte=_ews_time(self._since()))

    def _find(self, folder, **period) -> list[str]:
        ids = []
        found = folder.filter(has_attachments=True, **period).only("id", "changekey")
        for item in found.order_by("datetime_received"):
            if isinstance(item, Exception):
                raise item
            ids.append(item.id)
        return ids

    def _mail_folders(self) -> list:
        """Every folder of received mail, at any depth."""
        from exchangelib.folders import (
            Conflicts, DeletedItems, Drafts, JunkEmail, Outbox, SentItems, SyncIssues,
        )

        # The library also picks these classes by NAME, so ``is_distinguished`` has
        # to agree: somebody's own folder called "Drafts" is searched.
        left_out = (Conflicts, DeletedItems, Drafts, JunkEmail, Outbox, SentItems, SyncIssues)
        account = self._open()
        # The library keeps the tree for as long as the account lives.
        account.root.clear_cache()
        folders, waiting = [], [account.msg_folder_root]
        while waiting:
            for folder in waiting.pop().children:
                if isinstance(folder, left_out) and folder.is_distinguished:
                    continue  # with everything below it
                waiting.append(folder)
                if (folder.folder_class or "IPF.Note").startswith("IPF.Note"):
                    folders.append(folder)
        return folders

    def _find_between(self, folder, since: datetime, before: datetime) -> list[str]:
        return self._find(
            folder, datetime_received__gte=_ews_time(since), datetime_received__lt=_ews_time(before)
        )

    def _fetch_between(self, uid: str) -> bytes | None:
        from exchangelib.errors import ErrorServerBusy, ResponseMessageError

        try:
            return self._fetch(uid)
        except ErrorServerBusy:
            raise
        except ResponseMessageError as exc:
            raise MessageError(type(exc).__name__) from exc

    def _fetch(self, uid: str) -> bytes | None:
        from exchangelib.errors import ErrorItemNotFound, ErrorMimeContentConversionFailed

        item = next(iter(self._open().fetch(ids=[(uid, None)], only_fields=["mime_content"])))
        if isinstance(item, (ErrorItemNotFound, ErrorMimeContentConversionFailed)):
            # Gone, or a calendar format Exchange itself cannot turn into a mail.
            return None
        if isinstance(item, Exception):
            raise item
        raw = item.mime_content
        return raw if isinstance(raw, bytes) else (raw or "").encode() or None

    async def _call(self, func, *args):
        return await asyncio.wait_for(asyncio.to_thread(func, *args), _CALL_TIMEOUT_S)

    # -- MailboxProvider --

    async def connect(self) -> None:
        await self._call(lambda: self._open().inbox)

    async def start(self) -> None:
        """Nothing to hold open; the first listing connects."""

    async def stop(self) -> None:
        self._stopped.set()

    async def list_unseen(self) -> list[str]:
        """Messages with attachments in the window that are not dealt with yet."""
        try:
            ids = await self._call(self._list)
        except Exception as exc:
            was_ok = self._last_error is None
            self._connected, self._last_error = False, type(exc).__name__
            logger.warning("mailbox %s: listing failed: %s", self.mailbox_id, self._last_error)
            if was_ok and self._disconnect_hook is not None:
                await self._disconnect_hook(self.mailbox_id, self._last_error)
            raise
        self._connected, self._last_error = True, None
        present, now = set(ids), time.monotonic()
        self._done &= present
        self._not_before = {u: t for u, t in self._not_before.items() if u in present and t > now}
        return [u for u in ids if u not in self._done and u not in self._not_before]

    async def watch(self) -> AsyncIterator[NewMessage]:
        while not self._stopped.is_set():
            try:
                await asyncio.wait_for(self._stopped.wait(), self._mailbox.poll_seconds)
                return
            except asyncio.TimeoutError:
                pass
            try:
                uids = await self.list_unseen()
            except Exception:  # noqa: BLE001 - reported there; the next round tries again
                continue
            for uid in uids:
                yield NewMessage(uid)

    async def fetch_raw(self, uid: str) -> bytes | None:
        raw = await self._call(self._fetch, uid)
        if raw is None:
            self._done.add(uid)
        return raw

    async def list_between(self, since: datetime, before: datetime) -> tuple[int, list[str]]:
        # One call per folder: the time limit is for a call, not for the mailbox.
        folders, ids = await self._call(self._mail_folders), []
        for folder in folders:
            ids += await self._call(self._find_between, folder, since, before)
        return len(folders), ids

    async def fetch_between(self, uid: str) -> bytes | None:
        return await self._call(self._fetch_between, uid)

    async def move_message(self, uid: str, folder: str) -> None:
        self._done.add(uid)

    async def mark_seen(self, uid: str) -> None:
        self._done.add(uid)

    async def give_up(self, uid: str) -> bool:
        self._not_before[uid] = time.monotonic() + _GIVE_UP_PAUSE_S
        return True

    @property
    def connected(self) -> bool:
        return self._connected

    @property
    def last_error(self) -> str | None:
        return self._last_error
