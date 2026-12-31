"""Interactive MCP tool implementations (mcp-free, so they're unit-testable).

Visibility: which mailboxes are configured + connected, and what is currently
UNSEEN (unprocessed) in a mailbox. These never drive the watch loop — that's
event-driven via IMAP IDLE. ``import_past_mail`` starts a one-time catch-up on a
past period (see ``catch_up.py``), ``import_past_mail_status`` reads its numbers.
"""

from __future__ import annotations

from datetime import date

from .catch_up import MAX_DAYS, CatchUp
from .daemon import MailboxDaemonManager


def _err(msg: str) -> dict:
    return {"error": msg}


async def list_mailboxes(reg: MailboxDaemonManager) -> dict:
    mailboxes = []
    for name in reg.names():
        p = reg.get(name)
        mailboxes.append(
            {
                "id": name,
                "connected": p.connected if p else False,
                "last_error": p.last_error if p else "unknown mailbox",
            }
        )
    return {"mailboxes": mailboxes}


async def list_unseen(reg: MailboxDaemonManager, mailbox: str) -> dict:
    provider = reg.get(mailbox)
    if provider is None:
        return _err(f"unknown mailbox: {mailbox!r}")
    uids = await provider.list_unseen()
    return {"mailbox": mailbox, "unseen_uids": uids, "count": len(uids)}


def _catch_up(reg: MailboxDaemonManager, mailbox: str) -> CatchUp | dict:
    """The mailbox's catch-up; without a name the only one there is."""
    known = reg.catch_ups()
    if mailbox in known:
        return known[mailbox]
    if not mailbox and len(known) == 1:
        return next(iter(known.values()))
    return _err(f"no such mailbox to catch up on, choose one of {sorted(known)}")


async def import_past_mail(
    reg: MailboxDaemonManager, first_day: str, last_day: str, mailbox: str = ""
) -> dict:
    try:
        first, last = date.fromisoformat(first_day), date.fromisoformat(last_day)
    except ValueError:
        return _err("first_day and last_day must be dates like 2026-12-01")
    if last < first or (last - first).days >= MAX_DAYS:
        return _err(f"the period must run forward and span at most {MAX_DAYS} days")
    run = _catch_up(reg, mailbox)
    if isinstance(run, dict):
        return run
    return {"started": run.start(first, last), **run.report()}


async def import_past_mail_status(reg: MailboxDaemonManager, mailbox: str = "") -> dict:
    run = _catch_up(reg, mailbox)
    return run if isinstance(run, dict) else run.report()
