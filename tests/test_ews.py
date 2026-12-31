"""The read-only Exchange provider, against an Exchange server faked over HTTP.
All mails are invented."""

import base64
import re
import threading
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest
from pydantic import ValidationError

from renfield_mcp_email_ingest.config import Config, Mailbox
from renfield_mcp_email_ingest.contract import AttachmentMove
from renfield_mcp_email_ingest.engine import MessageEngine
from renfield_mcp_email_ingest.providers.base import MessageError
from renfield_mcp_email_ingest.providers.ews import EwsProvider
from renfield_mcp_email_ingest.pusher import PushOutcome
from renfield_mcp_email_ingest.registry import make_provider

from .fakes import FakePusher
from .msgbuild import build_message

NS = (
    'xmlns:m="http://schemas.microsoft.com/exchange/services/2006/messages" '
    'xmlns:t="http://schemas.microsoft.com/exchange/services/2006/types"'
)
READ_ONLY = {"ConvertId", "GetFolder", "FindFolder", "FindItem", "GetItem"}
#: Exchange's own folders of the fake: id -> (parent, class, name as the server translates it).
WELL_KNOWN = {
    "root": ("", "", "Root"),
    "msgfolderroot": ("root", "IPF.Note", "Oberste Ebene"),
    "inbox": ("msgfolderroot", "IPF.Note", "Posteingang"),
    "deleteditems": ("msgfolderroot", "IPF.Note", "Gel\u00f6schte Elemente"),
    "sentitems": ("msgfolderroot", "IPF.Note", "Gesendet"),
    "junkemail": ("msgfolderroot", "IPF.Note", "Spam"),
    "calendar": ("msgfolderroot", "IPF.Appointment", "Kalender"),
}
OWN = {
    "sub": ("inbox", "IPF.Note", "Rechnungen"),
    "deep": ("sub", "IPF.Note", "2026"),
    "own": ("msgfolderroot", "IPF.Note", "Ablage"),
    "gone": ("deleteditems", "IPF.Note", "Alt"),
}


def _folder(fid: str) -> str:
    parent, cls, name = {**WELL_KNOWN, **OWN}[fid]
    tag = "CalendarFolder" if fid == "calendar" else "Folder"
    return (
        f'<t:{tag}><t:FolderId Id="{fid}" ChangeKey="k"/><t:ParentFolderId Id="{parent}" ChangeKey="k"/>'
        f"<t:FolderClass>{cls}</t:FolderClass><t:DisplayName>{name}</t:DisplayName></t:{tag}>"
    )
OK = PushOutcome(move=AttachmentMove.PROCESSED, status="triaged")
LATER = PushOutcome(move=AttachmentMove.LEAVE, http_status=503)


def _response(op: str, inner: str, code: str = "NoError") -> str:
    cls = "Success" if code == "NoError" else "Error"
    text = "" if code == "NoError" else "<m:MessageText>x</m:MessageText>"
    return (
        f'<?xml version="1.0" encoding="utf-8"?><s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/">'
        f'<s:Header><t:ServerVersionInfo MajorVersion="15" MinorVersion="1" MajorBuildNumber="2507" '
        f'MinorBuildNumber="6" Version="V2017_07_11" {NS}/></s:Header><s:Body><m:{op}Response {NS}>'
        f'<m:ResponseMessages><m:{op}ResponseMessage ResponseClass="{cls}">{text}'
        f"<m:ResponseCode>{code}</m:ResponseCode>{inner}</m:{op}ResponseMessage></m:ResponseMessages>"
        f"</m:{op}Response></s:Body></s:Envelope>"
    )


class FakeExchange:
    def __init__(self):
        self.mails: dict[str, bytes] = {}
        self.elsewhere: dict[str, dict[str, bytes]] = {}  # folder id -> mails
        self.unconvertible: set[str] = set()
        self.corrupt: set[str] = set()
        self.ops: list[str] = []
        self.searched: list[str] = []
        self.bodies: list[str] = []
        self.down = False
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                self.send_response(200)
                self.end_headers()

            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"])).decode()
                op = re.search(r"Body[^>]*><(?:\w+:)?(\w+)", body).group(1)
                fake.ops.append(op)
                fake.bodies.append(body)
                data = fake.answer(op, body).encode()
                self.send_response(500 if fake.down else 200)
                self.send_header("Content-Type", "text/xml; charset=utf-8")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        self.server = HTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_port}/EWS/Exchange.asmx"

    def answer(self, op: str, body: str) -> str:
        if self.down:
            return ""
        if op == "GetFolder":
            asked = re.findall(r'FolderId Id="([^"]+)"', body)
            messages = "".join(
                f'<m:GetFolderResponseMessage ResponseClass="Success"><m:ResponseCode>NoError</m:ResponseCode>'
                f"<m:Folders>{_folder(fid)}</m:Folders></m:GetFolderResponseMessage>"
                if fid in WELL_KNOWN or fid in OWN else
                '<m:GetFolderResponseMessage ResponseClass="Error"><m:MessageText>x</m:MessageText>'
                "<m:ResponseCode>ErrorFolderNotFound</m:ResponseCode></m:GetFolderResponseMessage>"
                for fid in asked
            )
            whole = _response(op, "")
            return re.sub(r"(<m:ResponseMessages>).*(</m:ResponseMessages>)", lambda m: m[1] + messages + m[2], whole)
        if op == "FindFolder":
            folders = "".join(_folder(fid) for fid in [*WELL_KNOWN, *OWN] if fid != "root")
            return _response(op, (
                f'<m:RootFolder TotalItemsInView="{len(WELL_KNOWN) + len(OWN) - 1}" IncludesLastItemInRange="true">'
                f"<t:Folders>{folders}</t:Folders></m:RootFolder>"
            ))
        if op == "ConvertId":  # exchangelib asks for the server version with it
            return _response(op, "")
        if op == "FindItem":
            folder = re.search(r'FolderId Id="([^"]+)"', body).group(1)
            self.searched.append(folder)
            mails = self.mails if folder == "inbox" else self.elsewhere.get(folder, {})
            items = "".join(
                f'<t:Message><t:ItemId Id="{i}" ChangeKey="ck"/></t:Message>' for i in mails
            )
            return _response(op, (
                f'<m:RootFolder TotalItemsInView="{len(mails)}" IncludesLastItemInRange="true">'
                f"<t:Items>{items}</t:Items></m:RootFolder>"
            ))
        if op == "GetItem":
            uid = re.search(r'ItemId Id="([^"]+)"', body).group(1)
            if uid in self.corrupt:
                return _response(op, "<m:Items/>", "ErrorCorruptData")
            if uid in self.unconvertible:
                return _response(op, "<m:Items/>", "ErrorMimeContentConversionFailed")
            mails = {**self.mails, **{k: v for m in self.elsewhere.values() for k, v in m.items()}}
            if uid not in mails:
                return _response(op, "<m:Items/>", "ErrorItemNotFound")
            mime = base64.b64encode(mails[uid]).decode()
            return _response(op, (
                f'<m:Items><t:Message><t:MimeContent CharacterSet="UTF-8">{mime}</t:MimeContent>'
                f'<t:ItemId Id="{uid}" ChangeKey="ck"/></t:Message></m:Items>'
            ))
        raise AssertionError(f"unexpected operation {op}")


@pytest.fixture
def exchange(monkeypatch):
    monkeypatch.setenv("T_USER", "alice@example.org")
    monkeypatch.setenv("T_PASS", "invented")
    fake = FakeExchange()
    yield fake
    fake.server.shutdown()


def _mailbox(**over) -> Mailbox:
    base = dict(
        id="alice", provider="ews", url="https://x/EWS/Exchange.asmx", username_env="T_USER",
        password_env="T_PASS", start_at=datetime.now(timezone.utc) - timedelta(days=1), send_body=True,
    )
    return Mailbox(**{**base, **over})


def _provider(exchange, **over) -> EwsProvider:
    mailbox = _mailbox(**over)
    object.__setattr__(mailbox, "url", exchange.url)  # plain http only in this test
    return EwsProvider(mailbox)


def _engine(provider, pusher, **over) -> MessageEngine:
    config = Config(renfield_url="http://r", ingest_token="t", allowed_extensions=("pdf",))
    return MessageEngine(
        config=config, mailbox=provider._mailbox, provider=provider, pusher=pusher,
        retry_base_seconds=0, **over,
    )


PDF = ("rechnung.pdf", b"%PDF invented", "application", "pdf")


async def test_mail_is_pushed_once_and_the_mailbox_is_left_alone(exchange):
    exchange.mails["AAMk1"] = build_message(attachments=[PDF])
    provider, pusher = _provider(exchange), FakePusher(OK)
    engine = _engine(provider, pusher)
    await engine._reconcile_unseen()
    await engine._reconcile_unseen()
    assert len(pusher.calls) == 1
    assert pusher.calls[0]["file_bytes"] == PDF[1]
    assert "body" in pusher.calls[0]
    assert set(exchange.ops) <= READ_ONLY
    assert provider.connected and provider.last_error is None


async def test_mail_without_a_usable_attachment_is_left_alone(exchange):
    exchange.mails["AAMk1"] = build_message(attachments=[("a.exe", b"x", "application", "octet-stream")])
    pusher = FakePusher(OK)
    engine = _engine(_provider(exchange), pusher)
    await engine._reconcile_unseen()
    await engine._reconcile_unseen()
    assert pusher.calls == [] and set(exchange.ops) <= READ_ONLY
    assert exchange.ops.count("GetItem") == 1


async def test_only_recent_mail_with_attachments_is_asked_for(exchange):
    await _provider(exchange, start_at="2020-01-01T00:00:00+01:00").list_unseen()
    find = next(b for b in exchange.bodies if "FindItem" in b)
    assert "HasAttachments" in find
    asked = datetime.fromisoformat(re.search(r'Value="(20[^"]+)"', find).group(1).replace("Z", "+00:00"))
    assert timedelta(days=13) < datetime.now(timezone.utc) - asked < timedelta(days=15)


async def test_start_at_is_never_undercut(exchange):
    start = datetime.now(timezone.utc) - timedelta(hours=1)
    assert _provider(exchange, start_at=start)._since() == start


async def test_retries_ran_out_then_offered_again_and_reported_once(exchange, monkeypatch):
    exchange.mails["AAMk1"] = build_message(attachments=[PDF])
    reports = []

    async def on_failed(*args):
        reports.append(args)

    provider, pusher = _provider(exchange), FakePusher(LATER)
    engine = _engine(provider, pusher, on_failed=on_failed, max_retries=1)
    await engine._reconcile_unseen()
    assert await provider.list_unseen() == []  # pausing
    provider._not_before = {}
    await engine._reconcile_unseen()
    assert len(pusher.calls) == 2 and len(reports) == 1


@pytest.mark.parametrize("gone", [True, False])
async def test_unreadable_message_is_dropped_not_retried(exchange, gone):
    exchange.mails["AAMk1"] = b"x"
    provider = _provider(exchange)
    assert await provider.list_unseen() == ["AAMk1"]
    if gone:
        exchange.mails.pop("AAMk1")
    else:
        exchange.unconvertible.add("AAMk1")
    assert await provider.fetch_raw("AAMk1") is None
    assert await provider.list_unseen() == []


async def test_outage_is_reported_once_and_recovers(exchange):
    provider, reports = _provider(exchange), []

    async def hook(*args):
        reports.append(args)

    provider.set_disconnect_hook(hook)
    exchange.mails["AAMk1"] = b"x"
    assert await provider.list_unseen() == ["AAMk1"]
    exchange.down = True
    for _ in range(2):
        with pytest.raises(Exception):  # noqa: B017 - any transport error
            await provider.list_unseen()
    assert len(reports) == 1 and not provider.connected
    exchange.down = False
    assert await provider.list_unseen() == ["AAMk1"] and provider.connected


@pytest.mark.parametrize("bad", [
    {"time_zone": "Europe/Nowhere"}, {"url": "http://x"}, {"start_at": None}, {"start_at": "2026-01-01T00:00:00"}, {"poll_seconds": 1},
])
def test_config_is_checked(bad):
    with pytest.raises(ValidationError):
        _mailbox(**bad)


def test_factory_and_imap_default():
    assert isinstance(make_provider(_mailbox()), EwsProvider)
    with pytest.raises(ValidationError):
        Mailbox(id="x", username_env="a", password_env="b")


def test_html_body_is_reduced_to_words():
    from renfield_mcp_email_ingest.attachments import parse_message

    raw = b"Content-Type: text/html; charset=utf-8\n\n<style>p{}</style><p>Gr&uuml;&szlig;e</p><SCRIPT>x</SCRIPT>"
    assert parse_message(raw).body == "Gr\u00fc\u00dfe"


@pytest.mark.parametrize("piece", ["<script ", "<", "<style>", "<!--", "<a b='", "&"])
def test_hostile_html_costs_no_time(piece):
    import time

    from renfield_mcp_email_ingest.attachments import parse_message

    raw = b"Content-Type: text/html; charset=utf-8\n\n" + piece.encode() * (5_000_000 // len(piece))
    started = time.monotonic()
    assert len(parse_message(raw).body) <= 4000
    assert time.monotonic() - started < 3


async def test_past_mail_comes_from_every_folder_of_received_mail(exchange):
    exchange.mails["A"] = build_message(attachments=[PDF])
    for folder in ("sub", "deep", "own", "gone", "deleteditems", "sentitems", "junkemail", "calendar"):
        exchange.elsewhere[folder] = {f"in-{folder}": build_message(attachments=[PDF])}
    provider = _provider(exchange, start_at="2026-12-28T17:00:00+01:00")
    since = datetime(2026, 12, 1, tzinfo=provider.day_zone)
    folders, ids = await provider.list_between(since, datetime(2027, 1, 1, tzinfo=provider.day_zone))
    assert sorted(ids) == ["A", "in-deep", "in-own", "in-sub"]
    assert folders == 4 and sorted(exchange.searched) == ["deep", "inbox", "own", "sub"]
    find = next(b for b in exchange.bodies if "FindItem" in b)
    assert "HasAttachments" in find
    assert re.findall(r'Value="(20[^"]+)"', find) == ["2026-11-30T23:00:00Z", "2026-12-31T23:00:00Z"]
    # The watcher knows nothing of it, and nothing was changed.
    assert await provider.fetch_between("in-own") is not None and provider._done == set()
    assert set(exchange.ops) <= READ_ONLY


async def test_a_day_begins_at_local_midnight_in_summer_too(exchange):
    provider = _provider(exchange, start_at="2026-12-28T17:00:00+01:00", time_zone="Europe/Berlin")
    zone = provider.day_zone
    await provider.list_between(datetime(2026, 7, 1, tzinfo=zone), datetime(2026, 8, 1, tzinfo=zone))
    find = next(b for b in exchange.bodies if "FindItem" in b)
    assert re.findall(r'Value="(20[^"]+)"', find) == ["2026-06-30T22:00:00Z", "2026-07-31T22:00:00Z"]


async def test_folders_are_looked_up_anew_and_not_judged_by_their_name(exchange, monkeypatch):
    provider = _provider(exchange)
    period = datetime(2026, 12, 1, tzinfo=timezone.utc), datetime(2027, 1, 1, tzinfo=timezone.utc)
    await provider.list_between(*period)
    # Made later by the mailbox's owner, with a name the library takes for Exchange's own.
    monkeypatch.setitem(OWN, "mine", ("msgfolderroot", "IPF.Note", "Drafts"))
    exchange.elsewhere["mine"] = {"in-mine": build_message(attachments=[PDF])}
    folders, ids = await provider.list_between(*period)
    assert folders == 5 and ids == ["in-mine"]


async def test_a_corrupt_message_is_told_from_an_outage(exchange):
    provider = _provider(exchange)
    exchange.corrupt.add("AAMk1")
    with pytest.raises(MessageError, match="ErrorCorruptData"):
        await provider.fetch_between("AAMk1")
