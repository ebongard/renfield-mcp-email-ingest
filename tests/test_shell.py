"""The thin shells around the core: which tools the server offers, that it runs and stops the
watchers, and that the dry run only looks."""

import pytest

from renfield_mcp_email_ingest import scan, server
from renfield_mcp_email_ingest.config import Config, Mailbox

from .fakes import FakeProvider
from .msgbuild import build_message


def _config(*ids):
    return Config(
        renfield_url="http://r", ingest_token="t", allowed_extensions=("pdf",),
        mailboxes=tuple(Mailbox(id=i, host="h", username_env="A", password_env="B") for i in ids),
    )


async def test_every_tool_reaches_the_running_manager(monkeypatch):
    asked = []

    def answer(name):
        async def tool(reg, *args):
            asked.append((name, reg, args))
            return {"tool": name}
        return tool

    names = [tool.name for tool in await server.mcp.list_tools()]
    assert names == ["list_mailboxes", "list_unseen", "import_past_mail", "import_past_mail_status"]
    monkeypatch.setattr(server, "_manager", "manager")
    for name in names:
        monkeypatch.setattr(server.t, name, answer(name))
    await server.list_mailboxes()
    await server.list_unseen("a")
    await server.import_past_mail("2026-12-01", "2026-12-31")
    assert await server.import_past_mail_status("a") == {"tool": "import_past_mail_status"}
    assert asked == [
        ("list_mailboxes", "manager", ()),
        ("list_unseen", "manager", ("a",)),
        ("import_past_mail", "manager", ("2026-12-01", "2026-12-31", "")),
        ("import_past_mail_status", "manager", ("a",)),
    ]


async def test_no_tool_answers_before_the_watchers_run(monkeypatch):
    monkeypatch.setattr(server, "_manager", None)
    with pytest.raises(RuntimeError):
        await server.list_mailboxes()


async def test_the_watchers_are_stopped_even_when_the_server_breaks(monkeypatch):
    done = []

    class Manager:
        def __init__(self, config, notifier=None):
            done.append(len(config.mailboxes))

        async def start(self):
            done.append("start")

        async def stop(self):
            done.append("stop")

        def names(self):
            return ["a"]

    async def broken():
        done.append("serve")
        raise OSError("port in use")

    monkeypatch.setattr(server, "_manager", None)
    monkeypatch.setattr(server, "load_config", lambda: _config("a"))
    monkeypatch.setattr(server, "MailboxDaemonManager", Manager)
    monkeypatch.setattr(server.mcp, "run_streamable_http_async", broken)
    with pytest.raises(OSError):
        await server._serve()
    assert done == [1, "start", "serve", "stop"]


async def test_the_dry_run_says_what_would_be_pushed_and_changes_nothing(monkeypatch, capsys):
    mail = build_message(subject="Rechnung", attachments=[
        ("a.pdf", b"%PDF", "application", "pdf"), ("logo.png", b"x", "image", "png"),
    ])
    providers = []

    class Broken(FakeProvider):
        async def list_unseen(self):
            raise ConnectionError("no route")

    def make(mailbox, _renew):
        kind = Broken if mailbox.id == "down" else FakeProvider
        providers.append(kind({"1": mail}, unseen=["1"]))
        return providers[-1]

    monkeypatch.setattr(scan, "load_config", lambda: _config("a", "down"))
    monkeypatch.setattr(scan, "make_provider", make)
    assert await scan._run([]) == 0
    out = capsys.readouterr().out
    assert "[PUSH] a.pdf" in out and "[SKIP" in out and "ERROR: no route" in out
    assert all(p.moved == [] and p.seen == [] for p in providers)

    assert await scan._run(["nobody"]) == 0
    assert "unknown mailbox" in capsys.readouterr().out
    monkeypatch.setattr(scan, "load_config", lambda: _config())
    assert await scan._run([]) == 1
