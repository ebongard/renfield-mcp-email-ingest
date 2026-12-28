"""Parse a raw RFC-822 message into its provenance headers + real attachments.

Pure stdlib (``email``), so it is fully unit-testable without an IMAP server —
the IMAP I/O is isolated in the provider; everything content-related lives here.

**Attachments only, skip inline IMAGES (decision #2).** A leaf part with a
filename is an attachment UNLESS it is an inline image — i.e. we skip a part only
when ``Content-Disposition: inline`` AND its main type is ``image`` (signatures,
logos, embedded HTML images = noise). We deliberately KEEP inline *documents*: a
real PDF/invoice is often sent ``Content-Disposition: inline; filename="x.pdf"``
(Apple Mail, many forwarders), and dropping those would silently lose the very
documents we exist to ingest. ``multipart/*`` containers and the text/html bodies
have no filename and are never attachments.
"""

from __future__ import annotations

import email
import hashlib
from dataclasses import dataclass
from email import policy
from email.message import EmailMessage
from html import unescape

_MAX_BODY_CHARS = 4000
_MAX_BODY_SOURCE_CHARS = 1_000_000


@dataclass(frozen=True)
class Attachment:
    filename: str
    content: bytes
    mime: str

    @property
    def sha256(self) -> str:
        return hashlib.sha256(self.content).hexdigest()


@dataclass(frozen=True)
class ParsedMessage:
    message_id: str  # RFC-822 Message-ID (fabricated from the body hash if absent)
    sender: str
    subject: str
    attachments: tuple[Attachment, ...]
    body: str = ""  # plain-text excerpt


def _decode_header(msg: EmailMessage, name: str) -> str:
    """A best-effort, exception-proof header read (RFC-2047 already handled by the
    ``default`` policy). Returns ``""`` for a missing/garbled header."""
    try:
        value = msg.get(name)
        return str(value).strip() if value is not None else ""
    except Exception:  # noqa: BLE001 - a malformed header must never crash ingest
        return ""


def _html_words(html: str) -> str:
    """The visible text of an HTML mail, in one linear pass: a stranger wrote it,
    and both regexes and ``html.parser`` go quadratic on markup built for that."""
    first, *pieces = html.split("<")
    words, hidden = [first], False
    for piece in pieces:
        tag, closed, text = piece.partition(">")
        name = tag[:7].lower()
        if name.startswith(("script", "style")):
            hidden = True
        elif name.startswith(("/script", "/style")):
            hidden = False
        if closed and not hidden:
            words.append(text)
    return unescape(" ".join(words))


def _body_text(msg: EmailMessage) -> str:
    """An excerpt of the mail text, HTML reduced to its words. Never raises."""
    try:
        part = msg.get_body(preferencelist=("plain", "html"))
        text = part.get_content()[:_MAX_BODY_SOURCE_CHARS] if part is not None else ""
        if part is not None and part.get_content_subtype() == "html":
            text = _html_words(text)
        return " ".join(text.split())[:_MAX_BODY_CHARS]
    except Exception:  # noqa: BLE001 - a malformed body must never cost the attachments
        return ""


def parse_message(raw: bytes) -> ParsedMessage:
    """Parse raw message bytes into :class:`ParsedMessage`. Never raises on a
    malformed message — returns whatever could be extracted (possibly no
    attachments)."""
    msg = email.message_from_bytes(raw, policy=policy.default)

    message_id = _decode_header(msg, "Message-ID")
    if not message_id:
        # Fabricate a STABLE id from the body hash so the backend's idempotency
        # ledger key (mailbox_id, message_id, sha) stays consistent across
        # re-pushes of the same message that happens to lack a Message-ID.
        message_id = f"<sha256:{hashlib.sha256(raw).hexdigest()}@no-message-id>"

    attachments: list[Attachment] = []
    for part in msg.walk():
        if part.is_multipart():
            continue
        filename = part.get_filename()
        if not filename:
            continue
        # Skip ONLY inline images (logos / signatures / embedded HTML images).
        # Keep inline documents (inline PDFs are common + are real attachments).
        if (
            (part.get_content_disposition() or "").lower() == "inline"
            and part.get_content_maintype() == "image"
        ):
            continue
        try:
            payload = part.get_payload(decode=True)
        except Exception:  # noqa: BLE001 - a single bad part must not lose the rest
            payload = None
        if not payload:
            continue
        attachments.append(
            Attachment(
                filename=filename.strip(),
                content=payload,
                mime=part.get_content_type() or "application/octet-stream",
            )
        )

    return ParsedMessage(
        message_id=message_id,
        sender=_decode_header(msg, "From"),
        subject=_decode_header(msg, "Subject"),
        attachments=tuple(attachments),
        body=_body_text(msg),
    )