"""YYDS tempmail (maliapi.215.im) — OTP inbox provider.

Interface: random_address / create_mailbox / fetch_messages / wait_for_otp.

API:
  POST /v1/accounts       {"localPart", "domain"}   (X-API-Key header)
  GET  /v1/messages?address=...
  GET  /v1/messages/{id}  -> full body
"""
from __future__ import annotations

import os
import re
import secrets
import string
import time
import urllib.parse
import urllib.request

API = "https://maliapi.215.im/v1"
DOMAIN = "aigts.top"          # REQUIRED — only domain receiving OTPs
KEY_FILE = os.environ.get("YYDS_KEY_FILE") or os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "..", "yyds_api_key.txt")

_OTP_RE = re.compile(r"\b(\d{6})\b")
_HEX_COLOR_RE = re.compile(r"#([0-9a-fA-F]{6})\b")

_api_key: str | None = None


def _key() -> str:
    global _api_key
    if _api_key is None:
        _api_key = open(KEY_FILE, encoding="utf-8").read().strip()
    return _api_key


def _request(path: str, method: str = "GET", payload: bytes | None = None,
             query: dict | None = None) -> dict:
    url = f"{API}{path}"
    if query:
        url += "?" + urllib.parse.urlencode(query)
    req = urllib.request.Request(url, data=payload, method=method, headers={
        "X-API-Key": _key(),
        "Content-Type": "application/json",
        "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) novabox/1.0",
    })
    with urllib.request.urlopen(req, timeout=20) as r:
        import json
        return json.loads(r.read().decode())


def random_address() -> str:
    prefix = "".join(secrets.choice(string.ascii_lowercase + string.digits)
                     for _ in range(10))
    return f"{prefix}@{DOMAIN}"


def create_mailbox(address: str) -> str:
    """Register local part so the YYDS worker accepts mail for it."""
    local = address.split("@")[0]
    body = f'{{"localPart": "{local}", "domain": "{DOMAIN}"}}'.encode()
    try:
        resp = _request("/accounts", method="POST", payload=body)
    except Exception:
        # account may already exist from a previous run — treat as OK
        return address
    if not resp.get("success"):
        raise RuntimeError(f"yyds create failed: {str(resp)[:120]}")
    return address


def fetch_messages(address: str) -> list[dict]:
    """Return messages newest-first with extracted fields."""
    resp = _request("/messages", query={"address": address})
    raw = (resp.get("data") or {}).get("messages", []) or []
    out = []
    for m in raw:
        out.append({
            "id": m.get("id"),
            "subject": m.get("subject", ""),
            "from": m.get("from", ""),
            "time": m.get("receivedAt") or m.get("time") or "",
        })
    return out


def _read_body(msg_id) -> str:
    resp = _request(f"/messages/{msg_id}")
    data = resp.get("data") or {}
    return data.get("text") or data.get("html") or ""


def _extract_otp(msg: dict, body: str) -> str | None:
    """First 6-digit run in body, excluding CSS hex colors."""
    masked = _HEX_COLOR_RE.sub(" ", body)
    m = _OTP_RE.search(masked)
    return m.group(1) if m else None


def wait_for_otp(address: str, timeout: int) -> str:
    """Poll the YYDS inbox until a 6-digit code appears."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            for msg in fetch_messages(address):
                body = _read_body(msg["id"]) if msg["id"] else ""
                otp = _extract_otp(msg, body)
                if otp:
                    return otp
        except Exception:
            pass
        time.sleep(5)
    raise RuntimeError(f"No OTP for {address} within {timeout}s")
