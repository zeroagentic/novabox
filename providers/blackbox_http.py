"""Pure-HTTP Blackbox client — no browser, no Playwright.

Reversed from the real app traffic (captured_cloudmail.json):

  1. GET  /signup                          -> collect cookies (sessionId, csrf)
  2. POST /signup                          -> Next.js server action, USER_CREATED
  3. POST /api/auth/verify-email           -> {"email","code"} -> autoLoginToken
  4. GET  /api/auth/csrf                   -> csrfToken
  5. POST /api/auth/callback/auto-login-token
                                           -> sets authjs.session-token
  6. POST /api/v0/keys?userExist=true      -> {"name"} -> API key
"""
from __future__ import annotations

import re

import httpx

APP = "https://app.blackbox.ai"
SIGNUP_ACTION = "7eab21f86dbfb5ce443f32c1757cc2eb6519b069"  # next-action hash
KEY_NAME = "auto-farm-key"
UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36"
)
TIMEOUT = 30


class HttpFarmError(RuntimeError):
    pass


def _base_headers() -> dict:
    return {
        "User-Agent": UA,
        "Accept-Language": "en-US,en;q=0.9",
        "Origin": APP,
        "Referer": f"{APP}/signup",
    }


async def register_and_create_key(
    email: str,
    password: str,
    otp: str,
    proxy: str | None = None,
) -> str:
    """Run the full flow over plain HTTP and return the sk-... key."""
    async with httpx.AsyncClient(
        proxy=proxy,
        timeout=TIMEOUT,
        follow_redirects=False,
        headers=_base_headers(),
        http2=False,
    ) as client:
        # 1) warm-up GET: collect cookies (sessionId, csrf cookie, geo, ...)
        r = await client.get(f"{APP}/signup")
        if r.status_code >= 400:
            raise HttpFarmError(f"GET /signup -> HTTP {r.status_code}")

        # 2) signup — Next.js server action, multipart Flight encoding
        multipart = {
            "1_email": (None, email),
            "1_password": (None, password),
            "0": (None, '["$undefined","$K1"]'),
        }
        r = await client.post(
            f"{APP}/signup",
            files=multipart,
            headers={
                "next-action": SIGNUP_ACTION,
                "Accept": "text/x-component",
            },
        )
        if r.status_code >= 400 or "USER_CREATED" not in r.text:
            raise HttpFarmError(
                f"signup -> HTTP {r.status_code} body={r.text[:150]}"
            )

        # 3) verify email with OTP
        r = await client.post(
            f"{APP}/api/auth/verify-email",
            json={"email": email, "code": otp},
            headers={"Content-Type": "application/json", "Accept": "*/*"},
        )
        try:
            vdata = r.json()
        except ValueError:
            raise HttpFarmError(f"verify-email -> HTTP {r.status_code} {r.text[:120]}")
        token = vdata.get("autoLoginToken")
        if r.status_code >= 400 or not token:
            raise HttpFarmError(f"verify-email -> {vdata}")

        # 4) csrf token for the auth callback
        r = await client.get(f"{APP}/api/auth/csrf")
        csrf = (r.json() or {}).get("csrfToken")
        if not csrf:
            raise HttpFarmError(f"csrf -> HTTP {r.status_code} {r.text[:120]}")

        # 5) auto-login: exchange the token for a session cookie
        r = await client.post(
            f"{APP}/api/auth/callback/auto-login-token?",
            data={
                "token": token,
                "email": email,
                "csrfToken": csrf,
                "callbackUrl": APP,
            },
            headers={
                "Content-Type": "application/x-www-form-urlencoded",
                "Accept": "text/html,application/xhtml+xml",
            },
        )
        session_cookie = client.cookies.get("authjs.session-token") or client.cookies.get(
            "__Secure-authjs.session-token"
        )
        if not session_cookie:
            raise HttpFarmError(
                f"auto-login -> HTTP {r.status_code}, no session cookie "
                f"(cookies={list(client.cookies.keys())})"
            )

        # 6) create the API key
        r = await client.post(
            f"{APP}/api/v0/keys?userExist=true",
            json={"name": KEY_NAME},
            headers={
                "Content-Type": "application/json",
                "Accept": "*/*",
                "Referer": f"{APP}/keys",
            },
        )
        try:
            kdata = r.json()
        except ValueError:
            raise HttpFarmError(f"create-key -> HTTP {r.status_code} {r.text[:120]}")
        api_key = kdata.get("key") or ""
        if not api_key:
            raise HttpFarmError(f"create-key -> {str(kdata)[:200]}")
        return api_key
