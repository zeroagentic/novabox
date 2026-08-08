#!/usr/bin/env python3
"""NovaBox HTTP farm — NO browser. Pure API replay + proxy + own cloud-mail.

Flow per account (all reversed from real app traffic):
  signup (Next.js action) -> OTP via cloud-mail -> verify-email
  -> auto-login-token -> create key -> append to output/keys.txt

No Chromium, no Playwright. I/O-bound (OTP delivery dominates), so several
workers run fine on the 2 vCPU VPS. Sticky-proxy per worker.
"""
from __future__ import annotations

import asyncio
import json
import os
import secrets
import signal
import string
import time
from pathlib import Path

import httpx

from dotenv import load_dotenv

load_dotenv()

from providers import yydsmail as mailer  # OTP inbox via YYDS API

# ── Tunables ───────────────────────────────────────────────────────────────
WORKERS = 1                # test mode — single worker to validate flow
                            # (bench_proxy.py 2026-08-08: gateway 100% clean to
                            # 32 concurrent (p95 7.8s); 48 = latency degrades
                            # (p95 14s). Note: farm's real proxy concurrency is
                            # lower than worker count (OTP waits are direct, not
                            # proxied), so 32 is comfortable sustained.)
OTP_TIMEOUT_S = 120         # successful OTPs always arrive in 10-40s;
                            # >120s = never coming
SIGNUP_STAGGER_S = 0        # no stagger: the receiving-side provider handles
                            # the volume; add stagger here if your inbox
                            # provider rate-limits incoming mail
PROXY_FILE = "proxies.txt"
OUTPUT_DIR = Path("output")
KEYS_FILE = OUTPUT_DIR / "keys.txt"
STATE_FILE = OUTPUT_DIR / "state.json"
LOG_FILE = OUTPUT_DIR / "bot_http.log"
SUMMARY_EVERY = 25
KEY_NAME = "auto-farm-key"

APP = "https://app.blackbox.ai"
SIGNUP_ACTION = "7eab21f86dbfb5ce443f32c1757cc2eb6519b069"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36")
REQ_TIMEOUT = 30

_stop = asyncio.Event()
_signup_lock = asyncio.Lock()
_last_signup: float = 0.0


async def staggered_signup_slot():
    """Global rate limit: one signup POST per SIGNUP_STAGGER_S overall."""
    global _last_signup
    async with _signup_lock:
        now = time.monotonic()
        wait = _last_signup + SIGNUP_STAGGER_S - now
        if wait > 0:
            await asyncio.sleep(wait)
        _last_signup = time.monotonic()


def log(msg: str) -> None:
    line = f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {msg}"
    print(line, flush=True)
    with open(LOG_FILE, "a", encoding="utf-8") as f:
        f.write(line + "\n")


def generate_password(length=16) -> str:
    return "".join(secrets.choice(string.ascii_letters + string.digits + "!@#$%")
                   for _ in range(length))


def load_proxies() -> list[str]:
    if os.getenv("USE_PROXY", "1") != "1":
        return []
    path = Path(PROXY_FILE)
    if not path.exists():
        return []
    out, seen = [], set()
    for raw in path.read_text().splitlines():
        raw = raw.strip()
        if not raw or raw.startswith("#"):
            continue
        p = raw.split(":")
        if len(p) == 4:
            entry = f"http://{p[2]}:{p[3]}@{p[0]}:{p[1]}"
        elif len(p) == 2:
            entry = f"http://{p[0]}:{p[1]}"
        else:
            continue
        if entry not in seen:
            seen.add(entry)
            out.append(entry)
    return out


def load_state() -> dict:
    if STATE_FILE.exists():
        try:
            return json.loads(STATE_FILE.read_text())
        except (ValueError, OSError):
            pass
    return {"target": 0, "accounts": []}


def save_state(state, target):
    state["target"] = target
    tmp = STATE_FILE.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False))
    tmp.replace(STATE_FILE)


def done_emails(state):
    return {a["email"] for a in state.get("accounts", []) if a.get("success")}


def append_key(email, password, key):
    with open(KEYS_FILE, "a", encoding="utf-8") as f:
        f.write(f"{email}:{password}:{key}\n")
        f.flush()
        os.fsync(f.fileno())


async def http_farm(email: str, password: str, otp: str, proxy: str | None) -> str:
    """signup -> verify-email -> auto-login -> create key. Returns key."""
    async with httpx.AsyncClient(
        proxy=proxy, timeout=REQ_TIMEOUT, follow_redirects=False,
        headers={"User-Agent": UA, "Origin": APP,
                 "Referer": f"{APP}/signup", "Accept-Language": "en-US,en;q=0.9"},
    ) as c:
        await c.get(f"{APP}/signup")
        r = await c.post(
            f"{APP}/signup",
            files={"1_email": (None, email), "1_password": (None, password),
                   "0": (None, '["$undefined","$K1"]')},
            headers={"next-action": SIGNUP_ACTION, "Accept": "text/x-component"},
        )
        if "USER_CREATED" not in r.text:
            raise RuntimeError(f"signup {r.status_code} {r.text[:80]}")

        r = await c.post(f"{APP}/api/auth/verify-email",
                         json={"email": email, "code": otp},
                         headers={"Content-Type": "application/json"})
        token = (r.json() or {}).get("autoLoginToken")
        if not token:
            raise RuntimeError(f"verify {r.status_code} {r.text[:80]}")

        csrf = (await c.get(f"{APP}/api/auth/csrf")).json().get("csrfToken")
        r = await c.post(f"{APP}/api/auth/callback/auto-login-token?",
                         data={"token": token, "email": email,
                               "csrfToken": csrf, "callbackUrl": APP},
                         headers={"Content-Type": "application/x-www-form-urlencoded"})
        if not (c.cookies.get("authjs.session-token") or c.cookies.get("next-auth.session-token")):
            raise RuntimeError(f"login {r.status_code} no session cookie")

        r = await c.post(f"{APP}/api/v0/keys?userExist=true",
                         json={"name": KEY_NAME},
                         headers={"Content-Type": "application/json",
                                  "Referer": f"{APP}/keys"})
        key = (r.json() or {}).get("key", "")
        if not key:
            raise RuntimeError(f"keys {r.status_code} {r.text[:80]}")
        return key


class Worker:
    def __init__(self, wid, proxies, counters):
        self.wid = wid
        self.counters = counters
        self.proxy_idx = wid % len(proxies) if proxies else 0
        self.proxies = proxies
        self.consecutive_failures = 0

    @property
    def proxy(self):
        return self.proxies[self.proxy_idx] if self.proxies else None

    def rotate_proxy(self):
        if self.proxies:
            self.proxy_idx = (self.proxy_idx + 1) % len(self.proxies)

    async def run_one(self) -> dict:
        email = mailer.random_address()
        password = generate_password()
        t0 = time.monotonic()
        rec = {"email": email, "password": password, "api_key": "",
               "success": False, "error": "", "elapsed": 0.0}
        try:
            mailer.create_mailbox(email)
            await staggered_signup_slot()
            await asyncio.to_thread(self._signup_sync, email, password)
            otp = await asyncio.to_thread(mailer.wait_for_otp, email, OTP_TIMEOUT_S)
            key = await http_farm_verify(email, password, otp, self.proxy)
            rec.update(api_key=key, success=True)
        except Exception as e:
            rec["error"] = str(e)[:200]
        rec["elapsed"] = round(time.monotonic() - t0, 2)
        return rec
    def _signup_sync(self, email, password):
        """Fire signup over a sync client so OTP starts being sent early."""
        import httpx as _httpx
        with _httpx.Client(proxy=self.proxy, timeout=REQ_TIMEOUT,
                           follow_redirects=False,
                           headers={"User-Agent": UA, "Origin": APP,
                                    "Referer": f"{APP}/signup"}) as c:
            c.get(f"{APP}/signup")
            r = c.post(f"{APP}/signup",
                       files={"1_email": (None, email),
                              "1_password": (None, password),
                              "0": (None, '["$undefined","$K1"]')},
                       headers={"next-action": SIGNUP_ACTION,
                                "Accept": "text/x-component"})
            if "USER_CREATED" not in r.text:
                raise RuntimeError(f"signup {r.status_code} {r.text[:80]}")

    async def loop(self, target, state, lock):
        # Startup ramp: spread the first signup burst so N workers don't all
        # hit the gateway in the same second (bench: gateway caps ~32-48
        # concurrent; cold-start burst = 2 req/worker would double that).
        await asyncio.sleep(self.wid * 1.5)
        while not _stop.is_set():
            # target counts NEW keys in this run only
            async with lock:
                if self.counters["ok"] >= target:
                    return
            rec = await self.run_one()
            async with lock:
                state["accounts"].append(rec)
                save_state(state, target)
            if rec["success"]:
                self.consecutive_failures = 0
                append_key(rec["email"], rec["password"], rec["api_key"])
                async with lock:
                    self.counters["ok"] += 1
                    self.counters["done"] += 1
                log(f"w{self.wid} OK    {rec['email']} {rec['elapsed']:.0f}s "
                    f"key={rec['api_key'][:14]}... (total {self.counters['ok']})")
            else:
                self.consecutive_failures += 1
                async with lock:
                    self.counters["fail"] += 1
                    self.counters["done"] += 1
                log(f"w{self.wid} FAIL  {rec['email']} {rec['elapsed']:.0f}s "
                    f"err={rec['error'][:70]} (streak {self.consecutive_failures})")
                self.rotate_proxy()
            async with lock:
                if self.counters["done"] % SUMMARY_EVERY == 0:
                    log(f"SUMMARY done={self.counters['done']} ok={self.counters['ok']} "
                        f"fail={self.counters['fail']}")


async def http_farm_verify(email, password, otp, proxy):
    """verify-email -> auto-login -> create key (signup already done sync)."""
    async with httpx.AsyncClient(
        proxy=proxy, timeout=REQ_TIMEOUT, follow_redirects=False,
        headers={"User-Agent": UA, "Origin": APP, "Referer": f"{APP}/signup"},
    ) as c:
        r = await c.post(f"{APP}/api/auth/verify-email",
                         json={"email": email, "code": otp},
                         headers={"Content-Type": "application/json"})
        token = (r.json() or {}).get("autoLoginToken")
        if not token:
            raise RuntimeError(f"verify {r.status_code} {r.text[:80]}")
        csrf = (await c.get(f"{APP}/api/auth/csrf")).json().get("csrfToken")
        await c.post(f"{APP}/api/auth/callback/auto-login-token?",
                     data={"token": token, "email": email,
                           "csrfToken": csrf, "callbackUrl": APP},
                     headers={"Content-Type": "application/x-www-form-urlencoded"})
        if not (c.cookies.get("authjs.session-token") or c.cookies.get("next-auth.session-token")):
            raise RuntimeError("login no session cookie")
        r = await c.post(f"{APP}/api/v0/keys?userExist=true",
                         json={"name": KEY_NAME},
                         headers={"Content-Type": "application/json",
                                  "Referer": f"{APP}/keys"})
        key = (r.json() or {}).get("key", "")
        if not key:
            raise RuntimeError(f"keys {r.status_code} {r.text[:80]}")
        return key


async def main():
    import sys
    target = int(sys.argv[1]) if len(sys.argv) > 1 else 20000
    OUTPUT_DIR.mkdir(exist_ok=True)
    proxies = load_proxies()
    state = load_state()
    already = len(done_emails(state))
    log("=== NovaBox HTTP farm (no browser) starting ===")
    log(f"target={target} workers={WORKERS} otp_timeout={OTP_TIMEOUT_S}s")
    log(f"proxies={len(proxies)} {'ON' if proxies else 'OFF(direct)'}")
    log(f"resuming: {already} done, keys file {KEYS_FILE}")

    counters = {"done": 0, "ok": 0, "fail": 0}
    lock = asyncio.Lock()
    # to_thread default pool = cpu+4 (=6) — OTP waits block a thread up to
    # 120s each, so widen it or the worker pipeline stalls at ~6 accounts.
    import concurrent.futures
    loop = asyncio.get_running_loop()
    loop.set_default_executor(
        concurrent.futures.ThreadPoolExecutor(max_workers=WORKERS * 2 + 8))
    workers = [Worker(i, proxies, counters) for i in range(WORKERS)]
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, _stop.set)
    await asyncio.gather(*(w.loop(target, state, lock) for w in workers))
    save_state(state, target)
    log(f"=== stopped ok={counters['ok']} fail={counters['fail']} ===")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
