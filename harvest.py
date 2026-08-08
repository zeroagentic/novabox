#!/usr/bin/env python3
"""Novabox mass harvest runner — non-interactive, resumable, auto-inject.

Usage: python3 harvest.py --count 1000 --workers 4 [--headless] [--inject-every 25]
"""
import argparse
import asyncio
import json
import secrets
import string
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from config import Config
from providers.blackbox import BlackboxClient, AccountResult
from providers.tempmail import generate_email

OUTPUT_DIR = "output"
STATE_FILE = Path(OUTPUT_DIR) / "state.json"
KEYS_FILE = Path(OUTPUT_DIR) / "keys.txt"
PROGRESS_FILE = Path(OUTPUT_DIR) / "progress.json"


def load_state():
    if not STATE_FILE.exists():
        return {"target": 0, "accounts": []}
    try:
        return json.loads(STATE_FILE.read_text(encoding="utf-8"))
    except Exception:
        return {"target": 0, "accounts": []}


def save_state(state):
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    STATE_FILE.write_text(json.dumps(state, indent=2, ensure_ascii=False), encoding="utf-8")


def done_emails(state):
    return {a.get("email", "") for a in state.get("accounts", []) if a.get("success")}


def gen_password(length=16):
    return "".join(secrets.choice(string.ascii_letters + string.digits + "!@#$%") for _ in range(length))


def save_progress(stats):
    PROGRESS_FILE.parent.mkdir(parents=True, exist_ok=True)
    PROGRESS_FILE.write_text(json.dumps(stats, indent=2), encoding="utf-8")


def inject_to_9router():
    """Inject all harvested keys into 9router DB."""
    try:
        from dotenv import load_dotenv
        load_dotenv(str(Path(__file__).parent / ".env"))
        from injector import inject_keys
        db = "/var/lib/9router/db/data.sqlite"
        n = inject_keys(str(KEYS_FILE), db)
        return n
    except Exception as e:
        return f"ERROR: {e}"


async def run_worker(wid, email, password, cfg, stats, lock):
    start = time.monotonic()
    client = None
    result = AccountResult(email=email, password=password)
    try:
        client = BlackboxClient(cfg)
        await client.start()
        api_key = await client.register_and_create_key(email, password)
        result.api_key = api_key
        result.success = True
    except Exception as e:
        result.error = str(e)[:200]
    finally:
        if client:
            try:
                await client.stop()
            except Exception:
                pass
        result.elapsed = time.monotonic() - start

        async with lock:
            stats["done"] += 1
            if result.success:
                stats["ok"] += 1
            else:
                stats["fail"] += 1
            stats["errors"].append({
                "email": email,
                "error": result.error,
                "elapsed": round(result.elapsed, 1),
            })
            if len(stats["errors"]) > 50:
                stats["errors"] = stats["errors"][-50:]

            ts = time.strftime("%H:%M:%S")
            status = "OK" if result.success else "FAIL"
            print(f"[{ts}] [{wid}] {status} {email} ({result.elapsed:.0f}s)"
                  + (f" → {result.api_key}" if result.success else f" :: {result.error[:80]}"),
                  flush=True)
        return result


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=1000)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--headless", action="store_true", default=True)
    parser.add_argument("--inject-every", type=int, default=25)
    args = parser.parse_args()

    cfg = Config(max_workers=args.workers, headless=args.headless, tempmail_domain="catchmail.io",
                 request_timeout=60, verify_poll_timeout=240, verify_poll_interval=4,
                 random_delay_min=20, random_delay_max=40)
    state = load_state()
    existing_done = done_emails(state)
    target = args.count

    # Resume: count only successful accounts toward target
    remaining = max(0, target - len(existing_done))
    print(f"=== MASS HARVEST ===")
    print(f"Target: {target} | Already done: {len(existing_done)} | Remaining: {remaining}")
    print(f"Workers: {args.workers} | Headless: {args.headless} | Domain: catchmail.io")
    print(f"Est. time: ~{remaining * 10 / args.workers / 60:.0f}-{remaining * 15 / args.workers / 60:.0f} min")
    print()

    if remaining == 0:
        print("All accounts already done!")
        return

    stats = {
        "target": target,
        "done": len(existing_done),
        "ok": len(existing_done),
        "fail": 0,
        "errors": [],
        "started_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "last_inject": 0,
    }

    sem = asyncio.Semaphore(args.workers)
    lock = asyncio.Lock()

    async def account_worker(wid, email, password):
        async with sem:
            result = await run_worker(wid, email, password, cfg, stats, lock)
            # Persist state per account
            record = {
                "email": result.email,
                "password": result.password,
                "api_key": result.api_key,
                "success": result.success,
                "error": result.error,
                "elapsed": round(result.elapsed, 2),
            }
            async with lock:
                state["accounts"].append(record)
                state["target"] = target
                save_state(state)
                if result.api_key:
                    KEYS_FILE.parent.mkdir(parents=True, exist_ok=True)
                    with KEYS_FILE.open("a", encoding="utf-8") as f:
                        f.write(f"{result.email}:{result.password}:{result.api_key}\n")
                save_progress(stats)

                # Periodic inject
                if stats["ok"] % args.inject_every == 0 and stats["ok"] > stats["last_inject"]:
                    stats["last_inject"] = stats["ok"]
                    injected = inject_to_9router()
                    print(f"\n  ⚡ Auto-injected keys → 9router ({injected})\n", flush=True)

    # Launch accounts in waves to respect random delay
    launched = 0
    tasks = []
    skip = existing_done
    while launched < remaining:
        email = generate_email(cfg.tempmail_domain)
        while email in skip:
            email = generate_email(cfg.tempmail_domain)
        password = gen_password()
        wid = launched % args.workers
        tasks.append(asyncio.create_task(account_worker(wid, email, password)))
        launched += 1
        # Random delay between launches (3-10s)
        await asyncio.sleep(secrets.SystemRandom().uniform(cfg.delay_range[0], cfg.delay_range[1]))

    await asyncio.gather(*tasks, return_exceptions=True)

    # Final summary
    elapsed_total = time.time() - time.mktime(time.strptime(stats["started_at"], "%Y-%m-%d %H:%M:%S"))
    print()
    print("=== FINAL SUMMARY ===")
    print(f"Done: {stats['done']} | OK: {stats['ok']} | FAIL: {stats['fail']}")
    print(f"Wall time: {elapsed_total/60:.1f} min ({elapsed_total/3600:.2f} h)")
    print(f"Rate: {stats['ok'] / max(elapsed_total/3600, 0.001):.1f} acct/hr")
    print(f"Keys: {len(KEYS_FILE.read_text().splitlines()) if KEYS_FILE.exists() else 0}")

    if stats["ok"] > 0:
        injected = inject_to_9router()
        print(f"Final inject → 9router: {injected}")
    print(f"\nState saved: {STATE_FILE}")
    print(f"Keys saved: {KEYS_FILE}")


if __name__ == "__main__":
    asyncio.run(main())
