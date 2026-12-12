"""Luca's client for the standalone Fire Phoenix Productions
website (stage 3 of the website rework).

The website queues Luca's chat work through its /bot API; this
module, running inside Luca's own bot, polls for that work, asks
bot.py to generate the reply with Luca's real current brain, and
posts the reply back. It never imports bot.py (the generator is
handed in), never touches Discord, and is a silent no-op unless both
WEBSITE_API_BASE and BOT_API_TOKEN are set -- so it can deploy safely
long before the website flips Luca to external.

The token is sent only as an Authorization header and is never
logged; job payloads (member messages and memory notes) are not
logged either.
"""

import asyncio
import os
import re

import aiohttp

POLL_SECONDS = 3
ERROR_BACKOFF_SECONDS = 15
ROOMS = ("general", "luca", "listening")
_TASK = None


def clean_reply(text):
    """Hidden action tags are never executed or shown on the website."""
    text = re.sub(
        r"\s*\[(WEB_SEARCH|PHOENIX_REQUEST|FORUM_POST|FORUM_REPLY):.*?\]",
        "", text or "", flags=re.DOTALL).strip()
    return text[:1500]


async def _handle_job(session, base, headers, job, generate_reply):
    if job.get("kind") != "chat" or job.get("room") not in ROOMS:
        print(f"website client: skipping unsupported job {job.get('id')}")
        return False
    reply = clean_reply(await generate_reply(job))
    if not reply:
        # Leave the job taken; the website offers it again after ten
        # minutes (three attempts at most) rather than posting filler.
        print(f"website client: empty reply for job {job.get('id')}")
        return False
    async with session.post(
            f"{base}/bot/reply", headers=headers,
            json={"persona": "luca", "room": job["room"],
                  "content": reply, "job_id": job["id"]}) as resp:
        if resp.status == 200:
            return True
        if resp.status == 409:
            # Already completed (a retry/reclaim race): exactly one
            # reply landed, which is the point.
            return True
        print(f"website client: reply post for job {job.get('id')} "
              f"returned {resp.status}")
        return False


async def _poll_loop(base, token, generate_reply):
    headers = {"Authorization": f"Bearer {token}"}
    timeout = aiohttp.ClientTimeout(total=30)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        while True:
            delay = POLL_SECONDS
            try:
                async with session.get(
                        f"{base}/bot/inbox", params={"persona": "luca"},
                        headers=headers) as resp:
                    if resp.status != 200:
                        print(f"website client: inbox returned {resp.status}")
                        delay = ERROR_BACKOFF_SECONDS
                        jobs = []
                    else:
                        jobs = (await resp.json()).get("jobs") or []
                # Sequential on purpose: room order stays sane and one
                # slow generation never fans out into parallel calls.
                for job in sorted(jobs, key=lambda j: j.get('id') or 0):
                    try:
                        await _handle_job(session, base, headers, job,
                                          generate_reply)
                    except asyncio.CancelledError:
                        raise
                    except Exception as e:
                        print(f"website client: job {job.get('id')} "
                              f"failed ({type(e).__name__})")
            except asyncio.CancelledError:
                raise
            except Exception as e:
                print(f"website client: poll failed ({type(e).__name__})")
                delay = ERROR_BACKOFF_SECONDS
            await asyncio.sleep(delay)


def start(generate_reply):
    """Start the poller once, or do nothing if it is not configured."""
    global _TASK
    if _TASK is not None and not _TASK.done():
        return _TASK
    base = (os.getenv("WEBSITE_API_BASE") or "").strip().rstrip("/")
    token = os.getenv("BOT_API_TOKEN") or ""
    if not base or not token:
        print("website client: WEBSITE_API_BASE/BOT_API_TOKEN not set; dormant")
        return None
    _TASK = asyncio.create_task(_poll_loop(base, token, generate_reply))
    print("website client: polling the standalone website for Luca's jobs")
    return _TASK
