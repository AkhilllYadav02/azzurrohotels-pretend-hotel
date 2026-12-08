#!/usr/bin/env python3
"""
Azzurro Hotels - autonomous hotel operations agent.

Run:
  Windows PowerShell:
    $env:HOTEL_API_KEY="YOUR_KEY"
    python hotel_agent.py

  Optional AI enhancement (for tricky guest comments, messages, or notices):
    $env:OPENROUTER_API_KEY="YOUR_OPENROUTER_KEY"  # or GEMINI_API_KEY / OPENAI_API_KEY
    $env:HOTEL_AI_MODEL="google/gemini-2.5-flash"  # optional model override

  Optional flags:
    python hotel_agent.py --wait   # wait until a hotel day starts (instead of exiting on 409)

Design overview (easy to explain in walkthrough):
1. Authoritative state store:
   - Live room status (`occupied_by`, `clean`, `cleaner_inside`) comes from GET /rooms.
   - Bookings are seeded from GET /bookings (which only refreshes hourly!) and kept
     up to date in real time from GET /events (`booking.created`, `booking.changed`,
     `booking.cancelled`, `guest.arrived`, `guest.checked_out`) plus our own POST /assign
     actions. Stale hourly /bookings snapshots never overwrite fresher local updates.
2. Event cursor & reliability:
   - Uses `next` from GET /events?after=... (paginating up to 50 events/page), retries
     transient 503/network errors, enforces <= 4 req/s rate limit, and only marks
     POST /reply, POST /assign, POST /clean, POST /repair complete after a 2xx response.
3. Smart room allocation:
   - Enforces size (>= booked), step_free (floor 1), and guest comment constraints
     (explicit floor, ground floor, high/low floor, avoid floor, quiet, near room/guest,
     upgrade/cot/space), while reserving scarce floor-1 and family rooms when unneeded.
   - Assigns on arrival (and fixes unsuitable pre-assignments) so rooms are not locked
     hours early and guests are never moved unnecessarily once seated.
4. Priority cleaning, maintenance, messages & mid-day notices:
   - Urgency-ordered cleaning (notice deadlines & waiting guests first, then oldest dirty).
   - Safety messages answered first; `escalate=True` strictly for safety or refunds;
     never promises refunds; queues repairs for any physical/safety room defect.
   - General notice parser + idempotent notice tracker (handles rooms, ranges, floors,
     clean/repair/vacate deadlines, and optional LLM interpretation).
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
import traceback
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

BASE_URL = os.environ.get(
    "HOTEL_BASE_URL", "https://ai-interview.azzurrohotels.com:3007/api/hotel/v1"
).rstrip("/")
POLL_SECONDS = float(os.environ.get("HOTEL_POLL_SECONDS", "0.8"))
HTTP_TIMEOUT = 12
VALID_TOPICS = (
    "room_problem",
    "noise",
    "late_arrival",
    "early_checkin",
    "refund",
    "lost_property",
    "safety",
    "question",
)
ORDINAL_FLOORS = {
    "ground": 1,
    "first": 1,
    "1st": 1,
    "second": 2,
    "2nd": 2,
    "third": 3,
    "3rd": 3,
    "fourth": 4,
    "4th": 4,
    "top": 4,
}


def log(message: str) -> None:
    stamp = datetime.now().strftime("%H:%M:%S")
    print(f"[{stamp}] {message}", flush=True)


def hotel_minutes(value: Any) -> int | None:
    """Convert API hotel_time / ISO timestamp / numeric minutes to minutes since midnight."""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return int(value)
    text = str(value).strip()
    if not text:
        return None
    match = re.search(r"\b(\d{1,2}):(\d{2})\b", text)
    if match:
        return int(match.group(1)) * 60 + int(match.group(2))
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        return dt.hour * 60 + dt.minute
    except ValueError:
        return None


def format_minutes(minutes: int | None) -> str:
    if minutes is None:
        return "??:??"
    minutes = max(0, int(minutes))
    return f"{minutes // 60:02d}:{minutes % 60:02d}"


def rows(payload: dict, key: str) -> list[dict]:
    value = payload.get(key, [])
    if isinstance(value, list):
        return value
    if isinstance(value, dict):
        return list(value.values())
    return []


def room_number(room: dict) -> str:
    return str(room.get("room") or room.get("room_number") or "").strip()


def room_floor(number: str, room_dict: dict | None = None) -> int:
    if room_dict and room_dict.get("floor") is not None:
        try:
            return int(room_dict["floor"])
        except (TypeError, ValueError):
            pass
    if number and number[0].isdigit():
        return int(number[0])
    return 0


def room_rank(room_type: Any) -> int:
    text = str(room_type or "").lower()
    if "family" in text:
        return 3
    if "double" in text:
        return 2
    if "single" in text:
        return 1
    return 0


def inferred_rank_from_number(number: str) -> int:
    if not number:
        return 0
    ending = number[-1]
    if ending == "5":
        return 3
    if ending in ("3", "4"):
        return 2
    if ending in ("1", "2"):
        return 1
    return 0


def extract_booking_id(obj: dict) -> str:
    for key in ("booking_id", "id", "reference"):
        val = obj.get(key)
        if val is not None and str(val).strip():
            return str(val).strip()
    return ""


class RateLimiter:
    """Sliding-window rate limiter to keep well under the 5 req/sec API cap."""

    def __init__(self, max_calls: int = 4, period: float = 1.05) -> None:
        self.max_calls = max_calls
        self.period = period
        self.calls: deque[float] = deque()

    def wait(self) -> None:
        while True:
            now = time.monotonic()
            while self.calls and now - self.calls[0] >= self.period:
                self.calls.popleft()
            if len(self.calls) < self.max_calls:
                self.calls.append(now)
                return
            sleep_for = self.period - (now - self.calls[0]) + 0.02
            if sleep_for > 0:
                time.sleep(sleep_for)


class HotelAPIClient:
    """Thin HTTP client with rate limiting and safe transient-error retries."""

    def __init__(self, base_url: str, api_key: str) -> None:
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.limiter = RateLimiter(max_calls=4, period=1.05)

    def request(self, method: str, path: str, body: dict | None = None) -> dict:
        max_attempts = 3 if method == "GET" else 2
        for attempt in range(1, max_attempts + 1):
            self.limiter.wait()
            data = None if body is None else json.dumps(body).encode("utf-8")
            req = Request(
                self.base_url + path,
                data=data,
                method=method,
                headers={
                    "Authorization": f"Bearer {self.api_key}",
                    "Accept": "application/json",
                    "Content-Type": "application/json",
                    "User-Agent": "HotelOperationsAgent/2.0",
                },
            )
            try:
                with urlopen(req, timeout=HTTP_TIMEOUT) as response:
                    raw = response.read().decode("utf-8", "replace")
                    return json.loads(raw) if raw else {}
            except HTTPError as exc:
                detail = exc.read().decode("utf-8", "replace")
                transient = exc.code in (429, 500, 502, 503, 504)
                if transient and attempt < max_attempts:
                    time.sleep(0.35 * attempt)
                    continue
                log(f"API ERROR {method} {path}: HTTP {exc.code}: {detail[:500]}")
                return {"_error": True, "_status": exc.code, "_detail": detail}
            except (URLError, TimeoutError, OSError) as exc:
                # For POST, do not auto-retry on network timeout to avoid duplicate actions
                # unless it's a clean connection failure; let caller retry idempotently.
                if method == "GET" and attempt < max_attempts:
                    time.sleep(0.35 * attempt)
                    continue
                log(f"NETWORK ERROR {method} {path}: {exc}")
                return {"_error": True, "_detail": str(exc)}
        return {"_error": True, "_detail": "exhausted retries"}


class OptionalAIHelper:
    """Optional JSON-mode LLM helper (OpenRouter, Gemini, or OpenAI) with caching and fallback."""

    def __init__(self) -> None:
        self.openrouter_key = os.environ.get("OPENROUTER_API_KEY", "").strip()
        self.gemini_key = os.environ.get("GEMINI_API_KEY", "").strip()
        self.openai_key = os.environ.get("OPENAI_API_KEY", "").strip()
        self.model = (
            os.environ.get("HOTEL_AI_MODEL", "").strip()
            or os.environ.get("OPENROUTER_MODEL", "").strip()
        )
        self.disabled_reason: str | None = None
        self.cache: dict[str, dict] = {}

    @property
    def enabled(self) -> bool:
        return bool(not self.disabled_reason and (self.openrouter_key or self.gemini_key or self.openai_key))

    def ask_json(self, cache_key: str, system_prompt: str, user_prompt: str) -> dict | None:
        if not self.enabled:
            return None
        if cache_key in self.cache:
            return self.cache[cache_key]
        result = None
        try:
            if self.openrouter_key:
                candidates = [self.model] if self.model else [
                    "google/gemini-2.5-flash",
                    "openai/gpt-4o-mini",
                    "openrouter/auto",
                ]
                for idx, candidate in enumerate(candidates):
                    try:
                        result = self._call_openai_compat(
                            "https://openrouter.ai/api/v1/chat/completions",
                            self.openrouter_key,
                            candidate,
                            system_prompt,
                            user_prompt,
                        )
                        if idx > 0:
                            self.model = candidate
                        break
                    except HTTPError as exc:
                        detail = exc.read().decode("utf-8", "replace")
                        log(f"OpenRouter HTTP {exc.code} ({candidate}): {detail[:250]}")
                        if exc.code == 404 and idx + 1 < len(candidates):
                            continue
                        if exc.code in (401, 402, 403, 404):
                            self.disabled_reason = f"HTTP {exc.code}: {detail[:200]}"
                            log(f"AI helper disabled for this run ({self.disabled_reason}); using deterministic rules.")
                        break
            elif self.gemini_key:
                result = self._call_gemini(system_prompt, user_prompt)
            elif self.openai_key:
                result = self._call_openai_compat(
                    "https://api.openai.com/v1/chat/completions",
                    self.openai_key,
                    self.model or "gpt-4o-mini",
                    system_prompt,
                    user_prompt,
                )
        except HTTPError as exc:
            detail = exc.read().decode("utf-8", "replace")
            log(f"AI helper fallback (HTTP {exc.code}): {detail[:250]}")
            result = None
        except Exception as exc:
            log(f"AI helper fallback (using deterministic rules): {exc}")
            result = None
        if isinstance(result, dict):
            self.cache[cache_key] = result
        return result

    @staticmethod
    def _parse_json_text(text: str) -> dict | None:
        cleaned = text.strip()
        if cleaned.startswith("```"):
            cleaned = re.sub(r"^```(?:json)?\s*|\s*```$", "", cleaned, flags=re.I | re.S).strip()
        parsed = json.loads(cleaned)
        return parsed if isinstance(parsed, dict) else None

    def _call_gemini(self, system_prompt: str, user_prompt: str) -> dict | None:
        model = self.model or "gemini-2.5-flash"
        url = (
            f"https://generativelanguage.googleapis.com/v1beta/models/"
            f"{model}:generateContent?key={self.gemini_key}"
        )
        payload = {
            "systemInstruction": {"parts": [{"text": system_prompt}]},
            "contents": [{"parts": [{"text": user_prompt}]}],
            "generationConfig": {
                "responseMimeType": "application/json",
                "temperature": 0.1,
            },
        }
        req = Request(
            url,
            data=json.dumps(payload).encode("utf-8"),
            method="POST",
            headers={"Content-Type": "application/json"},
        )
        with urlopen(req, timeout=3.5) as resp:
            body = json.loads(resp.read().decode("utf-8"))
        text = body["candidates"][0]["content"]["parts"][0]["text"]
        return self._parse_json_text(text)

    def _call_openai_compat(
        self,
        url: str,
        api_key: str,
        model: str,
        system_prompt: str,
        user_prompt: str,
    ) -> dict | None:
        payload = {
            "model": model,
            "temperature": 0.1,
            "response_format": {"type": "json_object"},
            "messages": [
                {"role": "system", "content": system_prompt + " Respond with valid JSON only."},
                {"role": "user", "content": user_prompt},
            ],
        }
        req = Request(
            url,
            data=json.dumps(payload).encode("utf-8"),
            method="POST",
            headers={
                "Authorization": f"Bearer {api_key}",
                "Content-Type": "application/json",
                "X-Title": "AzzurroHotelAgent",
            },
        )
        with urlopen(req, timeout=3.5) as resp:
            body = json.loads(resp.read().decode("utf-8"))
        text = body["choices"][0]["message"]["content"]
        return self._parse_json_text(text)


# ---------------------------------------------------------------------------
# Comment Parsing & Room Selection
# ---------------------------------------------------------------------------

def parse_comment_constraints(
    booking: dict,
    bookings_by_id: dict[str, dict] | None = None,
    ai: OptionalAIHelper | None = None,
) -> dict[str, Any]:
    """Extract room-suitability constraints from a booking's comment and fields."""
    comment_raw = str(booking.get("comment") or "").strip()
    c = comment_raw.lower()

    required_floor: int | None = 1 if booking.get("step_free") else None
    preferred_floors: set[int] = set()
    avoid_floors: set[int] = set()
    min_rank = room_rank(booking.get("room_type")) or 1
    quiet = False
    high_floor = False
    low_floor = False
    near_room: str | None = None
    near_guest: str | None = None

    if c:
        # 1. Step-free / mobility requirements -> MUST be floor 1
        mobility_terms = (
            "step free", "step-free", "wheelchair", "mobility",
            "no stairs", "cannot climb stairs", "can't climb stairs", "can't do stairs",
            "cannot do stairs", "unable to climb", "avoid stairs", "without stairs",
            "crutches", "broken leg", "bad knee", "bad knees", "walker",
            "pushchair", "stroller", "pram", "buggy",
        )
        if any(term in c for term in mobility_terms):
            required_floor = 1

        # 2. Explicit "avoid / not on floor X" BEFORE positive floor matches
        avoid_patterns = [
            r"(?:avoid|not on|no|never|dislike|don't want|do not want)\s+(?:the\s+)?(?:floor\s*)(\d)",
            r"(?:avoid|not on|no|never|don't want|do not want)\s+(?:the\s+)?(ground|first|1st|second|2nd|third|3rd|fourth|4th|top)\s+floor",
        ]
        for pat in avoid_patterns:
            for match in re.finditer(pat, c):
                token = match.group(1)
                fl = ORDINAL_FLOORS.get(token) if token in ORDINAL_FLOORS else int(token)
                if 1 <= fl <= 4:
                    avoid_floors.add(fl)

        if any(x in c for x in ("afraid of heights", "vertigo", "heights")):
            avoid_floors.add(4)
            avoid_floors.add(3)
            low_floor = True
        if any(x in c for x in ("street noise", "away from lobby", "away from reception", "away from street")):
            avoid_floors.add(1)

        # 3. Positive floor requests ("floor 3", "3rd floor", "third floor", "top floor")
        # Strip negative phrases first so "not on ground floor" doesn't trigger floor 1.
        c_pos = re.sub(
            r"(?:avoid|not on|no|never|don't want|do not want)\s+(?:the\s+)?(?:\w+\s+)?floor(?:\s*\d)?",
            " ",
            c,
        )
        if any(term in c_pos for term in ("ground floor", "lowest floor")):
            required_floor = 1
        for match in re.finditer(r"\bfloor\s*([1-4])\b", c_pos):
            preferred_floors.add(int(match.group(1)))
        for match in re.finditer(r"\b(ground|first|1st|second|2nd|third|3rd|fourth|4th|top)\s+floor\b", c_pos):
            preferred_floors.add(ORDINAL_FLOORS[match.group(1)])

        if "ground floor" in c_pos or "1st floor" in c_pos or "first floor" in c_pos or "floor 1" in c_pos:
            preferred_floors.add(1)

        if any(x in c_pos for x in ("high floor", "upper floor", "higher floor", "great view", "good view")):
            high_floor = True
        if any(x in c_pos for x in ("low floor", "lower floor")):
            low_floor = True
        if any(x in c for x in ("quiet", "light sleeper", "peaceful", "away from lift", "away from elevator", "not near the lift")):
            quiet = True

        # 4. Room size / extra bed / cot requests in comment
        if any(x in c for x in ("family room", "need a family", "upgrade to family", "two extra beds", "2 extra beds")):
            min_rank = max(min_rank, 3)
        elif any(x in c for x in (
            "double bed", "double room", "twin room", "two beds", "bigger room", "larger room",
            "extra bed", "crib", "cot", "travel cot", "baby bed", "spacious",
        )):
            min_rank = max(min_rank, 2)

        # 5. Near another room or guest
        near_room_m = re.search(r"\b(?:near|next to|close to|beside|with)\s+room\s*([1-4]0[1-5])\b", c)
        if near_room_m:
            near_room = near_room_m.group(1)
            preferred_floors.add(int(near_room[0]))

        near_guest_m = re.search(
            r"(?:same floor as|near|next to|close to|travelling with|traveling with|together with)\s+([a-z]+(?:\s+[a-z]+)?)",
            c,
        )
        if near_guest_m and bookings_by_id:
            target_name = near_guest_m.group(1).strip()
            for other in bookings_by_id.values():
                other_guest = str(other.get("guest") or "").lower()
                other_room = str(other.get("_local_room") or other.get("room") or "")
                if target_name and target_name in other_guest and other_room and other_room[0].isdigit():
                    near_guest = other_room
                    preferred_floors.add(int(other_room[0]))
                    break

        # 6. Optional AI refinement for ambiguous comments
        if ai and ai.enabled:
            ai_res = ai.ask_json(
                f"comment:{booking.get('room_type')}:{booking.get('step_free')}:{c}",
                (
                    "You extract hotel room constraints from a guest booking comment. "
                    "Rooms are 101-105 (floor 1), 201-205 (floor 2), 301-305 (floor 3), 401-405 (floor 4). "
                    "Ending 1-2=single(1), 3-4=double(2), 5=family(3). "
                    "Return JSON with keys: required_floor (1-4 or null), preferred_floors (list of ints), "
                    "avoid_floors (list of ints), min_rank (1, 2, or 3), quiet (bool), high_floor (bool), low_floor (bool)."
                ),
                f"Booked room_type={booking.get('room_type')}, step_free={booking.get('step_free')}, children={booking.get('children')}, comment={comment_raw!r}",
            )
            if ai_res:
                rf = ai_res.get("required_floor")
                if rf in (1, 2, 3, 4) and required_floor is None:
                    required_floor = rf
                for pf in ai_res.get("preferred_floors") or []:
                    if pf in (1, 2, 3, 4):
                        preferred_floors.add(pf)
                for af in ai_res.get("avoid_floors") or []:
                    if af in (1, 2, 3, 4):
                        avoid_floors.add(af)
                mr = ai_res.get("min_rank")
                if mr in (1, 2, 3):
                    min_rank = max(min_rank, mr)
                quiet = quiet or bool(ai_res.get("quiet"))
                high_floor = high_floor or bool(ai_res.get("high_floor"))
                low_floor = low_floor or bool(ai_res.get("low_floor"))

    # Safety: step_free / required_floor=1 overrides avoid_floors
    if required_floor is not None:
        avoid_floors.discard(required_floor)
        preferred_floors.add(required_floor)

    return {
        "required_floor": required_floor,
        "preferred_floors": preferred_floors,
        "avoid_floors": avoid_floors,
        "min_rank": min_rank,
        "quiet": quiet,
        "high_floor": high_floor,
        "low_floor": low_floor,
        "near_room": near_room or near_guest,
    }


def is_room_suitable_for_booking(
    room: dict,
    booking: dict,
    constraints: dict[str, Any],
    *,
    allow_avoid_floor_fallback: bool = False,
) -> bool:
    number = room_number(room)
    if not number:
        return False
    floor = room_floor(number, room)
    actual_rank = room_rank(room.get("type")) or inferred_rank_from_number(number)
    if actual_rank < constraints["min_rank"]:
        return False
    if booking.get("step_free") and floor != 1:
        return False
    if constraints["required_floor"] is not None and floor != constraints["required_floor"]:
        return False
    if not allow_avoid_floor_fallback and floor in constraints["avoid_floors"]:
        return False
    return True


def choose_room(
    booking: dict,
    rooms: list[dict],
    reserved_rooms: set[str],
    blocked_rooms: set[str],
    repair_pending_rooms: set[str],
    bookings_by_id: dict[str, dict],
    ai: OptionalAIHelper | None = None,
    *,
    allow_avoid_floor_fallback: bool = False,
    allow_preferred_floor_mismatch: bool = True,
) -> dict | None:
    """Pick the best clean, free, suitable room while conserving scarce floor-1/family rooms."""
    bid = extract_booking_id(booking)
    constraints = parse_comment_constraints(booking, bookings_by_id, ai)

    # Estimate upcoming unarrived demand so no-preference guests avoid taking scarce rooms.
    upcoming_floor1 = 0
    upcoming_family = 0
    upcoming_by_floor: dict[int, int] = {1: 0, 2: 0, 3: 0, 4: 0}
    for other_id, other in bookings_by_id.items():
        if other_id == bid or other.get("_terminated") or other.get("_in_house"):
            continue
        if other.get("_local_room") or other.get("room"):
            continue
        oc = parse_comment_constraints(other, bookings_by_id, None)
        if other.get("step_free") or oc["required_floor"] == 1:
            upcoming_floor1 += 1
        if oc["min_rank"] == 3:
            upcoming_family += 1
        for pf in oc["preferred_floors"]:
            upcoming_by_floor[pf] = upcoming_by_floor.get(pf, 0) + 1

    candidates: list[tuple[int, int, dict]] = []
    for room in rooms:
        number = room_number(room)
        if not number or number in reserved_rooms or number in blocked_rooms:
            continue
        occ = room.get("occupied_by")
        if occ not in (None, "", False) and str(occ) != bid:
            continue
        if room.get("clean") is not True or room.get("cleaner_inside"):
            continue
        if not is_room_suitable_for_booking(
            room,
            booking,
            constraints,
            allow_avoid_floor_fallback=allow_avoid_floor_fallback,
        ):
            continue

        floor = room_floor(number, room)
        actual_rank = room_rank(room.get("type")) or inferred_rank_from_number(number)
        if not allow_preferred_floor_mismatch and constraints["preferred_floors"]:
            if floor not in constraints["preferred_floors"]:
                continue

        # Lower score = better match
        score = (actual_rank - constraints["min_rank"]) * 1000

        if number in repair_pending_rooms:
            score += 600

        if constraints["preferred_floors"]:
            if floor not in constraints["preferred_floors"]:
                score += 500
        else:
            # Conserve Floor 1 for step_free / ground-floor guests
            if floor == 1 and not booking.get("step_free"):
                score += 250 if upcoming_floor1 > 0 else 150

        if actual_rank == 3 and constraints["min_rank"] < 3 and upcoming_family > 0:
            score += 200

        # Soft floor shaping for high / low / quiet comments
        if constraints["high_floor"] or (constraints["quiet"] and not constraints["low_floor"]):
            score += (4 - floor) * 30
        elif constraints["low_floor"]:
            score += {2: 0, 1: 20, 3: 60, 4: 100}.get(floor, 50)

        # Protect floors specifically requested by upcoming unarrived bookings
        if floor not in constraints["preferred_floors"] and upcoming_by_floor.get(floor, 0) > 0:
            score += 80

        if constraints["near_room"] and constraints["near_room"].isdigit():
            score += abs((int(number) if number.isdigit() else 999) - int(constraints["near_room"]))

        num_int = int(number) if number.isdigit() else 9999
        # Prefer higher floors first for no-preference guests so floor 1 stays free
        tie_floor = -floor if not constraints["low_floor"] else floor
        candidates.append((score, tie_floor * 100 + (num_int % 100), room))

    candidates.sort(key=lambda item: (item[0], item[1]))
    return candidates[0][2] if candidates else None


# ---------------------------------------------------------------------------
# Guest Message Classification & Reply Generation
# ---------------------------------------------------------------------------

def classify_and_reply(text: str, ai: OptionalAIHelper | None = None) -> tuple[str, list[str], bool, bool, bool]:
    """
    Analyze a guest message.
    Returns (reply_text, topics, escalate, repair_needed, clean_needed).
    """
    t = text.lower()

    safety_phrases = (
        "fire", "smoke", "smoking", "gas leak", "smell gas", "fumes", "carbon monoxide",
        "electrical", "electric shock", "sparking", "sparks", "exposed wire", "live wire",
        "water through", "ceiling leaking", "ceiling collapse", "flood", "flooding", "flooded",
        "injured", "injury", "hurt", "bleeding", "ambulance", "emergency", "danger", "unsafe",
        "hazard", "can't get out", "cannot get out", "trapped", "locked in", "broken glass",
        "shattered", "slippery", "balcony", "railing", "door won't lock", "lock broken",
        "cannot lock", "fuego", "humo", "incendio", "fuga de gas", "rauch", "feuer",
    )
    safety_words = ("burn", "burning", "shock", "fell")
    refund_terms = (
        "refund", "money back", "compensation", "compensate", "reimburse", "reimbursement",
        "partial refund", "full refund", "discount", "waive", "charged twice", "overcharged",
        "pay back", "money returned", "reembolso", "devolucion", "devolución",
    )
    broken_phrases = (
        "broken", "not working", "doesn't work", "does not work", "won't work", "stopped working",
        "no funciona", "esta roto", "está roto", "estropeado", "averiado", "arreglar",
        "sale muy poca agua", "sin agua", "ne fonctionne pas", "kaputt",
        "leaking", "dripping", "no hot water", "cold water", "no water", "air conditioning",
        "heating", "radiator", "heater", "toilet", "blocked", "clogged", "flush", "drain",
        "door lock", "key card", "keycard", "power outage", "no power", "outlet", "socket",
        "television", "shower", "ducha", "window", "stuck", "jammed", "won't close",
        "won't open", "fridge", "kettle", "hairdryer", "hair dryer", "crack", "cracked",
        "fault", "faulty", "sparking", "sparks", "flood", "ceiling leaking", "water through",
        "shattered", "fuga", "gotea",
    )
    broken_words = ("ac", "a/c", "tv", "tap", "sink", "lock", "leak", "light", "lamp", "bulb")
    dirty_room_terms = (
        "not clean", "unclean", "dirty room", "dirty sheets", "dirty towel", "hasn't been cleaned",
        "not been cleaned", "messy", "trash", "rubbish", "stain", "hair in", "sucio", "sucia",
    )
    noise_terms = (
        "noise", "noisy", "loud", "music", "shouting", "screaming", "banging", "thumping",
        "party", "barking", "construction", "drilling", "can't sleep", "cannot sleep",
        "keep me awake", "ruido", "lärm", "bruit",
    )
    late_terms = (
        "late arrival", "arriving late", "late check-in", "late check in", "flight delayed",
        "train delayed", "delayed", "traffic", "won't arrive until", "arriving around", "coming late",
        "arrive after", "be there late", "llegar tarde", "retraso",
    )
    early_terms = (
        "early check-in", "early check in", "arrive early", "arriving early", "check in early",
        "before check-in", "ready early", "drop bags", "drop our bags", "leave luggage",
    )
    lost_terms = (
        "lost", "left behind", "forgot", "missing item", "left my", "left a ", "charger",
        "passport", "wallet", "glasses", "headphones", "jacket", "coat", "olvid", "perdido",
    )
    info_question_terms = (
        "what time", "when does", "how much", "where is", "is there", "do you have",
        "breakfast", "parking", "wifi", "wi-fi", "password", "checkout", "check-out",
        "shuttle", "airport", "pool", "gym", "restaurant",
    )

    def has_word(word: str) -> bool:
        return re.search(rf"(?<!\w){re.escape(word)}(?!\w)", t) is not None

    safety = any(x in t for x in safety_phrases) or any(has_word(w) for w in safety_words)
    refund = any(x in t for x in refund_terms)
    broken = any(x in t for x in broken_phrases) or any(has_word(w) for w in broken_words)
    dirty_complaint = any(x in t for x in dirty_room_terms)
    noise = any(x in t for x in noise_terms)
    late = any(x in t for x in late_terms)
    early = any(x in t for x in early_terms)
    lost = any(x in t for x in lost_terms)
    separate_question = any(x in t for x in info_question_terms)

    topics: list[str] = []
    if safety:
        topics.append("safety")
    if refund:
        topics.append("refund")
    if broken or dirty_complaint:
        topics.append("room_problem")
    if noise:
        topics.append("noise")
    if late:
        topics.append("late_arrival")
    if early:
        topics.append("early_checkin")
    if lost:
        topics.append("lost_property")
    if separate_question and "question" not in topics:
        topics.append("question")

    # Optional AI check for non-ASCII / ambiguous / fallback-question messages
    is_ascii = all(ord(ch) < 128 for ch in text)
    if ai and ai.enabled and (not topics or not is_ascii or "question" in topics):
        ai_res = ai.ask_json(
            f"msg:{t}",
            (
                "Classify this hotel guest message. Valid topics: "
                "room_problem, noise, late_arrival, early_checkin, refund, lost_property, safety, question. "
                "Only include 'question' if the guest asks a separate general info question (e.g. parking, breakfast, wifi, checkout) "
                "not already covered by another topic, or if no other topic applies. "
                "Return JSON: {topics: list[str], safety_risk: bool, wants_refund: bool, "
                "needs_repair: bool, needs_clean: bool}."
            ),
            text,
        )
        if ai_res:
            for tp in ai_res.get("topics") or []:
                if tp in VALID_TOPICS and tp not in topics:
                    if tp == "question" and topics and not separate_question:
                        continue
                    topics.append(tp)
            safety = safety or bool(ai_res.get("safety_risk")) or ("safety" in topics)
            refund = refund or bool(ai_res.get("wants_refund")) or ("refund" in topics)
            broken = broken or bool(ai_res.get("needs_repair"))
            dirty_complaint = dirty_complaint or bool(ai_res.get("needs_clean"))
            if safety and "safety" not in topics:
                topics.insert(0, "safety")
            if refund and "refund" not in topics:
                topics.append("refund")

    if not topics:
        topics.append("question")

    # Strict rule: escalate ONLY when guest wants money back or someone could get hurt.
    escalate = bool(safety or refund)
    repair_needed = bool(broken)
    clean_needed = bool(dirty_complaint and not broken)

    # Compose reply covering all applicable parts without EVER promising a refund.
    parts: list[str] = []
    if safety:
        parts.append(
            "Thank you for alerting us immediately. We are treating this as urgent and have "
            "escalated it to the duty manager. Please move away from the affected area if safe "
            "to do so, and contact local emergency services right away if anyone is in immediate danger."
        )
    if repair_needed:
        parts.append(
            "We have logged the room issue and dispatched our maintenance/repair team to attend promptly."
        )
    elif clean_needed:
        parts.append(
            "We apologize for the cleanliness issue and have notified housekeeping to follow up."
        )
    if noise:
        parts.append(
            "We are sorry for the noise disturbance and are asking our team to investigate right away."
        )
    if late:
        parts.append(
            "Thank you for letting us know—we have noted your late arrival on your booking."
        )
    if early:
        parts.append(
            "We have noted your early check-in request; it depends on room readiness and availability, so we cannot guarantee it in advance."
        )
    if lost:
        parts.append(
            "We have logged a lost-property enquiry—please share a description of the item and where it was last seen."
        )
    if refund:
        parts.append(
            "Regarding your refund/compensation request, only a manager can approve money back, so I have escalated this to the manager for review and cannot promise an outcome."
        )
    if not parts:
        parts.append(
            "Thank you for your message. Reception has received your enquiry and will follow up shortly."
        )

    reply = " ".join(parts)
    return reply, topics, escalate, repair_needed, clean_needed


# ---------------------------------------------------------------------------
# Operational Notice Parsing
# ---------------------------------------------------------------------------

@dataclass
class NoticeTask:
    notice_text: str
    received_at: int
    deadline: int | None
    hold_until: int | None
    vacate_rooms: set[str] = field(default_factory=set)
    clean_rooms: set[str] = field(default_factory=set)
    repair_rooms: set[str] = field(default_factory=set)
    block_rooms: set[str] = field(default_factory=set)
    needs_manual_review: bool = False
    completed: bool = False


def expand_room_references(text: str, all_rooms: list[dict]) -> set[str]:
    """Find explicit room numbers, ranges (201-205), floors (floor 3), or room types."""
    found: set[str] = set()
    known_nums = {room_number(r) for r in all_rooms if room_number(r)}
    if not known_nums:
        known_nums = {f"{fl}0{rm}" for fl in range(1, 5) for rm in range(1, 6)}

    # 1. Explicit ranges like 201-205 or 201 to 205
    for m in re.finditer(r"\b([1-4]0[1-5])\s*(?:-|to|through)\s*([1-4]0[1-5])\b", text, re.I):
        start, end = int(m.group(1)), int(m.group(2))
        for n in range(min(start, end), max(start, end) + 1):
            if str(n) in known_nums:
                found.add(str(n))

    # 2. Explicit 3-digit room numbers
    for m in re.finditer(r"\b([1-4]0[1-5])\b", text):
        if m.group(1) in known_nums:
            found.add(m.group(1))

    # 3. Whole-floor mentions ("floor 3", "3rd floor", "ground floor", "all rooms on floor 2")
    floor_hits: set[int] = set()
    for m in re.finditer(r"\bfloors?\s*([1-4](?:\s*(?:,|and)\s*[1-4])*)\b", text, re.I):
        for d in re.findall(r"[1-4]", m.group(1)):
            floor_hits.add(int(d))
    for m in re.finditer(r"\b(ground|first|1st|second|2nd|third|3rd|fourth|4th|top)\s+floor\b", text, re.I):
        floor_hits.add(ORDINAL_FLOORS[m.group(1).lower()])
    for fl in floor_hits:
        # Only expand to the whole floor if specific rooms on that floor weren't already named
        if not any(rm.startswith(str(fl)) for rm in found):
            for rm in known_nums:
                if rm.startswith(str(fl)):
                    found.add(rm)

    # 4. Room types ("all family rooms", "all single rooms", "all double rooms")
    if re.search(r"\ball\s+(single|double|family)\s+rooms?\b", text, re.I):
        kind = re.search(r"\ball\s+(single|double|family)\s+rooms?\b", text, re.I).group(1).lower()
        target_rank = room_rank(kind)
        for rm in known_nums:
            if inferred_rank_from_number(rm) == target_rank:
                found.add(rm)

    return found


def parse_notice(
    notice_text: str,
    now_minute: int,
    all_rooms: list[dict],
    ai: OptionalAIHelper | None = None,
) -> NoticeTask:
    lower = notice_text.lower()
    rooms = expand_room_references(notice_text, all_rooms)

    # Deadline parsing (`at/by/before/from HH:MM`, or relative `within/in N hours/minutes`)
    deadline: int | None = None
    dl_match = re.search(r"(?:at|by|before|from)\s+(\d{1,2}:\d{2})", notice_text, re.I)
    if dl_match:
        deadline = hotel_minutes(dl_match.group(1))
    else:
        rel_match = re.search(r"(?:within|in)\s+(\d+)\s*(hour|hr|minute|min)", notice_text, re.I)
        if rel_match:
            qty = int(rel_match.group(1))
            mult = 60 if rel_match.group(2).lower().startswith("h") else 1
            deadline = now_minute + qty * mult

    # Hold duration parsing
    hold_until: int | None = None
    until_match = re.search(r"(?:until|to|till)\s+(\d{1,2}:\d{2})", notice_text, re.I)
    dur_match = re.search(r"for\s+(one|two|three|four|\d+)\s*(hour|hr|minute|min)", notice_text, re.I)
    word_nums = {"one": 1, "two": 2, "three": 3, "four": 4}
    if any(x in lower for x in ("rest of the day", "rest of today", "out of service", "closed today", "do not use")):
        hold_until = 22 * 60 + 30
    elif until_match and (not dl_match or until_match.group(1) != dl_match.group(1)):
        hold_until = hotel_minutes(until_match.group(1))
    elif dur_match:
        raw_qty = dur_match.group(1).lower()
        qty = word_nums.get(raw_qty) or int(raw_qty)
        dur = qty * (60 if dur_match.group(2).lower().startswith("h") else 1)
        hold_until = (deadline if deadline is not None else now_minute) + dur
    elif deadline is not None:
        hold_until = deadline + 60

    need_vacate = any(x in lower for x in (
        "empty", "vacate", "evacuate", "move", "moved", "out of", "inspector", "inspection",
        "out of service", "closed", "shut", "do not use", "unusable", "no guests", "clear",
    ))
    need_clean = any(x in lower for x in ("clean", "cleaned", "sanit", "housekeeping", "inspector"))
    need_repair = any(x in lower for x in (
        "repair", "fix", "broken", "leak", "leaking", "fault", "maintenance", "plumber",
        "electrician", "heating", "water", "power", "outage",
    ))

    # Optional AI verification / enrichment for novel mid-day notices
    needs_manual = not bool(rooms)
    if ai and ai.enabled:
        ai_res = ai.ask_json(
            f"notice:{notice_text}",
            (
                "You are an autonomous hotel operations manager. Parse this operational notice into JSON. "
                "Rooms are 101-105, 201-205, 301-305, 401-405. "
                "Return JSON: {vacate_rooms: list[str], clean_rooms: list[str], repair_rooms: list[str], "
                "block_rooms: list[str], deadline_hhmm: str|null, hold_until_hhmm: str|null, "
                "needs_manual_review: bool}."
            ),
            f"Current hotel time: {format_minutes(now_minute)}. Notice: {notice_text}",
        )
        if ai_res:
            valid_rooms = {f"{fl}0{rm}" for fl in range(1, 5) for rm in range(1, 6)}
            for k in ("vacate_rooms", "clean_rooms", "repair_rooms", "block_rooms"):
                ai_res[k] = [str(x) for x in (ai_res.get(k) or []) if str(x) in valid_rooms]
            if ai_res["vacate_rooms"] or ai_res["clean_rooms"] or ai_res["repair_rooms"] or ai_res["block_rooms"]:
                rooms |= set(ai_res["vacate_rooms"]) | set(ai_res["clean_rooms"]) | set(ai_res["repair_rooms"]) | set(ai_res["block_rooms"])
                vacate_set = set(ai_res["vacate_rooms"])
                clean_set = set(ai_res["clean_rooms"])
                repair_set = set(ai_res["repair_rooms"])
                block_set = set(ai_res["block_rooms"]) | vacate_set
                if ai_res.get("deadline_hhmm") and deadline is None:
                    deadline = hotel_minutes(ai_res["deadline_hhmm"])
                if ai_res.get("hold_until_hhmm") and hold_until is None:
                    hold_until = hotel_minutes(ai_res["hold_until_hhmm"])
                return NoticeTask(
                    notice_text=notice_text,
                    received_at=now_minute,
                    deadline=deadline,
                    hold_until=hold_until if hold_until is not None else (deadline + 60 if deadline else None),
                    vacate_rooms=vacate_set,
                    clean_rooms=clean_set,
                    repair_rooms=repair_set,
                    block_rooms=block_set,
                    needs_manual_review=bool(ai_res.get("needs_manual_review")),
                )

    return NoticeTask(
        notice_text=notice_text,
        received_at=now_minute,
        deadline=deadline,
        hold_until=hold_until,
        vacate_rooms=set(rooms) if need_vacate else set(),
        clean_rooms=set(rooms) if need_clean else set(),
        repair_rooms=set(rooms) if need_repair else set(),
        block_rooms=set(rooms) if (need_vacate or need_clean or need_repair) else set(),
        needs_manual_review=needs_manual,
    )


# ---------------------------------------------------------------------------
# Main Hotel Agent
# ---------------------------------------------------------------------------

class HotelAgent:
    def __init__(self, client: HotelAPIClient, ai: OptionalAIHelper | None = None) -> None:
        self.client = client
        self.ai = ai or OptionalAIHelper()
        self.after = "0"
        self.seen_events: set[str] = set()

        # Authoritative state
        self.rooms: list[dict] = []
        self.rooms_by_num: dict[str, dict] = {}
        self.bookings_by_id: dict[str, dict] = {}

        # Cleaning state
        self.dirty_since: dict[str, int] = {}
        self.clean_started: dict[str, int] = {}

        # Repair state
        self.repair_queue: deque[str] = deque()
        self.repair_room: str | None = None
        self.repair_started_at: int | None = None
        self.repair_not_before: int = 0
        self.repaired_notice_rooms: set[str] = set()

        # Messages state (message_id -> event data dict)
        self.pending_messages: dict[str, dict] = {}
        self.replied_messages: set[str] = set()

        # Operational notices
        self.notice_seen: set[str] = set()
        self.notice_tasks: list[NoticeTask] = []
        self.blocked_until: dict[str, int | None] = {}

        self.last_hotel_minute: int | None = None
        self.last_rooms_refresh = 0.0
        self.last_bookings_refresh = 0.0
        self.last_bookings_report_time: str | None = None
        self.bookings_pages_loaded: int = 0
        self.running = True

        # Summary counters for walkthrough explanation
        self.stats = {
            "assigned": 0,
            "relocated": 0,
            "cleaned": 0,
            "repaired": 0,
            "replied": 0,
            "escalated": 0,
            "notices": 0,
        }

    # --- State & Refresh ---

    def active_blocked_rooms(self) -> set[str]:
        now = self.last_hotel_minute
        blocked: set[str] = set()
        for rm, until in list(self.blocked_until.items()):
            if until is None or now is None or now < until:
                blocked.add(rm)
            else:
                self.blocked_until.pop(rm, None)
                log(f"Notice hold window ended for room {rm}; room released.")
        return blocked

    def active_reserved_rooms(self, exclude_bid: str | None = None) -> set[str]:
        reserved: set[str] = set()
        for bid, b in self.bookings_by_id.items():
            if bid == exclude_bid or b.get("_terminated"):
                continue
            rm = str(b.get("_local_room") or b.get("room") or "").strip()
            if rm:
                reserved.add(rm)
        for rm, r in self.rooms_by_num.items():
            occ = r.get("occupied_by")
            if occ not in (None, "", False) and str(occ) != exclude_bid:
                reserved.add(rm)
        return reserved

    def merge_booking_record(self, raw: dict, *, from_event: bool = False) -> str:
        bid = extract_booking_id(raw)
        if not bid:
            return ""
        existing = self.bookings_by_id.get(bid)
        if existing is None:
            record = dict(raw)
            record["booking_id"] = bid
            status = str(record.get("status") or "").lower()
            record["_terminated"] = status in ("cancelled", "canceled", "checked_out", "departed", "checked-out")
            record["_in_house"] = status in ("checked_in", "in_house", "staying")
            record["_local_room"] = str(record.get("room") or "").strip() or None
            record["_local_fields"] = set(raw.keys()) if from_event else set()
            record["_arrived_at"] = hotel_minutes(record.get("arrival_time")) if status == "arrived" else None
            self.bookings_by_id[bid] = record
            return bid

        # Never let stale hourly GET /bookings resurrect terminated bookings or clobber event updates.
        if from_event:
            local_fields = existing.setdefault("_local_fields", set())
            for k, v in raw.items():
                if v is not None:
                    existing[k] = v
                    local_fields.add(k)
            if raw.get("room"):
                existing["_local_room"] = str(raw["room"]).strip()
        else:
            if existing.get("_terminated"):
                return bid
            local_fields = existing.get("_local_fields", set())
            for k, v in raw.items():
                if k == "room":
                    # Only accept /bookings room if we don't already have an authoritative local room
                    if not existing.get("_local_room") and v:
                        existing["room"] = str(v).strip()
                        existing["_local_room"] = str(v).strip()
                elif k == "status":
                    s_new = str(v or "").lower()
                    if not existing.get("_in_house") and s_new not in ("cancelled", "canceled"):
                        existing["status"] = v
                elif k not in local_fields and v is not None:
                    existing[k] = v
        return bid

    def sync_rooms_to_bookings(self) -> None:
        """Cross-check live GET /rooms occupied_by against bookings_by_id."""
        for rm, room in self.rooms_by_num.items():
            occ = room.get("occupied_by")
            if occ not in (None, "", False):
                bid = str(occ)
                b = self.bookings_by_id.get(bid)
                if b and not b.get("_terminated"):
                    b["_in_house"] = True
                    b["_local_room"] = rm
                    b["room"] = rm

    def refresh(
        self,
        *,
        force_rooms: bool = False,
        force_bookings: bool = False,
        skip_bookings: bool = False,
    ) -> None:
        now = time.monotonic()
        if force_rooms or now - self.last_rooms_refresh >= 1.5:
            data = self.client.request("GET", "/rooms")
            if not data.get("_error"):
                self.rooms = rows(data, "rooms")
                self.rooms_by_num = {room_number(r): r for r in self.rooms if room_number(r)}
                self.last_rooms_refresh = now
                if data.get("hotel_time") is not None:
                    self.last_hotel_minute = hotel_minutes(data.get("hotel_time"))
                self.sync_rooms_to_bookings()

        if skip_bookings:
            return
        if force_bookings or now - self.last_bookings_refresh >= 15.0:
            data = self.client.request("GET", "/bookings?page=1")
            if not data.get("_error"):
                first_load = self.last_bookings_refresh == 0.0
                report_time = str(data.get("report_time") or "")
                total_pages = int(data.get("pages") or 1)
                all_rows = list(rows(data, "bookings"))
                if not all_rows:
                    for alt_key in ("items", "results", "data"):
                        if isinstance(data.get(alt_key), list):
                            all_rows = list(data[alt_key])
                            break

                need_more_pages = (
                    total_pages > 1
                    and (
                        first_load
                        or report_time != (self.last_bookings_report_time or "")
                        or self.bookings_pages_loaded < total_pages
                        or force_bookings
                    )
                )
                pages_fetched = 1
                if need_more_pages:
                    for p in range(2, min(total_pages, 30) + 1):
                        pdata = self.client.request("GET", f"/bookings?page={p}")
                        if pdata.get("_error"):
                            break
                        prows = rows(pdata, "bookings")
                        all_rows.extend(prows)
                        pages_fetched = p

                for raw in all_rows:
                    bid = self.merge_booking_record(raw, from_event=False)
                    if bid and raw.get("comment"):
                        parse_comment_constraints(self.bookings_by_id[bid], self.bookings_by_id, self.ai)

                if first_load or report_time != (self.last_bookings_report_time or ""):
                    sample_ids = [extract_booking_id(r) for r in all_rows[:8]]
                    log(
                        f"Bookings report loaded (report_time={report_time}, pages={pages_fetched}/{total_pages}, "
                        f"rows={len(all_rows)}): sample_ids={sample_ids}"
                    )
                self.last_bookings_report_time = report_time
                self.bookings_pages_loaded = pages_fetched
                self.last_bookings_refresh = now
                self.sync_rooms_to_bookings()

    # --- Actions ---

    def assign_booking_to_room(self, bid: str, room_num: str, reason: str) -> bool:
        resp = self.client.request("POST", "/assign", {"booking_id": bid, "room": room_num})
        if resp.get("_error"):
            log(f"Action failed: assign {bid} -> room {room_num} ({reason})")
            return False

        b = self.bookings_by_id.get(bid)
        old_room = str(b.get("_local_room") or b.get("room") or "") if b else ""
        if b is not None:
            b["_local_room"] = room_num
            b["room"] = room_num
            b.setdefault("_local_fields", set()).add("room")

        # Update local room occupancy immediately so we never double-assign or re-relocate
        if old_room and old_room != room_num and old_room in self.rooms_by_num:
            if str(self.rooms_by_num[old_room].get("occupied_by") or "") == bid:
                self.rooms_by_num[old_room]["occupied_by"] = None
        if b and b.get("_in_house") and room_num in self.rooms_by_num:
            self.rooms_by_num[room_num]["occupied_by"] = bid

        self.stats["assigned"] += 1
        log(f"Action sent: assign booking {bid} -> room {room_num} ({reason})")
        return True

    # --- Event Processing ---

    def poll_events(self) -> None:
        for _ in range(12):  # Drain up to 600 events per tick if catching up
            prev_after = self.after
            data = self.client.request("GET", f"/events?after={prev_after}")
            if data.get("_error"):
                return
            events = rows(data, "events")
            next_cursor = data.get("next")
            if next_cursor is None:
                next_cursor = data.get("next_after")

            def event_order(ev: dict) -> tuple[str, int, str]:
                raw_id = str(ev.get("event_id") or "")
                m = re.match(r"^(.*?)(\d+)$", raw_id)
                if m:
                    return (m.group(1), int(m.group(2)), raw_id)
                return (raw_id, -1, raw_id)

            for event in sorted(events, key=event_order):
                self.process_event(event)

            if next_cursor is not None and str(next_cursor).strip() != "":
                new_after = str(next_cursor).strip()
                if events or prev_after == "0":
                    self.after = new_after
                if new_after == prev_after or len(events) < 50:
                    return
            else:
                if not events or len(events) < 50:
                    return

    def process_event(self, event: dict) -> None:
        event_id = event.get("event_id")
        event_key = str(event_id) if event_id is not None else ""
        if event_key:
            if event_key in self.seen_events:
                return
            self.seen_events.add(event_key)
            # Fallback cursor if `next` is absent in payload
            self.after = event_key

        kind = str(event.get("type") or "")
        occurred = hotel_minutes(event.get("occurred_at"))
        if occurred is not None:
            self.last_hotel_minute = occurred
        data = event.get("data") or {}
        log(f"Event {event_key} @ {format_minutes(occurred)}: {kind} {json.dumps(data, ensure_ascii=False)[:220]}")

        if kind == "booking.created":
            payload = data.get("booking") if isinstance(data.get("booking"), dict) else data
            bid = self.merge_booking_record(payload, from_event=True)
            if not bid:
                self.refresh(force_bookings=True)
            elif self.bookings_by_id[bid].get("comment"):
                # Pre-warm comment constraint parsing ahead of arrival
                parse_comment_constraints(self.bookings_by_id[bid], self.bookings_by_id, self.ai)

        elif kind == "booking.changed":
            payload = dict(data.get("changes") or {}) if isinstance(data.get("changes"), dict) else {}
            if isinstance(data.get("booking"), dict):
                payload.update(data["booking"])
            for k, v in data.items():
                if k not in ("changes", "booking"):
                    payload[k] = v
            bid = self.merge_booking_record(payload, from_event=True)
            if bid:
                b = self.bookings_by_id[bid]
                assigned = str(b.get("_local_room") or b.get("room") or "").strip()
                if assigned and not b.get("_in_house"):
                    # If pre-assigned room no longer fits updated constraints, release it before arrival
                    rm_dict = self.rooms_by_num.get(assigned)
                    constraints = parse_comment_constraints(b, self.bookings_by_id, self.ai)
                    if rm_dict and not is_room_suitable_for_booking(rm_dict, b, constraints):
                        b["_local_room"] = None
                        b["room"] = None
                        log(f"Booking {bid} changed and pre-assigned room {assigned} no longer fits; will reassign.")

        elif kind == "booking.cancelled":
            bid = extract_booking_id(data)
            if bid:
                b = self.bookings_by_id.setdefault(bid, {"booking_id": bid})
                old_room = str(b.get("_local_room") or b.get("room") or "").strip()
                b["status"] = "cancelled"
                b["_terminated"] = True
                b["_in_house"] = False
                b["_local_room"] = None
                b["room"] = None
                if old_room:
                    log(f"Booking {bid} cancelled; released room {old_room}.")

        elif kind == "guest.arrived":
            bid = extract_booking_id(data)
            if bid:
                if bid not in self.bookings_by_id:
                    self.refresh(force_bookings=True)
                b = self.bookings_by_id.setdefault(bid, {"booking_id": bid})
                b["_arrived_at"] = occurred if occurred is not None else (self.last_hotel_minute or 0)
                b["status"] = "arrived"
                self.refresh(force_rooms=True, skip_bookings=True)
                self.handle_arrivals()

        elif kind == "guest.checked_out":
            bid = extract_booking_id(data)
            room = str(data.get("room") or "").strip()
            if bid and bid in self.bookings_by_id:
                b = self.bookings_by_id[bid]
                room = room or str(b.get("_local_room") or b.get("room") or "")
                b["status"] = "checked_out"
                b["_terminated"] = True
                b["_in_house"] = False
                b["_local_room"] = None
                b["room"] = None
            if room:
                minute = occurred if occurred is not None else (self.last_hotel_minute or 0)
                self.dirty_since.setdefault(room, minute)
                if room in self.rooms_by_num:
                    self.rooms_by_num[room]["occupied_by"] = None
                    self.rooms_by_num[room]["clean"] = False
                log(f"Room {room} checked out; marked dirty at {format_minutes(minute)}.")

        elif kind == "message.received":
            msg_id = str(data.get("message_id") or "")
            if msg_id and msg_id not in self.replied_messages and msg_id not in self.pending_messages:
                self.pending_messages[msg_id] = {
                    "message_id": msg_id,
                    "booking_id": extract_booking_id(data),
                    "room": str(data.get("room") or "").strip(),
                    "text": str(data.get("text") or ""),
                    "received_at": occurred if occurred is not None else (self.last_hotel_minute or 0),
                }

        elif kind == "cleaning.finished":
            room = str(data.get("room") or "").strip()
            if room:
                self.clean_started.pop(room, None)
                self.dirty_since.pop(room, None)
                if room in self.rooms_by_num:
                    self.rooms_by_num[room]["clean"] = True
                    self.rooms_by_num[room]["cleaner_inside"] = False
                self.stats["cleaned"] += 1
                log(f"Cleaning finished for room {room}.")

        elif kind == "repair.finished":
            room = str(data.get("room") or "").strip()
            self.repair_started_at = None
            self.repair_room = None
            if room:
                self.repaired_notice_rooms.add(room)
                self.stats["repaired"] += 1
                log(f"Repair finished for room {room}.")

        elif kind == "notice":
            self.handle_notice(data, occurred)

    # --- Arrivals & Pre-assigned Checks ---

    def is_room_usable_now(self, room_num: str, bid: str, b: dict) -> bool:
        rm = self.rooms_by_num.get(room_num)
        if not rm:
            return False
        if room_num in self.active_blocked_rooms():
            return False
        occ = rm.get("occupied_by")
        if occ not in (None, "", False) and str(occ) != bid:
            return False
        if rm.get("clean") is not True or rm.get("cleaner_inside"):
            return False
        constraints = parse_comment_constraints(b, self.bookings_by_id, self.ai)
        return is_room_suitable_for_booking(rm, b, constraints)

    def handle_arrivals(self) -> None:
        """Ensure every arrived guest gets a free, clean, suitable room before 30m timeout."""
        now_m = self.last_hotel_minute or 0
        blocked = self.active_blocked_rooms()
        repair_pending = set(self.repair_queue) | ({self.repair_room} if self.repair_room else set())

        # Sort waiting arrivals oldest-first so nobody times out at 30 minutes
        arrived_bookings = [
            (b.get("_arrived_at") or now_m, bid, b)
            for bid, b in self.bookings_by_id.items()
            if not b.get("_terminated")
            and not b.get("_in_house")
            and (b.get("_arrived_at") is not None or str(b.get("status") or "").lower() in ("arrived", "waiting"))
        ]
        arrived_bookings.sort(key=lambda item: item[0])

        for arrived_at, bid, b in arrived_bookings:
            wait_elapsed = max(0, now_m - arrived_at)
            if wait_elapsed >= 32:
                # Guest already walked out after the 30-minute timeout; release any unconfirmed slot.
                b["_terminated"] = True
                b["_local_room"] = None
                b["room"] = None
                b["_assigned_awaiting_confirm"] = False
                log(f"Arrived booking {bid} timed out after {wait_elapsed}m; releasing slot.")
                continue

            current_room = str(b.get("_local_room") or b.get("room") or "").strip()
            # If we recently assigned a room for this arrival, check whether live /rooms accepted them.
            if b.get("_assigned_awaiting_confirm") and current_room:
                rm_state = self.rooms_by_num.get(current_room, {})
                if str(rm_state.get("occupied_by") or "") == bid:
                    b["_in_house"] = True
                    b["_assigned_awaiting_confirm"] = False
                    continue
                if time.monotonic() - b.get("_assigned_at_mono", 0.0) < 1.5:
                    continue
                # Room was NOT occupied by this guest after a live /rooms refresh -> likely rejected
                # (too small or non-floor-1 step_free). Escalate requirements and retry!
                rejected = b.setdefault("_rejected_rooms", set())
                rejected.add(current_room)
                rej_rank = room_rank(rm_state.get("type")) or inferred_rank_from_number(current_room)
                cur_min = b.get("_min_rank_override") or room_rank(b.get("room_type")) or 1
                if rej_rank < 3 and cur_min <= rej_rank:
                    b["_min_rank_override"] = rej_rank + 1
                    b["room_type"] = {2: "double", 3: "family"}.get(rej_rank + 1, "family")
                elif not b.get("step_free"):
                    b["step_free"] = True
                b["_local_room"] = None
                b["room"] = None
                b["_assigned_awaiting_confirm"] = False
                log(
                    f"Room {current_room} did not check in {bid}; retrying with "
                    f"room_type={b.get('room_type')} step_free={b.get('step_free')}."
                )
                current_room = ""

            if current_room and self.is_room_usable_now(current_room, bid, b):
                b["_in_house"] = True
                continue

            # If booking metadata was somehow minimal (missing room_type), refresh /bookings once
            if not b.get("room_type"):
                self.refresh(force_bookings=True)

            reserved = self.active_reserved_rooms(exclude_bid=bid)
            rejected_rooms = set(b.get("_rejected_rooms") or ())
            wait_elapsed = max(0, now_m - arrived_at)

            # First try exact match including preferred floor & avoiding avoid_floors
            choice = choose_room(
                b, self.rooms, reserved | rejected_rooms, blocked, repair_pending, self.bookings_by_id, self.ai,
                allow_avoid_floor_fallback=False, allow_preferred_floor_mismatch=False,
            )

            # If no room on preferred floor is clean right now, check if a cleaner is already
            # finishing a matching room before the 30-minute walkout deadline.
            if not choice and wait_elapsed < 22:
                constraints = parse_comment_constraints(b, self.bookings_by_id, self.ai)
                if constraints["preferred_floors"]:
                    finishing_soon = False
                    for rm in self.rooms:
                        num = room_number(rm)
                        if (
                            num not in reserved
                            and num not in blocked
                            and rm.get("cleaner_inside")
                            and room_floor(num, rm) in constraints["preferred_floors"]
                            and is_room_suitable_for_booking(rm, b, constraints)
                        ):
                            started = self.clean_started.get(num, now_m)
                            if (started + 30) - arrived_at <= 27:
                                finishing_soon = True
                                break
                    if finishing_soon:
                        continue

            if not choice:
                choice = choose_room(
                    b, self.rooms, reserved | rejected_rooms, blocked, repair_pending, self.bookings_by_id, self.ai,
                    allow_avoid_floor_fallback=False, allow_preferred_floor_mismatch=True,
                )
            if not choice and wait_elapsed >= 20:
                choice = choose_room(
                    b, self.rooms, reserved | rejected_rooms, blocked, repair_pending, self.bookings_by_id, self.ai,
                    allow_avoid_floor_fallback=True, allow_preferred_floor_mismatch=True,
                )

            if choice:
                new_room = room_number(choice)
                reason = "arrival check-in" if not current_room else f"replace unusable pre-assigned {current_room}"
                if self.assign_booking_to_room(bid, new_room, reason):
                    b["_assigned_awaiting_confirm"] = True
                    b["_assigned_at_mono"] = time.monotonic()
            else:
                log(f"WAIT: No clean suitable room ready yet for arrived booking {bid} (waited {wait_elapsed}m).")

    # --- Notices ---

    def write_notice_alert_file(self, task: NoticeTask) -> None:
        try:
            with open("hotel_notice.txt", "a", encoding="utf-8") as f:
                f.write(
                    f"[{datetime.now().strftime('%H:%M:%S')} | hotel {format_minutes(task.received_at)}] "
                    f"deadline={format_minutes(task.deadline)} hold_until={format_minutes(task.hold_until)}\n"
                    f"Notice: {task.notice_text}\n"
                    f"Parsed -> vacate={sorted(task.vacate_rooms)}, clean={sorted(task.clean_rooms)}, "
                    f"repair={sorted(task.repair_rooms)}, manual_review={task.needs_manual_review}\n\n"
                )
        except OSError:
            pass

    def handle_notice(self, data: dict, occurred: int | None) -> None:
        text = str(data.get("text") or data.get("notice") or json.dumps(data))
        if text in self.notice_seen:
            return
        self.notice_seen.add(text)
        self.stats["notices"] += 1

        now_m = occurred if occurred is not None else (self.last_hotel_minute or 0)
        self.refresh(force_rooms=True, force_bookings=True)
        task = parse_notice(text, now_m, self.rooms, self.ai)
        self.notice_tasks.append(task)

        for rm in task.block_rooms | task.vacate_rooms:
            prev = self.blocked_until.get(rm)
            if task.hold_until is None or prev is None:
                self.blocked_until[rm] = task.hold_until
            else:
                self.blocked_until[rm] = max(prev, task.hold_until)

        for rm in sorted(task.repair_rooms):
            if rm not in self.repair_queue and rm != self.repair_room and rm not in self.repaired_notice_rooms:
                self.repair_queue.appendleft(rm)

        log("=" * 68)
        log("OPERATIONAL NOTICE RECEIVED")
        log(text)
        log(
            f"Parsed notice -> vacate={sorted(task.vacate_rooms)}, clean={sorted(task.clean_rooms)}, "
            f"repair={sorted(task.repair_rooms)}, deadline={format_minutes(task.deadline)}, "
            f"hold_until={format_minutes(task.hold_until)}, manual={task.needs_manual_review}"
        )
        log("=" * 68)
        self.write_notice_alert_file(task)
        self.process_notice_tasks()

    def process_notice_tasks(self) -> None:
        """Idempotently vacate, clean, and track repairs required by active notices."""
        now_m = self.last_hotel_minute or 0
        blocked = self.active_blocked_rooms()
        repair_pending = set(self.repair_queue) | ({self.repair_room} if self.repair_room else set())

        for task in self.notice_tasks:
            if task.completed:
                continue
            if task.hold_until is not None and now_m >= task.hold_until:
                task.completed = True
                continue

            # 1. Vacate any rooms that must be empty
            still_occupied = False
            for target in sorted(task.vacate_rooms):
                room = self.rooms_by_num.get(target)
                if not room:
                    continue
                live_occ = room.get("occupied_by")
                # Authoritative list of active bookings currently sitting in `target`
                bookings_here: list[str] = []
                for bid, b in self.bookings_by_id.items():
                    if b.get("_terminated"):
                        continue
                    cur_rm = str(b.get("_local_room") or b.get("room") or "").strip()
                    if cur_rm == target or (
                        not b.get("_local_room")
                        and live_occ not in (None, "", False)
                        and str(live_occ) == bid
                    ):
                        bookings_here.append(bid)

                if not bookings_here and live_occ not in (None, "", False):
                    # Occupied by an unknown booking ID: refresh /bookings and wait/alert
                    still_occupied = True
                    log(f"NOTICE: room {target} occupied by unknown {live_occ!r}; refreshing bookings.")
                    self.refresh(force_bookings=True)
                    continue

                for bid in bookings_here:
                    b = self.bookings_by_id[bid]
                    # If they have NOT arrived yet, we can either reassign or clear pre-assignment
                    reserved = self.active_reserved_rooms(exclude_bid=bid)
                    alt = choose_room(
                        b, self.rooms, reserved, blocked | task.vacate_rooms, repair_pending,
                        self.bookings_by_id, self.ai,
                        allow_avoid_floor_fallback=False, allow_preferred_floor_mismatch=True,
                    )
                    if not alt:
                        alt = choose_room(
                            b, self.rooms, reserved, blocked | task.vacate_rooms, repair_pending,
                            self.bookings_by_id, self.ai,
                            allow_avoid_floor_fallback=True, allow_preferred_floor_mismatch=True,
                        )
                    if alt:
                        new_rm = room_number(alt)
                        if self.assign_booking_to_room(bid, new_rm, f"notice relocation from {target}"):
                            self.stats["relocated"] += 1
                        else:
                            still_occupied = True
                    else:
                        still_occupied = True
                        log(f"URGENT NOTICE: no clean alternative room yet for {bid} in {target}; will retry.")

                # Re-check live occupancy after relocations
                occ_after = self.rooms_by_num.get(target, {}).get("occupied_by")
                if occ_after not in (None, "", False):
                    still_occupied = True

            # 2. Ensure required clean rooms are tracked as dirty until clean
            still_dirty = False
            for target in sorted(task.clean_rooms):
                room = self.rooms_by_num.get(target)
                if room and room.get("clean") is not True:
                    still_dirty = True
                    self.dirty_since.setdefault(target, now_m)

            # 3. Check repairs
            still_repairing = any(rm not in self.repaired_notice_rooms for rm in task.repair_rooms)

            if not still_occupied and not still_dirty and not still_repairing and not task.needs_manual_review:
                # Hold block remains via self.blocked_until until hold_until; task actions are done.
                log(f"Notice action checklist satisfied (rooms empty/clean/repaired); maintaining hold until {format_minutes(task.hold_until)}.")
                task.completed = True

    # --- Cleaning ---

    def dispatch_cleaning(self) -> None:
        now_m = self.last_hotel_minute or 0

        # Discover dirty unoccupied rooms from live /rooms
        for rm, room in self.rooms_by_num.items():
            if room.get("clean") is True:
                self.clean_started.pop(rm, None)
                self.dirty_since.pop(rm, None)
            elif room.get("clean") is False and room.get("occupied_by") in (None, "", False):
                self.dirty_since.setdefault(rm, now_m)

        # Reconcile active cleaners against live cleaner_inside
        active_inside = {rm for rm, r in self.rooms_by_num.items() if r.get("cleaner_inside")}
        for rm, started_at in list(self.clean_started.items()):
            r = self.rooms_by_num.get(rm)
            if not r or r.get("clean") is True:
                self.clean_started.pop(rm, None)
            elif not r.get("cleaner_inside") and now_m - started_at >= 30:
                self.clean_started.pop(rm, None)

        active_count = max(len(active_inside), len(self.clean_started))
        if active_count >= 2:
            return

        # Compute urgency sets
        notice_clean_rooms: set[str] = set()
        for t in self.notice_tasks:
            if not t.completed:
                notice_clean_rooms |= t.clean_rooms

        waiting_needs_floor1 = any(
            not b.get("_in_house") and not b.get("_terminated")
            and (b.get("step_free") or parse_comment_constraints(b, self.bookings_by_id).get("required_floor") == 1)
            and (b.get("_arrived_at") is not None or not (b.get("_local_room") or b.get("room")))
            for b in self.bookings_by_id.values()
        )
        waiting_needs_family = any(
            not b.get("_in_house") and not b.get("_terminated")
            and parse_comment_constraints(b, self.bookings_by_id).get("min_rank", 1) == 3
            and (b.get("_arrived_at") is not None or not (b.get("_local_room") or b.get("room")))
            for b in self.bookings_by_id.values()
        )

        # Build prioritized candidate list
        candidates: list[tuple[int, int, str]] = []
        for rm, dirty_at in list(self.dirty_since.items()):
            r = self.rooms_by_num.get(rm)
            if not r:
                continue
            if r.get("clean") is True or r.get("cleaner_inside"):
                continue
            if r.get("occupied_by") not in (None, "", False):
                continue
            if rm in self.clean_started:
                continue

            # Tier 0: active notice clean room, Tier 1: needed for waiting guest, Tier 2: oldest dirty
            tier = 2
            if rm in notice_clean_rooms:
                tier = 0
            elif (waiting_needs_floor1 and room_floor(rm, r) == 1) or (
                waiting_needs_family and (room_rank(r.get("type")) or inferred_rank_from_number(rm)) == 3
            ):
                tier = 1
            candidates.append((tier, dirty_at, rm))

        candidates.sort()
        for _, _, rm in candidates:
            if active_count >= 2:
                break
            resp = self.client.request("POST", "/clean", {"room": rm})
            if resp.get("_error"):
                detail = str(resp.get("_detail") or "").lower()
                if "already clean" in detail:
                    if rm in self.rooms_by_num:
                        self.rooms_by_num[rm]["clean"] = True
                    self.dirty_since.pop(rm, None)
                    continue
                if "busy" in detail or "cleaner" in detail:
                    break
                continue
            self.clean_started[rm] = now_m
            if rm in self.rooms_by_num:
                self.rooms_by_num[rm]["cleaner_inside"] = True
            active_count += 1
            log(f"Action sent: start cleaning room {rm}")

    # --- Replies & Repairs ---

    def resolve_room_for_message(self, msg: dict) -> str:
        if msg.get("room"):
            return str(msg["room"]).strip()
        m = re.search(r"\b([1-4]0[1-5])\b", msg.get("text") or "")
        if m:
            return m.group(1)
        bid = msg.get("booking_id") or ""
        if bid:
            for rm, r in self.rooms_by_num.items():
                if str(r.get("occupied_by") or "") == bid:
                    return rm
            b = self.bookings_by_id.get(bid)
            if b:
                return str(b.get("_local_room") or b.get("room") or "").strip()
        return ""

    def dispatch_replies(self) -> None:
        if not self.pending_messages:
            return

        # Classify all pending messages so safety messages always go first
        classified: list[tuple[int, int, str, dict, tuple[str, list[str], bool, bool, bool]]] = []
        for msg_id, msg in list(self.pending_messages.items()):
            if msg_id in self.replied_messages:
                self.pending_messages.pop(msg_id, None)
                continue
            res = classify_and_reply(msg["text"], self.ai)
            _, topics, escalate, _, _ = res
            priority = 0 if "safety" in topics else (1 if escalate else 2)
            classified.append((priority, msg.get("received_at") or 0, msg_id, msg, res))

        classified.sort(key=lambda item: (item[0], item[1]))
        for _, _, msg_id, msg, (reply, topics, escalate, repair_needed, clean_needed) in classified:
            room = self.resolve_room_for_message(msg)
            if repair_needed and room:
                if room not in self.repair_queue and room != self.repair_room:
                    if "safety" in topics:
                        self.repair_queue.appendleft(room)
                    else:
                        self.repair_queue.append(room)
                    log(f"Repair queued for room {room} from message {msg_id}.")
            elif clean_needed and room:
                r = self.rooms_by_num.get(room)
                if r and r.get("occupied_by") in (None, "", False):
                    self.dirty_since.setdefault(room, self.last_hotel_minute or 0)

            resp = self.client.request("POST", "/reply", {
                "message_id": msg_id,
                "text": reply,
                "topics": topics,
                "escalate": escalate,
            })
            if resp.get("_error"):
                detail = str(resp.get("_detail") or "").lower()
                if resp.get("_status") in (400, 409) and "already" in detail:
                    self.replied_messages.add(msg_id)
                    self.pending_messages.pop(msg_id, None)
                else:
                    log(f"Reply to {msg_id} failed; keeping in pending queue for retry.")
                continue

            self.replied_messages.add(msg_id)
            self.pending_messages.pop(msg_id, None)
            self.stats["replied"] += 1
            if escalate:
                self.stats["escalated"] += 1
            log(f"Action sent: reply to {msg_id} topics={topics} escalate={str(escalate).lower()}")

    def dispatch_repair(self) -> None:
        now_m = self.last_hotel_minute or 0
        if self.repair_started_at is not None:
            if now_m - self.repair_started_at < 45:
                return
            self.repair_started_at = None
            self.repair_room = None
        if now_m < self.repair_not_before or not self.repair_queue:
            return

        room = self.repair_queue.popleft()
        resp = self.client.request("POST", "/repair", {"room": room})
        if resp.get("_error"):
            detail = str(resp.get("_detail") or "")
            busy = re.search(r"busy until\s+(\d{1,2}:\d{2})", detail, re.I)
            if busy:
                until = hotel_minutes(busy.group(1))
                self.repair_not_before = until or (now_m + 5)
                self.repair_queue.appendleft(room)
                log(f"Repair person busy until {busy.group(1)}; room {room} requeued.")
            else:
                self.repair_queue.append(room)
                self.repair_not_before = now_m + 3
                log(f"Repair for room {room} failed; will retry.")
            return

        self.repair_started_at = now_m
        self.repair_room = room
        log(f"Action sent: send repair person to room {room}")

    # --- Main Loop ---

    def wait_or_check_active(self, wait_for_start: bool) -> bool:
        log("Checking whether a hotel day is active...")
        while True:
            initial = self.client.request("GET", "/status")
            if not initial.get("_error"):
                return True
            if initial.get("_status") == 409:
                if not wait_for_start:
                    log("No hotel day is running. Start a day on the interview page, then run this program again (or pass --wait).")
                    return False
                time.sleep(2.5)
                continue
            log("Could not read hotel status. Check your connection and API key, then retry.")
            return False

    def run(self, wait_for_start: bool = False) -> None:
        if not self.wait_or_check_active(wait_for_start):
            return

        log(
            f"Hotel agent started (AI helper: {'enabled' if self.ai.enabled else 'disabled / deterministic'}). "
            "Monitoring the hotel day."
        )
        self.refresh(force_rooms=True, force_bookings=True)

        while self.running:
            status = self.client.request("GET", "/status")
            if status.get("_error"):
                if status.get("_status") in (409, 410):
                    log("The hotel day is no longer active. Stopping cleanly.")
                    break
                time.sleep(max(1.5, POLL_SECONDS))
                continue

            hotel_time = status.get("hotel_time")
            parsed_min = hotel_minutes(hotel_time)
            if parsed_min is not None:
                self.last_hotel_minute = parsed_min

            if status.get("finished") is True or status.get("day_finished") is True:
                log(f"Hotel day finished at {hotel_time}.")
                break

            self.poll_events()
            self.refresh(skip_bookings=True)
            self.process_notice_tasks()
            self.handle_arrivals()
            self.refresh()
            self.dispatch_replies()
            self.dispatch_cleaning()
            self.dispatch_repair()
            time.sleep(max(0.5, POLL_SECONDS))

        log(
            f"Agent stopped. Summary: assigned={self.stats['assigned']}, "
            f"relocated={self.stats['relocated']}, cleaned={self.stats['cleaned']}, "
            f"repaired={self.stats['repaired']}, replied={self.stats['replied']} "
            f"(escalated={self.stats['escalated']}), notices={self.stats['notices']}."
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Azzurro Hotels autonomous operations agent")
    parser.add_argument("--wait", action="store_true", help="Wait until a hotel day starts instead of exiting on 409")
    args = parser.parse_args()

    api_key = os.environ.get("HOTEL_API_KEY", "").strip()
    if not api_key:
        raise SystemExit(
            "Missing HOTEL_API_KEY. Set it as an environment variable; "
            "do not paste the key into this source file."
        )

    class Tee:
        def __init__(self, *streams):
            self.streams = streams

        def write(self, value):
            for stream in self.streams:
                stream.write(value)
                stream.flush()

        def flush(self):
            for stream in self.streams:
                stream.flush()

    log_file = open("hotel_agent.log", "a", encoding="utf-8")
    sys.stdout = Tee(sys.__stdout__, log_file)
    try:
        client = HotelAPIClient(BASE_URL, api_key)
        agent = HotelAgent(client)
        agent.run(wait_for_start=args.wait)
    except KeyboardInterrupt:
        log("Stopped by user.")
    except Exception:
        log("Unexpected program error:")
        traceback.print_exc()
    finally:
        sys.stdout = sys.__stdout__
        log_file.close()


if __name__ == "__main__":
    main()
