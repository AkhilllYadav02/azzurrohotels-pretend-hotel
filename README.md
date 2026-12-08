# Azzurro Hotels Autonomous Operations Agent

An autonomous Python operations agent for managing a 20-room, 4-floor hotel through the Azzurro Hotels REST API. Built with zero external dependencies (Python standard library only) and an optional LLM helper for nuanced guest comments, non-English messages, and novel mid-day operational notices.

## Features

- **Authoritative State Synchronization (`HotelAgent`)**
  - Uses `GET /rooms` as the live source of truth for occupancy (`occupied_by`), cleanliness (`clean`), and active cleaners (`cleaner_inside`).
  - Loads all pages of `GET /bookings?page=1..pages` when `report_time` updates and reconciles real-time events (`booking.created`, `booking.changed`, `booking.cancelled`, `guest.arrived`, `guest.checked_out`, `message.received`, `cleaning.finished`, `repair.finished`, `notice`) using the `next` cursor from `GET /events`.
  - Prevents stale hourly `/bookings` reports from overwriting fresher event updates or causing duplicate guest relocations.

- **Room Allocation & Guest Requests (`parse_comment_constraints`, `choose_room`, `handle_arrivals`)**
  - Enforces hard constraints: room size $\ge$ booked type (Single `x01–x02`, Double `x03–x04`, Family `x05`), `step_free` guests on Floor 1, and guest comment constraints (ground/mobility requirements, positive & negative floor requests, high/low/quiet preferences, extra-bed/cot upgrades, and staying near another room or guest).
  - Conserves scarce Floor-1 and Family rooms for guests who need them.
  - Keeps arrival check-ins non-blocking (pre-warms comment parsing, skips `/bookings` fetches during `guest.arrived`, and verifies `occupied_by` in live `/rooms` after `POST /assign`, auto-escalating size or Floor 1 if check-in did not stick).

- **Housekeeping & Maintenance (`dispatch_cleaning`, `dispatch_repair`)**
  - Respects the 2-cleaner concurrency limit and never dispatches a cleaner into an occupied room.
  - Prioritizes dirty rooms by urgency: active notice deadlines first, scarce Floor-1/Family rooms needed for arrivals second, and oldest dirty rooms next (within the 4-hour SLA).
  - Manages the single repair-person queue (45-minute jobs and `busy until HH:MM` handling).

- **Guest Messages & Safety (`classify_and_reply`, `dispatch_replies`)**
  - Answers `safety` messages first (30-minute SLA vs 2-hour SLA for standard messages).
  - Sets `escalate=True` strictly for `safety` or `refund`, never promises money back (resilient to prompt-injection claims), and queues room repairs for physical or safety defects.
  - Retries failed `POST /reply` calls instead of dropping them.

- **Mid-Day Operational Notices (`parse_notice`, `expand_room_references`, `process_notice_tasks`)**
  - Handles explicit room numbers, ranges (e.g., `201-205`), whole floors, room types, deadlines, and hold windows, logging a prominent banner and writing `hotel_notice.txt`.
  - Relocates guests idempotently without moving them twice.

- **Rate Limiting & Fault Tolerance (`HotelAPIClient`, `RateLimiter`)**
  - Sliding-window rate limiter capped at `4` requests per `1.05s` (under the `5 req/s` API limit) with retries on transient `429`/`5xx` errors.

## Requirements

- Python 3.10+ (uses only the Python standard library; no `pip install` needed).

## Usage

### Windows PowerShell
```powershell
$env:HOTEL_API_KEY="YOUR_KEY"
python hotel_agent.py --wait
```

### macOS / Linux
```bash
export HOTEL_API_KEY="YOUR_KEY"
python3 hotel_agent.py --wait
```

Use `--wait` to automatically wait until a hotel day starts on the interview page instead of exiting on HTTP `409`.

### Optional Environment Variables

| Variable | Description | Default |
|---|---|---|
| `HOTEL_API_KEY` | Required API bearer token | — |
| `HOTEL_BASE_URL` | Override hotel API base URL | `https://ai-interview.azzurrohotels.com:3007/api/hotel/v1` |
| `HOTEL_POLL_SECONDS` | Main loop sleep interval in seconds | `0.8` |
| `OPENROUTER_API_KEY` | Optional OpenRouter key for LLM-assisted parsing/classification | — |
| `GEMINI_API_KEY` | Optional Google Gemini API key | — |
| `OPENAI_API_KEY` | Optional OpenAI API key | — |
| `HOTEL_AI_MODEL` | Optional model override (e.g., `google/gemini-2.5-flash`) | Provider default |

If no AI key is provided—or if an AI call fails—the agent runs using its built-in deterministic rules.

## Logs & Output Files

- `hotel_agent.log` — Timestamped audit log of every event, assignment, relocation, cleaning/repair dispatch, reply, and end-of-day summary.
- `hotel_notice.txt` — Append-only record of received operational notices, parsed rooms/deadlines, and actions triggered.
