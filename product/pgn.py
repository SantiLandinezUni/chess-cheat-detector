"""Uploaded PGN -> canonical Lichess-style records that src/ingestion/parse_games.py parses unchanged.

Uploads come from any platform. Before parsing, every game is normalised:
  - line endings to \\n, trailing spaces removed, a UTF-8 BOM dropped (Windows-1252 if not UTF-8, with a warning);
  - Site is always replaced with a synthetic per-upload ID (u0000001, u0000002, ...): the original Site
    value is never parsed, stored or returned;
  - a TimeControl of whole seconds "N" becomes "N+0" (warning); FIDE-style multi-period controls
    ("40/5400+30:1800+30") are not scored, with their own reason;
  - missing non-scoring headers are filled in, with a warning each: Event, UTCDate (from Date when it is a
    full date), UTCTime (from Time), Termination. Elo ratings and clocks are never filled in.
The records are then joined and split on parse_games.RECORD_DELIMITER, as Hadoop splits a dump, and parsed
with parse_games.parse_partition, so move times, time classes and checks are those of the lake.
"""

import re
from dataclasses import dataclass, field

from src.ingestion.parse_games import RECORD_DELIMITER

HEADER_RE = re.compile(r'^\[([A-Za-z0-9_]+)\s+"((?:[^"\\]|\\.)*)"\s*\]$')
DATE_RE = re.compile(r"^\d{4}\.\d{2}\.\d{2}$")
TIME_RE = re.compile(r"^\d{2}:\d{2}:\d{2}$")
SECONDS_ONLY_RE = re.compile(r"^\d+$")
MULTI_PERIOD_RE = re.compile(r"[:/]")  # 40/5400+30:1800+30, 5400+30:1800+30, 40/7200
UPLOAD_MONTH = "upload"
PLACEHOLDER_DATE = "1970.01.01"
FILLED_EVENT = "Uploaded event"
FILLED_TERMINATION = "Unknown"
STANDARD_VARIANTS = {"", "standard", "chess", "normal"}

WARNINGS = {
    "event_filled": "No Event header: set to \"Uploaded event\"",
    "utc_date_from_date": "No UTCDate header: taken from Date",
    "utc_date_filled": "No usable date: shown as unknown",
    "utc_time_from_time": "No UTCTime header: taken from Time",
    "utc_time_filled": "No UTCTime header: shown as unknown",
    "termination_filled": "No Termination header: set to \"Unknown\"",
    "time_control_seconds_only": "TimeControl without increment (\"N\"): read as \"N+0\"",
    "decoded_cp1252": "File is not UTF-8: read as Windows-1252",
}


@dataclass
class UploadGame:
    """One game of an upload: its headers (in file order, values still PGN-escaped) and movetext."""
    index: int                     # 1-based position in the upload
    headers: list[tuple[str, str]]
    movetext: str
    game_ref: str = ""             # synthetic Site ID, also the game_id parse_games derives from it
    warnings: list[str] = field(default_factory=list)
    pre_reason: str | None = None  # not-scored reason known before parsing (multi-period control, variant)
    tags: dict[str, str] = field(default_factory=dict)  # canonical headers (set by canonicalise), escaped

    def header(self, tag: str) -> str | None:
        """Canonical header value once canonicalise has run, else the file's first value; unescaped."""
        if self.tags:
            return unescape(self.tags[tag]) if tag in self.tags else None
        for t, v in self.headers:
            if t == tag:
                return unescape(v)
        return None


def unescape(value: str) -> str:
    return value.replace('\\"', '"').replace("\\\\", "\\")


def decode_upload(data: bytes) -> tuple[str, list[str]]:
    """Bytes of an upload as text (UTF-8, BOM dropped; Windows-1252 as a fallback) and upload warnings."""
    try:
        return data.decode("utf-8-sig"), []
    except UnicodeDecodeError:
        return data.decode("cp1252", errors="replace"), ["decoded_cp1252"]


def normalise_text(text: str) -> str:
    """\\r\\n and \\r to \\n, NUL removed, trailing whitespace of every line removed."""
    text = text.replace("\r\n", "\n").replace("\r", "\n").replace("\x00", "")
    return "\n".join(line.rstrip() for line in text.split("\n"))


def split_games(text: str) -> list[UploadGame]:
    """Split normalised PGN text into games: a header block, then movetext, until the next header block.

    A line is a header only outside a { } comment, so a wrapped comment starting with "[" stays movetext.
    Lines starting with % (PGN escape) are skipped. Text before the first header block becomes a game with
    no headers (it fails parsing and is reported as an error)."""
    games: list[UploadGame] = []
    headers: list[tuple[str, str]] = []
    moves: list[str] = []
    in_comment = False

    def flush() -> None:
        if headers or any(m.strip() for m in moves):
            games.append(UploadGame(len(games) + 1, list(headers), "\n".join(m for m in moves if m.strip())))

    for line in text.split("\n"):
        stripped = line.strip()
        if not in_comment and stripped.startswith("%"):
            continue
        m = HEADER_RE.match(stripped) if not in_comment else None
        if m:
            if moves and any(x.strip() for x in moves):
                flush()
                headers, moves = [], []
            headers.append((m.group(1), m.group(2)))
            continue
        moves.append(line)
        in_comment = _comment_state(line, in_comment)
    flush()
    return games


def _comment_state(line: str, in_comment: bool) -> bool:
    """Whether a { } comment is still open at the end of the line (; starts a rest-of-line comment)."""
    for ch in line:
        if in_comment:
            if ch == "}":
                in_comment = False
        elif ch == "{":
            in_comment = True
        elif ch == ";":
            break
    return in_comment


def canonicalise(game: UploadGame) -> str:
    """The game as a Lichess-style record: Event first, a synthetic Site, filled headers, then movetext."""
    game.game_ref = f"u{game.index:07d}"
    tags: dict[str, str] = {}
    for tag, value in game.headers:
        tags.setdefault(tag, value)  # first occurrence wins
    tags.pop("Site", None)

    if not (tags.get("Event") or "").strip() or tags.get("Event") == "?":
        tags["Event"] = FILLED_EVENT
        game.warnings.append("event_filled")
    if not DATE_RE.match(tags.get("UTCDate", "")):
        date = tags.get("Date", "")
        if DATE_RE.match(date):
            tags["UTCDate"] = date
            game.warnings.append("utc_date_from_date")
        else:
            tags["UTCDate"] = PLACEHOLDER_DATE
            game.warnings.append("utc_date_filled")
    if not TIME_RE.match(tags.get("UTCTime", "")):
        t = tags.get("Time", "")
        if TIME_RE.match(t):
            tags["UTCTime"] = t
            game.warnings.append("utc_time_from_time")
        else:
            tags["UTCTime"] = "00:00:00"
            game.warnings.append("utc_time_filled")
    if not (tags.get("Termination") or "").strip() or tags.get("Termination") == "?":
        tags["Termination"] = FILLED_TERMINATION
        game.warnings.append("termination_filled")

    tc = (tags.get("TimeControl") or "").strip()
    if SECONDS_ONLY_RE.match(tc):
        tags["TimeControl"] = f"{tc}+0"
        game.warnings.append("time_control_seconds_only")
    elif MULTI_PERIOD_RE.search(tc):
        game.pre_reason = "multi_period_time_control"
    if (tags.get("Variant") or "").strip().lower() not in STANDARD_VARIANTS:
        game.pre_reason = game.pre_reason or "non_standard_variant"

    game.tags = dict(tags)
    lines = [f'[Event "{tags.pop("Event")}"]', f'[Site "https://upload.invalid/{game.game_ref}"]']
    lines += [f'[{t} "{v}"]' for t, v in tags.items()]
    return "\n".join(lines) + "\n\n" + game.movetext.strip() + "\n"


def hadoop_records(records: list[str]) -> list[tuple[int, str]]:
    """Join canonical records and split them on RECORD_DELIMITER the way parse_games reads a dump:
    (offset, text) pairs where every record but the first lost its "[Event " prefix."""
    text = "\n".join(records)
    out, offset = [], 0
    for i, part in enumerate(text.split(RECORD_DELIMITER)):
        out.append((offset if i else 0, part))
        offset += len(part) + len(RECORD_DELIMITER)
    return out
