"""Build the product's demo event: data/demo/demo_event.pgn (git-ignored) from the Part 1 sample.

Run inside srun (it reads data/), from the repo root:
    srun -p interactive --cpus-per-task=2 --mem=8G --time=00:20:00 \
        python -m product.build_demo_event --config config/cluster.yaml

Games: blitz, with clocks, no BOT and at least 20 plies, from data/raw/lichess_2026-09_sample.pgn.
The largest blitz arena if it has at least 150 such games; otherwise the games of the 60 most active
blitz players (fixed seed for ties and for the cap of 400 games). Games are never selected by score.
Players are renamed Player 001, Player 002, ... consistently (order of first appearance). Only the headers
in KEEP_HEADERS are kept, so Site, the title headers and any ID or link header are dropped; comments keep
only [%clk] and [%eval]. Event becomes "Demo Blitz Event" and dates move to a fictional day, keeping the
games' relative times. The output is checked for source usernames and Site IDs; only counts are logged.
"""

import random
import re
import sys
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

from src.common.config import build_arg_parser, load_config
from src.common.logging_setup import setup_logging
from src.ingestion.parse_games import RESULTS, Rejected, parse_time_control
from product.pgn import normalise_text, split_games, unescape

STEP = "product_build_demo_event"
SEED = 20260901
MIN_PLIES = 20
MIN_ARENA_GAMES = 150
N_PLAYERS = 60
MAX_GAMES = 400
DEMO_EVENT = "Demo Blitz Event"
DEMO_START = datetime(2030, 3, 14, 18, 0, 0, tzinfo=timezone.utc)  # fictional
KEEP_HEADERS = ("Event", "White", "Black", "Result", "UTCDate", "UTCTime", "WhiteElo", "BlackElo",
                "WhiteRatingDiff", "BlackRatingDiff", "ECO", "Opening", "TimeControl", "Termination")
COMMENT_RE = re.compile(r"\{([^}]*)\}")
KEEP_COMMENT_RE = re.compile(r"\[%(?:clk|eval) [^\]]+\]")
SITE_ID_RE = re.compile(r"/([A-Za-z0-9]{8})/?$")
ARENA_RE = re.compile(r"lichess\.org/tournament/", re.IGNORECASE)


@dataclass
class SourceGame:
    index: int
    tags: dict[str, str]   # first occurrence of each header, unescaped
    movetext: str

    @property
    def started_at(self) -> datetime | None:
        try:
            return datetime.strptime(f"{self.tags['UTCDate']} {self.tags['UTCTime']}",
                                     "%Y.%m.%d %H:%M:%S").replace(tzinfo=timezone.utc)
        except (KeyError, ValueError):
            return None


def read_source(text: str) -> list[SourceGame]:
    out = []
    for g in split_games(normalise_text(text)):
        tags: dict[str, str] = {}
        for t, v in g.headers:
            tags.setdefault(t, unescape(v))
        out.append(SourceGame(g.index, tags, g.movetext))
    return out


def eligible(g: SourceGame) -> bool:
    """Blitz, clocks on at least MIN_PLIES plies, no BOT, standard chess, both Elos, complete record."""
    tokens = g.movetext.split()
    if not tokens or tokens[-1] not in RESULTS or g.tags.get("Variant"):
        return False
    if "BOT" in (g.tags.get("WhiteTitle"), g.tags.get("BlackTitle")):
        return False
    try:
        if parse_time_control(g.tags.get("TimeControl", ""))[2] != "blitz":
            return False
    except Rejected:
        return False
    if not all((g.tags.get(k) or "").isdigit() for k in ("WhiteElo", "BlackElo")):
        return False
    if not g.tags.get("White") or not g.tags.get("Black") or g.started_at is None:
        return False
    return g.movetext.count("[%clk") >= MIN_PLIES


def select(games: list[SourceGame], seed: int = SEED) -> tuple[list[SourceGame], str, dict[str, int]]:
    """The demo's games (by start time), the selection mode and counts for the log."""
    rng = random.Random(seed)
    arenas = Counter(g.tags["Event"] for g in games if ARENA_RE.search(g.tags.get("Event", "")))
    stats = {"eligible_games": len(games), "arenas": len(arenas),
             "largest_arena_games": arenas.most_common(1)[0][1] if arenas else 0}
    if arenas and stats["largest_arena_games"] >= MIN_ARENA_GAMES:
        event = arenas.most_common(1)[0][0]
        chosen, mode = [g for g in games if g.tags["Event"] == event], "largest_arena"
    else:
        counts = Counter(name.lower() for g in games for name in (g.tags["White"], g.tags["Black"]))
        names = sorted(counts)
        rng.shuffle(names)  # random tie-break, fixed by the seed
        top = set(sorted(names, key=lambda n: -counts[n])[:N_PLAYERS])
        chosen = [g for g in games if g.tags["White"].lower() in top or g.tags["Black"].lower() in top]
        mode = "most_active_players"
        stats["games_of_top_players"] = len(chosen)
        if len(chosen) > MAX_GAMES:
            chosen = rng.sample(chosen, MAX_GAMES)
    chosen.sort(key=lambda g: (g.started_at, g.index))
    stats["selected_games"] = len(chosen)
    return chosen, mode, stats


def clean_comments(movetext: str) -> str:
    """Keep only [%clk ...] and [%eval ...] inside comments; drop comments left empty."""
    def keep(m: re.Match) -> str:
        kept = KEEP_COMMENT_RE.findall(m.group(1))
        return "{ " + " ".join(kept) + " }" if kept else ""
    return re.sub(r"  +", " ", COMMENT_RE.sub(keep, movetext))


def _escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"')


def transform(games: list[SourceGame], event: str = DEMO_EVENT, start: datetime = DEMO_START) -> tuple[str, int]:
    """Renamed, re-dated demo PGN text and the number of distinct players."""
    rename: dict[str, str] = {}
    for g in games:
        for side in ("White", "Black"):
            key = g.tags[side].lower()
            rename.setdefault(key, f"Player {len(rename) + 1:03d}")
    starts = [g.started_at for g in games if g.started_at is not None]
    shift = (start - min(starts)) if starts else timedelta(0)
    records = []
    for g in games:
        tags = {k: g.tags[k] for k in KEEP_HEADERS if k in g.tags}
        tags["Event"] = event
        tags["White"], tags["Black"] = rename[g.tags["White"].lower()], rename[g.tags["Black"].lower()]
        if g.started_at is not None:
            t = g.started_at + shift
            tags["UTCDate"], tags["UTCTime"] = t.strftime("%Y.%m.%d"), t.strftime("%H:%M:%S")
        else:
            tags.pop("UTCDate", None)
            tags.pop("UTCTime", None)
        header = "\n".join(f'[{k} "{_escape(tags[k])}"]' for k in KEEP_HEADERS if k in tags)
        records.append(f"{header}\n\n{clean_comments(g.movetext).strip()}\n")
    return "\n".join(records), len(rename)


def leak_check(text: str, usernames: set[str], site_ids: set[str]) -> dict[str, int]:
    """Counts of possible leaks in the demo text (all must be 0)."""
    problems = Counter()
    lowered = text.lower()
    problems["links"] = lowered.count("http") + lowered.count("lichess.org")
    problems["site_ids"] = sum(1 for s in site_ids if s in text)
    for line in text.split("\n"):
        m = re.match(r'^\[(\w+) "(.*)"\]$', line)
        if not m:
            continue
        tag, value = m.groups()
        if tag not in KEEP_HEADERS:
            problems["unexpected_headers"] += 1
        if tag in ("White", "Black"):
            problems["names_not_renamed"] += not re.fullmatch(r"Player \d{3,}", value)
        if tag in ("White", "Black", "Event"):
            tokens = {t.lower() for t in re.findall(r"[A-Za-z0-9_-]+", value)} | {value.lower()}
            problems["username_tokens"] += len(tokens & usernames)
    return dict(problems)


def main() -> None:
    parser = build_arg_parser("Build data/demo/demo_event.pgn from the Part 1 sample")
    parser.add_argument("--sample", help="source PGN (default: {data_dir}/raw/lichess_2026-09_sample.pgn)")
    parser.add_argument("--out", help="output PGN (default: {data_dir}/demo/demo_event.pgn)")
    args = parser.parse_args()
    cfg = load_config(args.config)
    log = setup_logging(STEP, cfg["paths"]["log_dir"])
    data_dir = Path(cfg["paths"]["data_dir"])
    sample = Path(args.sample).expanduser() if args.sample else data_dir / "raw" / "lichess_2026-09_sample.pgn"
    out = Path(args.out).expanduser() if args.out else data_dir / "demo" / "demo_event.pgn"

    games = read_source(sample.read_text(encoding="utf-8"))
    log.info("source records=%d", len(games))
    chosen, mode, stats = select([g for g in games if eligible(g)])
    log.info("selection mode=%s %s", mode, stats)
    if len(chosen) < 50:
        log.error("only %d games selected: not enough for a demo", len(chosen))
        sys.exit(1)

    text, n_players = transform(chosen)
    usernames = {g.tags[s].lower() for g in chosen for s in ("White", "Black")}
    site_ids = {m.group(1) for g in chosen if (m := SITE_ID_RE.search(g.tags.get("Site", "")))}
    problems = leak_check(text, usernames, site_ids)
    log.info("leak check: %s (source usernames checked=%d, site ids checked=%d)",
             problems, len(usernames), len(site_ids))
    if any(problems.values()):
        log.error("leak check failed: nothing written")
        sys.exit(1)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(text, encoding="utf-8")
    log.info("wrote %s games=%d players=%d bytes=%d", out, len(chosen), n_players, len(text.encode()))


if __name__ == "__main__":
    main()
