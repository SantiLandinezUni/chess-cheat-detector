"""Score an uploaded event offline: PGN -> parse_games -> move messages -> scorer.Scorer -> review queue.

Pure Python: no Spark session, Kafka broker or database. The pieces are the pipeline's own:
  - parsing, move times, time classes and quarantine checks: parse_games.parse_partition on records split
    with RECORD_DELIMITER (product/pgn.py makes any upload look like a Lichess dump first);
  - player_ref = ids.make_player_id(name, key) with a random key per request: stable within one upload,
    not linkable to the lake's player_id or to another upload;
  - the lichess.moves message of every move, as replay_producer.load_moves maps a lake move (clock and
    move_time stored as float32, as in the lake), and its population rules (no BOT, n_plies > 0, no
    correspondence) as not-scored reasons;
  - scorer.Scorer with emit_every = 1 and a CaptureProducer instead of Kafka: one running score per move of
    the mover, and the final score of both players at the last move (the scorer's own final rows).
"""

import json
import logging
import secrets
import time
from collections import defaultdict
from datetime import datetime, timezone
from functools import lru_cache
from typing import Any

import chess.pgn
import numpy as np

from src.common.ids import make_player_id
from src.ingestion.parse_games import PLAYER_RE, Rejected, parse_partition, parse_time_control
from src.streaming.scorer import (
    EXCLUDED_TIME_CLASSES, LOW_CLOCK_SHARE, RULE_VERSION, SCORE_VALUES, Baselines, Scorer, band_of, load_baselines,
)
from product import explain
from product.pgn import (
    UPLOAD_MONTH, WARNINGS, UploadGame, canonicalise, decode_upload, hadoop_records, normalise_text, split_games,
)
from product.settings import load_settings, repo_path

log = logging.getLogger("product.engine")


class _NoGameRepr(logging.Filter):
    """python-chess logs a parse error as "%s while parsing %r" with the Game, whose repr names both
    players: keep the error, drop the game (no names in the logs)."""

    def filter(self, record: logging.LogRecord) -> bool:
        if isinstance(record.args, tuple) and any(isinstance(a, chess.pgn.GameNode) for a in record.args):
            kept = tuple(a for a in record.args if not isinstance(a, chess.pgn.GameNode))
            record.msg = "%s while parsing an uploaded game" if kept else "parse error in an uploaded game"
            record.args = kept[:1]
        return True


logging.getLogger("chess.pgn").addFilter(_NoGameRepr())
SCORES_TOPIC = "product.scores"   # never sent anywhere: CaptureProducer keeps the messages in memory
HEADER_FIELDS = {"Event": "event", "Round": "round", "UTCDate": "date", "UTCTime": "time",
                 "TimeControl": "time_control", "Result": "result", "Termination": "termination",
                 "ECO": "eco", "Opening": "opening"}
FILLED_HEADER_WARNINGS = {"UTCDate": "utc_date_filled", "UTCTime": "utc_time_filled"}
HIST_STEP = 0.25
HIST_MAX = 5.0


class TooManyGames(ValueError):
    """The upload has more games than limits.max_games."""


class CaptureProducer:
    """Stands in for confluent_kafka.Producer (pattern of FakeProducer in tests/test_scorer_handoff.py):
    keeps every score message in memory and acknowledges it at once."""

    def __init__(self) -> None:
        self.messages: list[dict[str, Any]] = []

    def produce(self, _topic: str, key: bytes, value: bytes, timestamp: int, on_delivery: Any) -> None:
        self.messages.append(json.loads(value))
        on_delivery(None, None)

    def poll(self, _t: float = 0) -> int:
        return 0

    def flush(self, _t: float = 0) -> int:
        return 0


@lru_cache(maxsize=1)
def product_baselines() -> tuple[Baselines, dict[str, Any]]:
    """Baselines from config/product.yaml (loaded once) and their manifest; the file's sha256 is checked."""
    import hashlib

    cfg = load_settings()["baselines"]
    path, manifest_path = repo_path(cfg["path"]), repo_path(cfg["manifest"])
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    if digest != manifest["sha256"]:
        raise RuntimeError(f"{path.name}: sha256 differs from {manifest_path.name}")
    return load_baselines(str(path)), manifest


def f32(x: float | None) -> float | None:
    """Value as the lake stores it (float32), back as a Python float."""
    return None if x is None else float(np.float32(x))


def move_messages(game_row: tuple, moves: list[tuple]) -> list[dict[str, Any]]:
    """lichess.moves values of one parsed game, as replay_producer.load_moves maps lake rows."""
    (game_id, _m, _e, _t, _tc, base, _inc, time_class, _s, _w, _b, white_elo, black_elo) = game_row[:13]
    n_plies = game_row[22]
    out = []
    for (_g, ply, color, player_id, _san, _uci, clock, move_time, eval_cp, eval_mate, _m2, _tc2) in moves:
        out.append({"game_id": game_id, "ply": ply, "player_id": player_id, "color": color,
                    "time_class": time_class, "elo": white_elo if color == "w" else black_elo,
                    "clock": f32(clock), "move_time": f32(move_time), "eval": eval_cp, "eval_mate": eval_mate,
                    "base_seconds": base, "is_last": ply == n_plies, "timestamp": 0})
    return out


def population_reason(game_row: tuple) -> str | None:
    """The replay producer's population rules as not-scored reasons (no BOT, n_plies > 0, no correspondence)."""
    if game_row[7] in EXCLUDED_TIME_CLASSES:
        return "correspondence"
    if game_row[17]:
        return "bot_game"
    if game_row[22] == 0:
        return "no_moves"
    return None


def score_messages(messages: list[dict[str, Any]], baselines: Baselines, emit_every: int = 1
                   ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Run the scorer over move messages (game after game): (final rows, captured score messages)."""
    producer = CaptureProducer()
    scorer = Scorer(baselines, "product", emit_every, producer, SCORES_TOPIC)
    scorer.assign(0, 0)
    for offset, v in enumerate(messages):
        scorer.on_move(v, 0, offset, 0.0)
    scorer.finish_all("shutdown")  # nothing should be left: every game ends with is_last
    return scorer.final_rows, producer.messages


def _round(x: Any, nd: int = 4) -> Any:
    return round(x, nd) if isinstance(x, float) else x


def _scrub(text: str, names: list[str]) -> str:
    for name in sorted(names, key=len, reverse=True):
        if name:
            text = text.replace(name, "<player>")
    return text


def score_upload(data: bytes, *, pseudonymise: bool = True, include_moves: bool = False,
                 include_running: bool = False, high: float | None = None, elevated: float | None = None,
                 max_games: int | None = None) -> dict[str, Any]:
    """Score one uploaded PGN in memory and return the API response (product/schemas.py ScoreResponse)."""
    t0 = time.perf_counter()
    settings = load_settings()
    high = float(settings["tiers"]["high_risk"] if high is None else high)
    elevated = float(settings["tiers"]["elevated"] if elevated is None else elevated)
    thresholds = {"elevated": elevated, "high_risk": high}
    baselines, manifest = product_baselines()

    text, upload_warnings = decode_upload(data)
    games = split_games(normalise_text(text))
    if max_games is not None and len(games) > max_games:
        raise TooManyGames(f"{len(games)} games in the upload; the limit is {max_games}")
    records = [canonicalise(g) for g in games]
    split = hadoop_records(records) if records else []
    if len(split) != len(games):  # cannot happen: canonical records hold no blank line before "[Event "
        raise RuntimeError("record split out of step with the games")

    key = secrets.token_bytes(32)
    run_ts = datetime.now(timezone.utc)
    parsed = list(parse_partition(split, UPLOAD_MONTH, key, run_ts))
    names = sorted({n for r in records for n in PLAYER_RE.findall(r) if n})

    # Messages of the games in the scorer's population; everything else gets a reason
    messages: list[dict[str, Any]] = []
    game_info: dict[str, dict[str, Any]] = {}
    for g, (kind, payload) in zip(games, parsed):
        info: dict[str, Any] = {"game": g, "reason": g.pre_reason, "row": None, "moves": [], "error": None}
        if kind == "bad":
            _month, _gid, _stage, code, detail, _excerpt, _ts = payload
            info["reason"] = info["reason"] or explain.parse_error_reason(code, detail)
            info["error"] = {"game_index": g.index, "code": code, "detail": _scrub(detail, names)}
        else:
            row, moves, _identity = payload
            info["row"], info["moves"] = row, moves
            info["reason"] = info["reason"] or population_reason(row)
            if info["reason"] is None:
                messages.extend(move_messages(row, moves))
        game_info[g.game_ref] = info

    final_rows, captured = score_messages(messages, baselines)
    finals = {(r["game_id"], r["color"]): r for r in final_rows}
    running: dict[tuple[str, str], dict[int, float | None]] = defaultdict(dict)
    for m in captured:
        running[(m["game_id"], m["color"])][m["ply"]] = m["risk_score"]
    for k, r in finals.items():  # the final point carries the unrounded final score
        running[k][r["n_plies"]] = r["risk_score"]

    out_games = []
    for gid, info in game_info.items():
        out_games.append(_game_out(info, finals, running, baselines, key, pseudonymise, include_moves,
                                   include_running, high, elevated, thresholds))
    out_games.sort(key=lambda g: (g["risk_score"] is None, -(g["risk_score"] or 0.0), g["index"]))
    for rank, g in enumerate(out_games, start=1):
        g["rank"] = rank

    response = {
        "product": {"name": settings["product"]["name"], "tagline": settings["product"]["tagline"]},
        "rule_version": RULE_VERSION,
        "baselines": {"file": manifest["file"], "months": manifest["months"], "sha256": manifest["sha256"]},
        "thresholds": thresholds,
        "pseudonymised": pseudonymise,
        "generated_at": run_ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "summary": _summary(out_games, upload_warnings, len([i for i in game_info.values() if i["error"]])),
        "games": out_games,
        "players": _players(out_games),
        "errors": [i["error"] for i in game_info.values() if i["error"]],
    }
    log.info("scored upload: games=%d player_games_scored=%d errors=%d seconds=%.2f",
             len(out_games), response["summary"]["player_games_scored"], len(response["errors"]),
             time.perf_counter() - t0)
    return response


def _game_out(info: dict[str, Any], finals: dict, running: dict, baselines: Baselines, key: bytes,
              pseudonymise: bool, include_moves: bool, include_running: bool, high: float, elevated: float,
              thresholds: dict[str, float]) -> dict[str, Any]:
    g: UploadGame = info["game"]
    row = info["row"]
    headers = {out: g.header(tag) for tag, out in HEADER_FIELDS.items()}
    for tag, warning in FILLED_HEADER_WARNINGS.items():
        if warning in g.warnings:
            headers[HEADER_FIELDS[tag]] = None
    if "event_filled" in g.warnings:
        headers["event"] = None
    time_class = row[7] if row else _header_time_class(g)
    base = row[5] if row else None
    headers["time_class"] = time_class

    players = {}
    for color, side in (("w", "white"), ("b", "black")):
        name = g.header("White" if color == "w" else "Black")
        name = name if name and name not in ("?", "-") else None
        elo = (row[11] if color == "w" else row[12]) if row else _int(g.header("WhiteElo" if color == "w" else "BlackElo"))
        players[side] = _player_game(info, color, name, elo, time_class, finals, running, baselines, key,
                                     pseudonymise, include_running, high, elevated, thresholds)
    scores = [p["risk_score"] for p in players.values() if p["risk_score"] is not None]
    risk = max(scores) if scores else None
    out = {
        "index": g.index, "rank": 0, "game_ref": g.game_ref, "headers": headers,
        "status": "scored" if risk is not None else "not_scored",
        "not_scored_reason": None if risk is not None else _game_reason(players),
        "risk_score": _round(risk), "tier": explain.tier_of(risk, high, elevated),
        "n_plies": row[22] if row else None, "players": players,
        "warnings": [WARNINGS[w] for w in g.warnings],
        "moves": None,
    }
    if include_moves and row:
        out["moves"] = [{"ply": m[1], "color": m[2], "san": m[4], "clock_s": _round(f32(m[6]), 3),
                         "move_time_s": _round(f32(m[7]), 3),
                         "low_clock": (m[6] < LOW_CLOCK_SHARE * base) if m[6] is not None and base is not None else None}
                        for m in info["moves"]]
    return out


def _player_game(info: dict[str, Any], color: str, name: str | None, elo: int | None, time_class: str | None,
                 finals: dict, running: dict, baselines: Baselines, key: bytes, pseudonymise: bool,
                 include_running: bool, high: float, elevated: float, thresholds: dict[str, float]) -> dict[str, Any]:
    gid = info["game"].game_ref
    band_id = band_of(elo)
    band = explain.band_label(band_id)
    final = finals.get((gid, color))
    reason = info["reason"]
    features: dict[str, Any] = {}
    term_rows: list[dict[str, Any]] = []
    if final is not None:
        features = {k: final[k] for k in SCORE_VALUES}
        term_rows = explain.terms(features, band_id, time_class, baselines)
        if final["risk_score"] is None:
            reason = explain.unscored_reason(features, band_id, time_class, baselines)
    elif reason is None:  # in the population but this side never moved (e.g. a 1-ply game)
        reason = "too_few_timed_moves"
    risk = final["risk_score"] if final is not None else None
    tier = explain.tier_of(risk, high, elevated)
    code, sentence = explain.main_reason(term_rows, risk, band, time_class or "", reason if risk is None else None,
                                         flagged=tier in ("high_risk", "elevated"))
    points = sorted(running.get((gid, color), {}).items())
    n_low = None
    if info["moves"] and info["row"] and info["row"][5] is not None:
        base = info["row"][5]
        n_low = sum(1 for m in info["moves"] if m[2] == color and m[6] is not None and m[6] < LOW_CLOCK_SHARE * base)
    return {
        "player_ref": make_player_id(name, key) if name else None,
        "name": None if pseudonymise else name,
        "color": color, "elo": elo, "band_id": band_id, "band_label": band,
        "risk_score": _round(risk), "tier": tier,
        "confidence": _round(features.get("confidence")),
        "n_moves": features.get("n_moves", sum(1 for m in info["moves"] if m[2] == color) if info["moves"] else 0),
        "n_timed_moves": features.get("n_timed_moves", 0),
        "n_low_clock_moves": n_low,
        "n_timed_low_clock_moves": features.get("n_low_clock_moves", 0),
        "not_scored_reason": reason if risk is None else None,
        "not_scored_label": explain.REASONS[reason] if risk is None and reason else None,
        "features": {k: _round(v) for k, v in features.items()} or None,
        "terms": [{k: _round(v) for k, v in t.items()} for t in term_rows],
        "main_reason_code": code, "main_reason": sentence,
        "first_crossing_ply": explain.first_crossings(points, thresholds),
        "running": [{"ply": p, "risk_score": _round(s)} for p, s in points] if include_running else None,
    }


def _header_time_class(g: UploadGame) -> str | None:
    """Time class from the canonical TimeControl of a game that failed parsing (None if unreadable)."""
    if g.pre_reason == "multi_period_time_control":
        return None
    try:
        return parse_time_control(g.header("TimeControl") or "")[2]
    except Rejected:
        return None


def _int(v: str | None) -> int | None:
    try:
        return int(v) if v is not None else None
    except ValueError:
        return None


def _game_reason(players: dict[str, dict[str, Any]]) -> str | None:
    reasons = [p["not_scored_reason"] for p in players.values() if p["not_scored_reason"]]
    return reasons[0] if reasons else None


def _summary(games: list[dict[str, Any]], upload_warnings: list[str], n_errors: int) -> dict[str, Any]:
    pgs = [p for g in games for p in g["players"].values()]
    scored = [p["risk_score"] for p in pgs if p["risk_score"] is not None]
    reasons: dict[str, int] = defaultdict(int)
    for p in pgs:
        if p["not_scored_reason"]:
            reasons[p["not_scored_reason"]] += 1
    by_tc: dict[str, dict[str, int]] = {}
    for g in games:
        tc = g["headers"]["time_class"] or "unknown"
        c = by_tc.setdefault(tc, {"time_class": tc, "games": 0, "games_scored": 0, "high_risk": 0, "elevated": 0})
        c["games"] += 1
        c["games_scored"] += g["status"] == "scored"
        c["high_risk"] += g["tier"] == "high_risk"
        c["elevated"] += g["tier"] == "elevated"
    n_bins = int(HIST_MAX / HIST_STEP)
    counts = [0] * n_bins
    for s in scored:
        counts[min(int(s / HIST_STEP), n_bins - 1)] += 1
    warn_counts: dict[str, int] = defaultdict(int)
    for g in games:
        for w in g["warnings"]:
            warn_counts[w] += 1
    return {
        "games": len(games),
        "games_scored": sum(g["status"] == "scored" for g in games),
        "games_not_scored": sum(g["status"] != "scored" for g in games),
        "player_games": len(pgs),
        "player_games_scored": len(scored),
        "players": len({p["player_ref"] for p in pgs if p["player_ref"]}),
        "errors": n_errors,
        "tiers_player_games": {t: sum(p["tier"] == t for p in pgs) for t in explain.TIERS},
        "tiers_games": {t: sum(g["tier"] == t for g in games) for t in explain.TIERS},
        "not_scored_reasons": [{"reason": r, "label": explain.REASONS[r], "player_games": n}
                               for r, n in sorted(reasons.items(), key=lambda kv: (-kv[1], kv[0]))],
        "by_time_class": sorted(by_tc.values(), key=lambda c: -c["games"]),
        "score_histogram": [{"lo": i * HIST_STEP, "hi": (i + 1) * HIST_STEP, "player_games": counts[i]}
                            for i in range(n_bins)],
        "warnings": [{"message": WARNINGS[w], "count": 1} for w in upload_warnings]
                    + [{"message": m, "count": n} for m, n in sorted(warn_counts.items())],
    }


def _players(games: list[dict[str, Any]]) -> list[dict[str, Any]]:
    by_ref: dict[str, dict[str, Any]] = {}
    for g in games:
        for p in g["players"].values():
            if not p["player_ref"]:
                continue
            a = by_ref.setdefault(p["player_ref"], {
                "player_ref": p["player_ref"], "name": p["name"], "games": 0, "games_scored": 0,
                "high_risk": 0, "elevated": 0, "max_score": None, "game_refs": [], "_codes": [], "_all": []})
            a["games"] += 1
            a["game_refs"].append(g["game_ref"])
            if p["risk_score"] is not None:
                a["games_scored"] += 1
                a["max_score"] = max(a["max_score"] or 0.0, p["risk_score"])
                a["_all"].append(p["main_reason_code"])
            a["high_risk"] += p["tier"] == "high_risk"
            a["elevated"] += p["tier"] == "elevated"
            if p["tier"] in ("high_risk", "elevated"):
                a["_codes"].append(p["main_reason_code"])
    out = []
    for a in by_ref.values():
        code = explain.recurring_reason(a.pop("_codes")) or explain.recurring_reason(a.pop("_all"))
        a.pop("_all", None)
        a["flagged"] = a["high_risk"] + a["elevated"]
        a["repeated"] = a["flagged"] >= 2
        a["main_reason_code"] = code
        a["main_reason"] = explain.MAIN_REASON_SHORT.get(code) if code else None
        out.append(a)
    out.sort(key=lambda a: (-a["flagged"], a["max_score"] is None, -(a["max_score"] or 0.0), a["player_ref"]))
    return out
