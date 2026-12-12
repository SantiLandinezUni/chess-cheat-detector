"""Build the synthetic demo event product/demo/synthetic_event.pgn (committed; nothing from real games).

    python -m product.build_synthetic_demo [--out product/demo/synthetic_event.pgn]

Deterministic (fixed seed): the same bytes on every run. About 300 rated blitz games (3+0 and 3+2) between 60
"Synthetic Player NNN" accounts rated 1200-2200, with legal moves from python-chess (random legal moves: the
positions are not meant to be good chess) and clock times simulated from the committed game-level baselines
(product/baselines, Lichess 2026-10, blitz cells per rating band):

- honest player-games draw their move-time mean, coefficient of variation (cv), share of moves under 2 s and
  length from the band's quantiles (p05..p95); on a low clock (under 10% of the base time) play gets faster and
  more erratic, with the low-clock cv drawn from the band's low-clock quantiles;
- PLANTED players get engine-relay-like timing in most of their games: a few quick "book" moves, then very even
  move times with no move under 2 s, also on a low clock;
- a few games carry no clock comments, for the "not scored" table.

No Site header, fictional date, Event "Synthetic Demo Event". Reads product/baselines only (a 78 KB Parquet).
"""

import argparse
import io
import logging
import math
import random
from datetime import datetime, timedelta
from pathlib import Path

import chess
import chess.pgn
import pandas as pd

from product.settings import REPO_ROOT, load_settings, repo_path
from src.streaming.scorer import band_of

log = logging.getLogger("product_synthetic_demo")

SEED = 20310308
EVENT = "Synthetic Demo Event"
START = datetime(2031, 3, 8, 18, 0, 0)       # fictional
N_PLAYERS = 60
N_ROUNDS = 10                                 # 30 games per round: 300 games
NO_CLOCK_GAMES = 6
PLANTED = ("Synthetic Player 007", "Synthetic Player 019", "Synthetic Player 033",
           "Synthetic Player 046", "Synthetic Player 058")
PLANTED_SHARE = 0.75                          # share of a planted player's games with relay timing
BASE = 180
QS = (0.05, 0.10, 0.25, 0.50, 0.75, 0.90, 0.95)
FEATURES = ("move_time_mean_s", "move_time_cv", "share_moves_under_2s", "move_time_cv_low_clock", "n_moves")


def load_quantiles() -> dict[tuple[int, str], list[float]]:
    """(band_id, feature) -> [p05, p10, p25, p50, p75, p90, p95] of the blitz game-level baselines."""
    cfg = load_settings()
    df = pd.read_parquet(repo_path(cfg["baselines"]["path"]),
                         columns=["level", "band_id", "time_class", "feature", "p05", "p10", "p25", "p50", "p75", "p90", "p95"])
    df = df[(df["level"] == "game") & (df["time_class"] == "blitz") & (df["feature"].isin(FEATURES))]
    return {(int(r.band_id), r.feature): [float(r.p05), float(r.p10), float(r.p25), float(r.p50), float(r.p75),
                                          float(r.p90), float(r.p95)] for r in df.itertuples()}


def quantile(qs: list[float], u: float) -> float:
    """Piecewise-linear quantile function through (QS, qs); u is clamped to [0.05, 0.95]."""
    u = min(max(u, QS[0]), QS[-1])
    for i in range(len(QS) - 1):
        if u <= QS[i + 1]:
            f = (u - QS[i]) / (QS[i + 1] - QS[i])
            return qs[i] + f * (qs[i + 1] - qs[i])
    return qs[-1]


def cv_of(xs: list[float]) -> float:
    m = sum(xs) / len(xs)
    if len(xs) < 2 or m <= 0:
        return 0.0
    return math.sqrt(sum((x - m) ** 2 for x in xs) / (len(xs) - 1)) / m


def honest_plan(rng: random.Random, n: int, mean: float, cv: float, fast: float) -> list[float]:
    """n move times with about this mean, cv and share under 2 s: fast moves U(0.3, 1.9), the rest lognormal
    with the sigma (found by bisection on fixed normal draws) that gives the target cv."""
    k = min(n - 1, round(fast * n))
    fast_times = [rng.uniform(0.3, 1.9) for _ in range(k)]
    z = [rng.gauss(0.0, 1.0) for _ in range(n - k)]
    slow_mean = max(2.5, (mean * n - sum(fast_times)) / max(1, n - k))

    def build(s: float) -> list[float]:
        raw = [math.exp(s * x) for x in z]
        scale = slow_mean / (sum(raw) / len(raw))
        return [max(2.0, r * scale) for r in raw]

    lo, hi = 0.01, 2.5
    for _ in range(40):
        mid = (lo + hi) / 2
        if cv_of(fast_times + build(mid)) < cv:
            lo = mid
        else:
            hi = mid
    times = fast_times + build((lo + hi) / 2)
    rng.shuffle(times)
    return times


def relay_plan(rng: random.Random, n: int) -> list[float]:
    """Engine-relay-like: 2-7 quick book moves, then even times around 4-7 s (sd ~6%), never under 2 s."""
    book = rng.randint(2, 7)
    step = rng.uniform(4.0, 7.0)
    return [rng.uniform(0.4, 1.4) for _ in range(min(book, n))] + \
           [max(2.2, rng.gauss(step, 0.06 * step)) for _ in range(max(0, n - book))]


def play(rng: random.Random, plies: int) -> tuple[chess.pgn.Game, list[chess.pgn.ChildNode], str | None]:
    """Random legal moves for up to `plies` plies; returns the game, its nodes and the result if it ended."""
    game = chess.pgn.Game()
    board = chess.Board()
    node = game
    nodes = []
    for _ in range(plies):
        moves = list(board.legal_moves)
        captures = [m for m in moves if board.is_capture(m)]
        # a little preference for captures keeps the material moving, so games look less aimless
        move = rng.choice(captures) if captures and rng.random() < 0.35 else rng.choice(moves)
        board.push(move)
        node = node.add_variation(move)
        nodes.append(node)
        if board.is_game_over(claim_draw=False):
            outcome = board.outcome()
            return game, nodes, outcome.result()
    return game, nodes, None


def players(rng: random.Random) -> list[tuple[str, int]]:
    """60 players, ratings spread over 1200-2200."""
    ratings = [1200 + round(1000 * (i + rng.random()) / N_PLAYERS) for i in range(N_PLAYERS)]
    rng.shuffle(ratings)
    return [(f"Synthetic Player {i + 1:03d}", ratings[i]) for i in range(N_PLAYERS)]


def pairings(rng: random.Random, field: list[tuple[str, int]]) -> list[list[tuple[int, int]]]:
    """Each round pairs neighbours in rating order after a random jitter (a rough Swiss feel)."""
    rounds = []
    for _ in range(N_ROUNDS):
        order = sorted(range(len(field)), key=lambda i: field[i][1] + rng.uniform(-250, 250))
        pairs = [(order[i], order[i + 1]) if rng.random() < 0.5 else (order[i + 1], order[i])
                 for i in range(0, len(order) - 1, 2)]
        rounds.append(pairs)
    return rounds


def simulate_side(rng: random.Random, q: dict, band: int, n: int, inc: int, relay: bool) -> list[int]:
    """Clock after each of n moves (whole seconds, as in Lichess exports)."""
    if relay:
        plan = relay_plan(rng, n)
    else:
        u = lambda: rng.uniform(0.05, 0.95)  # noqa: E731
        plan = honest_plan(rng, n, quantile(q[(band, "move_time_mean_s")], u()),
                           quantile(q[(band, "move_time_cv")], u()), quantile(q[(band, "share_moves_under_2s")], u()))
    low_cv = 0.15 if relay else quantile(q[(band, "move_time_cv_low_clock")], rng.uniform(0.05, 0.95))
    sigma_low = math.sqrt(math.log(1 + low_cv ** 2))
    clock = float(BASE)
    clocks = []
    for t in plan:
        if clock < 0.1 * BASE:  # low clock: honest play speeds up and gets erratic; the relay stays even
            median = max(0.6, clock / (9 if relay else 7))
            t = median * math.exp(sigma_low * rng.gauss(0.0, 1.0))
        t = min(t, max(0.2, clock - 0.6))
        clock = clock - t + inc
        clocks.append(int(round(clock)))
    return clocks


def build() -> str:
    rng = random.Random(SEED)
    q = load_quantiles()
    field = players(rng)
    planted = {i for i, (name, _) in enumerate(field) if name in PLANTED}
    rounds = pairings(rng, field)
    no_clock = set(rng.sample(range(N_ROUNDS * (N_PLAYERS // 2)), NO_CLOCK_GAMES))
    out = io.StringIO()
    k = 0
    for r, pairs in enumerate(rounds):
        when = START + timedelta(minutes=12 * r)
        for w, b in pairs:
            (wn, we), (bn, be) = field[w], field[b]
            inc = 2 if rng.random() < 0.5 else 0
            # game length from the band's n_moves quantiles (own moves of the lower-rated side), in plies
            low_band = band_of(min(we, be))
            plies = max(16, min(150, 2 * round(quantile(q[(low_band, "n_moves")], rng.uniform(0.08, 0.97))) + rng.randint(0, 1)))
            game, nodes, natural = play(rng, plies)
            n_w, n_b = (len(nodes) + 1) // 2, len(nodes) // 2
            relay_w = w in planted and rng.random() < PLANTED_SHARE
            relay_b = b in planted and rng.random() < PLANTED_SHARE
            clocks_w = simulate_side(rng, q, band_of(we), n_w, inc, relay_w)
            clocks_b = simulate_side(rng, q, band_of(be), n_b, inc, relay_b)
            termination = "Normal"
            if natural is not None:
                result = natural
            else:
                p_white = 1 / (1 + 10 ** ((be - we) / 400))
                x = rng.random()
                result = "1-0" if x < p_white * 0.92 else ("0-1" if x < 0.92 else "1/2-1/2")
                mover_white = len(nodes) % 2 == 0          # side to move after the last ply
                last = (clocks_w if mover_white else clocks_b)
                if result != "1/2-1/2" and last and last[-1] <= 4 and rng.random() < 0.6:
                    result = "0-1" if mover_white else "1-0"
                    termination = "Time forfeit"
            if k not in no_clock:
                for i, node in enumerate(nodes):
                    node.set_clock(clocks_w[i // 2] if i % 2 == 0 else clocks_b[i // 2])
            h = game.headers
            del h["Site"]
            h["Event"] = EVENT
            h["Date"] = when.strftime("%Y.%m.%d")
            h["Round"] = str(r + 1)
            h["White"], h["Black"] = wn, bn
            h["Result"] = result
            h["UTCDate"] = when.strftime("%Y.%m.%d")
            h["UTCTime"] = (when + timedelta(seconds=7 * (k % 30))).strftime("%H:%M:%S")
            h["WhiteElo"], h["BlackElo"] = str(we), str(be)
            h["TimeControl"] = f"{BASE}+{inc}"
            h["Termination"] = termination
            game.headers["Result"] = result
            out.write(game.accept(chess.pgn.StringExporter(headers=True, variations=False, comments=True)))
            out.write("\n\n")
            k += 1
    return out.getvalue()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", default=str(REPO_ROOT / "product" / "demo" / "synthetic_event.pgn"))
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    text = build()
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_bytes(text.encode("utf-8"))
    log.info("wrote %d games, %d bytes -> %s", text.count("[Event "), len(text.encode("utf-8")), out)


if __name__ == "__main__":
    main()
