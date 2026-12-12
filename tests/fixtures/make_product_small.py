"""Generate tests/fixtures/product_small.pgn: synthetic games for the product tests (fixed seed).

Random legal moves (python-chess), fake names, fake Site values, simulated clocks. Covers every
not-scored path and a player flagged in two games. Rerun after a change:
    PYTHONPATH=. python tests/fixtures/make_product_small.py
"""

import random
import re
from pathlib import Path

import chess
import chess.pgn

OUT = Path(__file__).resolve().parent / "product_small.pgn"
SEED = 1234
NAMES = ["Alba Fakename", "Bruno Testerson", "Ciro Mockwell", "Dana Samplova", "Egon Fixturo",
         "Fenna Dummel", "Gus Placeholt", "Hedda Notreal"]
BOT = "FakeBotNine"


def play(rng: random.Random, n_plies: int, base: int, inc: int, times: dict[bool, object] | None
         ) -> chess.pgn.Game:
    """A game of n_plies random legal moves; times[color](rng) gives each move's think time (None = no clocks)."""
    game = chess.pgn.Game()
    node = game
    board = chess.Board()
    clock = {chess.WHITE: float(base), chess.BLACK: float(base)}
    for _ in range(n_plies):
        moves = list(board.legal_moves)
        if not moves:
            break
        color = board.turn
        move = rng.choice(moves)
        board.push(move)
        node = node.add_variation(move)
        if times is not None:
            spent = max(0.0, float(times[color](rng)))
            clock[color] = max(1.0, round(clock[color] - spent + inc))
            node.set_clock(clock[color])
    return game


def human(rng: random.Random) -> float:
    return rng.choice([rng.uniform(0.3, 1.8), rng.lognormvariate(1.3, 0.8), rng.uniform(2, 15)])


def even(rng: random.Random) -> float:
    return rng.uniform(5.0, 5.6)  # engine-relay-like: every move takes about the same time


def lichess_headers(i: int, white: str, black: str, tc: str, welo: int = 1650, belo: int = 1620,
                    result: str = "1-0", event: str = "Rated Blitz game") -> dict[str, str]:
    return {"Event": event, "Site": f"https://example.org/Fx{i:06d}", "White": white, "Black": black,
            "Result": result, "UTCDate": "2026.09.01", "UTCTime": f"10:{i:02d}:00",
            "WhiteElo": str(welo), "BlackElo": str(belo), "TimeControl": tc, "Termination": "Normal"}


def main() -> None:
    rng = random.Random(SEED)
    games: list[str] = []

    def add(headers: dict[str, str], game: chess.pgn.Game, movetext_override: str | None = None) -> None:
        for k, v in headers.items():
            game.headers[k] = v
        for k in [k for k in game.headers if k not in headers]:
            del game.headers[k]
        text = str(game)
        if movetext_override is not None:
            text = text.split("\n\n", 1)[0] + "\n\n" + movetext_override
        games.append(text.strip() + "\n")

    def h(rng_: random.Random) -> float:
        return human(rng_)

    # 1-8: ordinary blitz games between the eight players
    for i in range(8):
        w, b = NAMES[i], NAMES[(i + 3) % 8]
        add(lichess_headers(i + 1, w, b, "180+2", 1500 + 40 * i, 1520 + 30 * i),
            play(rng, rng.randint(50, 90), 180, 2, {chess.WHITE: h, chess.BLACK: h}))
    # 9, 10: Alba moves with very even timing in two games (repeated flag)
    add(lichess_headers(9, NAMES[0], NAMES[1], "180+2", 1650, 1600),
        play(rng, 80, 180, 2, {chess.WHITE: even, chess.BLACK: h}))
    add(lichess_headers(10, NAMES[2], NAMES[0], "180+2", 1580, 1660, "0-1"),
        play(rng, 80, 180, 2, {chess.WHITE: h, chess.BLACK: even}))
    # 11: bullet
    add(lichess_headers(11, NAMES[3], NAMES[4], "60+0", 1700, 1710, event="Rated Bullet game"),
        play(rng, 60, 60, 0, {chess.WHITE: lambda r: r.uniform(0.2, 1.5), chess.BLACK: lambda r: r.uniform(0.2, 1.5)}))
    # 12: correspondence, no clocks
    add(lichess_headers(12, NAMES[5], NAMES[6], "-", event="Rated Correspondence game"), play(rng, 30, 0, 0, None))
    # 13: a BOT plays
    hd = lichess_headers(13, BOT, NAMES[7], "180+2", 2000, 1700)
    hd["WhiteTitle"] = "BOT"
    add(hd, play(rng, 50, 180, 2, {chess.WHITE: lambda r: 1.0, chess.BLACK: h}))
    # 14: no Elo, non-Lichess headers (Date, no UTCDate/UTCTime/Termination/Event)
    add({"Site": "Club hall", "Date": "2026.10.05", "Round": "1", "White": NAMES[1], "Black": NAMES[2],
         "Result": "1/2-1/2", "TimeControl": "180+2"}, play(rng, 40, 180, 2, {chess.WHITE: h, chess.BLACK: h}))
    # 15: blitz without clocks
    add(lichess_headers(15, NAMES[3], NAMES[5], "180+2"), play(rng, 40, 180, 2, None))
    # 16: FIDE-style multi-period time control
    add({**lichess_headers(16, NAMES[6], NAMES[7], "40/5400+30:1800+30"), "Event": "Club classical"},
        play(rng, 40, 5400, 30, {chess.WHITE: lambda r: r.uniform(20, 200), chess.BLACK: lambda r: r.uniform(20, 200)}))
    # 17: TimeControl "300" (seconds only), non-Lichess headers, an Annotator and a name in a comment
    g = play(rng, 50, 300, 0, {chess.WHITE: h, chess.BLACK: h})
    g.end().comment = f"{NAMES[4]} resigned"
    add({"Event": "Club blitz night", "Site": "Club hall", "Date": "2026.10.06", "Time": "19:30:00",
         "Round": "2", "White": NAMES[4], "Black": NAMES[3], "Result": "0-1", "WhiteElo": "1590",
         "BlackElo": "1610", "TimeControl": "300", "Annotator": NAMES[6]}, g)
    # 18: short game, too few timed moves
    add(lichess_headers(18, NAMES[7], NAMES[0], "180+2", result="0-1"),
        play(rng, 12, 180, 2, {chess.WHITE: h, chess.BLACK: h}))
    # 19: no moves (forfeit)
    add(lichess_headers(19, NAMES[5], NAMES[1], "180+2"), chess.pgn.Game(), movetext_override="1-0")
    # 20: truncated record (no result token), as the last game of a dump cut mid-game
    t = play(rng, 30, 180, 2, {chess.WHITE: h, chess.BLACK: h})
    add(lichess_headers(20, NAMES[6], NAMES[2], "180+2"), t)
    games[-1] = re.sub(r"\s*(1-0|0-1|1/2-1/2|\*)\s*$", "", games[-1]) + "\n"  # drop the result token

    OUT.write_text("\n".join(games), encoding="utf-8")


if __name__ == "__main__":
    main()
