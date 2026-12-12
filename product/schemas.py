"""Pydantic schemas of the product API (they drive /docs). Field meanings in data dictionary §12."""

from typing import Literal

from pydantic import BaseModel, Field

Tier = Literal["high_risk", "elevated", "normal", "not_scored"]


class Thresholds(BaseModel):
    elevated: float = Field(description="risk_score at or above this (and below high_risk) is 'elevated'")
    high_risk: float = Field(description="risk_score at or above this is 'high risk' (dashboard threshold)")


class ProductInfo(BaseModel):
    name: str
    tagline: str


class BaselinesRef(BaseModel):
    file: str
    months: list[str]
    sha256: str


class Term(BaseModel):
    feature: str = Field(description="move_time_cv, share_moves_under_2s or move_time_cv_low_clock")
    label: str
    value: float | None = Field(description="the player's value in this game")
    baseline_p50: float | None = Field(description="median of the rating band x time class (reference month)")
    z: float | None = Field(description="robust z against the baseline; null when not enough moves")
    term: float | None = Field(description="min(5, max(0, -z)): only the suspicious (low) side counts")
    contribution: float | None = Field(description="term / number of terms x confidence; the contributions add up to risk_score")


class Crossing(BaseModel):
    elevated: int | None = Field(description="first ply at which the running score reached the elevated threshold")
    high_risk: int | None = Field(description="first ply at which the running score reached the high-risk threshold")


class RunningPoint(BaseModel):
    ply: int = Field(description="half-move after which the score was computed (the player's own moves, then the last ply)")
    risk_score: float | None


class Features(BaseModel):
    n_moves: int
    n_timed_moves: int
    move_time_mean_s: float | None
    move_time_cv: float | None
    share_moves_under_2s: float | None
    share_low_clock: float | None
    n_low_clock_moves: int
    move_time_cv_low_clock: float | None
    z_move_time_cv: float | None
    z_share_moves_under_2s: float | None
    z_move_time_cv_low_clock: float | None
    n_score_features: int
    confidence: float
    risk_score: float | None


class PlayerGame(BaseModel):
    player_ref: str | None = Field(description="keyed hash of the name with a random key per request: "
                                               "stable within this upload only")
    name: str | None = Field(description="name from the file; null when pseudonymised (the default)")
    color: Literal["w", "b"]
    elo: int | None
    band_id: int | None
    band_label: str | None
    risk_score: float | None = Field(description="0-5; null when not scored")
    tier: Tier
    confidence: float | None = Field(description="timed moves / (timed moves + 20)")
    n_moves: int
    n_timed_moves: int
    n_low_clock_moves: int | None = Field(description="moves with clock after the move < 10% of the base time")
    n_timed_low_clock_moves: int
    not_scored_reason: str | None
    not_scored_label: str | None
    features: Features | None
    terms: list[Term]
    main_reason_code: str
    main_reason: str = Field(description="plain-words reason: the term that adds most, or why not scored")
    first_crossing_ply: Crossing
    running: list[RunningPoint] | None = Field(description="running score per ply (include_running)")


class GamePlayers(BaseModel):
    white: PlayerGame
    black: PlayerGame


class GameHeaders(BaseModel):
    event: str | None
    round: str | None
    date: str | None = Field(description="UTCDate (or Date); null if the file has none")
    time: str | None
    time_control: str | None
    time_class: str | None
    result: str | None
    termination: str | None
    eco: str | None
    opening: str | None


class Move(BaseModel):
    ply: int
    color: Literal["w", "b"]
    san: str
    clock_s: float | None
    move_time_s: float | None
    low_clock: bool | None


class Game(BaseModel):
    index: int = Field(description="1-based position in the uploaded file")
    rank: int = Field(description="position in the review queue (highest risk first)")
    game_ref: str = Field(description="synthetic per-upload ID; the file's Site is never returned")
    headers: GameHeaders
    status: Literal["scored", "not_scored"]
    not_scored_reason: str | None
    risk_score: float | None = Field(description="higher of the two players' scores")
    tier: Tier
    n_plies: int | None
    players: GamePlayers
    warnings: list[str]
    moves: list[Move] | None = Field(description="move list (include_moves)")


class PlayerSummary(BaseModel):
    player_ref: str
    name: str | None
    games: int
    games_scored: int
    high_risk: int
    elevated: int
    flagged: int = Field(description="high_risk + elevated")
    repeated: bool = Field(description="flagged (elevated or high risk) in at least 2 games")
    max_score: float | None
    main_reason_code: str | None
    main_reason: str | None = Field(description="recurring reason over the flagged games (else all scored games)")
    game_refs: list[str]


class ReasonCount(BaseModel):
    reason: str
    label: str
    player_games: int


class TimeClassCount(BaseModel):
    time_class: str
    games: int
    games_scored: int
    high_risk: int
    elevated: int


class HistogramBin(BaseModel):
    lo: float
    hi: float
    player_games: int


class WarningCount(BaseModel):
    message: str
    count: int


class Summary(BaseModel):
    games: int
    games_scored: int
    games_not_scored: int
    player_games: int
    player_games_scored: int
    players: int
    errors: int
    tiers_player_games: dict[Tier, int]
    tiers_games: dict[Tier, int]
    not_scored_reasons: list[ReasonCount]
    by_time_class: list[TimeClassCount]
    score_histogram: list[HistogramBin]
    warnings: list[WarningCount]


class ErrorItem(BaseModel):
    game_index: int
    code: str = Field(description="parse_games quarantine error code")
    detail: str = Field(description="parser message, player names replaced with <player>")


class DemoInfo(BaseModel):
    source: Literal["real", "synthetic"] = Field(description="real: data/demo/demo_event.pgn (pseudonymised Lichess "
                                                             "games); synthetic: product/demo/synthetic_event.pgn")
    label: str = Field(description="sentence the front end shows wherever the event name appears")


class ScoreResponse(BaseModel):
    product: ProductInfo
    rule_version: str
    baselines: BaselinesRef
    thresholds: Thresholds
    pseudonymised: bool
    generated_at: str
    summary: Summary
    games: list[Game] = Field(description="review queue: highest risk first, not scored last")
    players: list[PlayerSummary]
    errors: list[ErrorItem]
    demo: DemoInfo | None = Field(default=None, description="set by /api/v1/demo only: which demo file was scored")


class Limits(BaseModel):
    max_upload_mb: int
    max_games: int


class Method(BaseModel):
    min_timed_moves: int = Field(description="timed moves before move_time_cv and share_moves_under_2s are scored")
    min_low_clock_moves: int = Field(description="timed low-clock moves before move_time_cv_low_clock is scored")
    confidence_k: int = Field(description="confidence = timed moves / (timed moves + confidence_k)")
    z_cap: float = Field(description="a term is min(z_cap, max(0, -z))")
    fast_move_s: float = Field(description="a move faster than this counts as fast")
    low_clock_share: float = Field(description="low clock: clock after the move < this share of the base time")
    min_cell_games: int = Field(description="baseline cells with fewer player-games are not used")


class Health(BaseModel):
    status: Literal["ok"]
    product: ProductInfo
    rule_version: str
    thresholds: Thresholds
    limits: Limits
    baselines: dict = Field(description="manifest.json of the baselines file")
    reference_shares: dict | None = Field(description="share of player-games and games per tier on the "
                                                       "serving_v2 full day (2026-10-22)")
    pricing: dict
    demo_available: bool
    demo_source: Literal["real", "synthetic"] | None = Field(
        description="what \"Load demo event\" scores on this machine (real when data/demo/demo_event.pgn exists)")
    method: Method = Field(description="constants of the scoring rule (src/streaming/scorer.py)")
