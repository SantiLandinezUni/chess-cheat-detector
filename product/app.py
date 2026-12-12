"""Fair-Play Review API and front end (FastAPI). Start with `python -m product` (http://127.0.0.1:8000).

Endpoints (schemas in product/schemas.py, fields in data dictionary §12):
  GET  /api/v1/health  rule version, baselines manifest, thresholds, limits, reference tier shares
  POST /api/v1/score   multipart form: exactly one of `file` (PGN upload) or `pgn` (text); options
                       pseudonymise (default true), include_moves, include_running (default false),
                       high_risk_threshold, elevated_threshold (per-request overrides)
  POST /api/v1/demo    scores data/demo/demo_event.pgn (real, pseudonymised) when it exists, otherwise the
                       committed synthetic event product/demo/synthetic_event.pgn; always pseudonymised (same
                       options otherwise); the response's `demo` says which file was used

Uploads are processed in memory only: the body is read here with a byte cap (413 above the limit) and
parsed with python-multipart's low-level parser into memory, never spooled to a temporary file, and
nothing is stored or logged apart from counts. Every response carries Content-Security-Policy
default-src 'self', /docs included: its Swagger UI is vendored in product/static/vendor (works offline).
"""

import json
import logging
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs

from fastapi import FastAPI, HTTPException, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import FileResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from python_multipart.multipart import MultipartParser, parse_options_header

from src.streaming.scorer import (
    CONFIDENCE_K, FAST_MOVE_S, LOW_CLOCK_SHARE, MIN_CELL_GAMES, MIN_LOW_CLOCK, MIN_TIMED, RULE_VERSION, Z_CAP,
)
from product.engine import TooManyGames, product_baselines, score_upload
from product.schemas import Health, ScoreResponse
from product.settings import load_settings, repo_path

log = logging.getLogger("product.app")
STATIC_DIR = Path(__file__).resolve().parent / "static"
FORM_SLACK = 256 * 1024  # multipart boundaries and the option fields, on top of the PGN size limit
CSP = "default-src 'self'"
# The scorer's constants, for the "How scores work" page (never copied by hand into the front end)
METHOD = {"min_timed_moves": MIN_TIMED, "min_low_clock_moves": MIN_LOW_CLOCK, "confidence_k": CONFIDENCE_K,
          "z_cap": Z_CAP, "fast_move_s": FAST_MOVE_S, "low_clock_share": LOW_CLOCK_SHARE,
          "min_cell_games": MIN_CELL_GAMES}
TRUE, FALSE = {"true", "1", "yes", "on"}, {"false", "0", "no", "off"}

FORM_SCHEMA = {
    "type": "object",
    "properties": {
        "file": {"type": "string", "format": "binary", "description": "PGN file (give this or pgn)"},
        "pgn": {"type": "string", "description": "PGN text (give this or file)"},
        "pseudonymise": {"type": "boolean", "default": True,
                         "description": "hide player names (player_ref only); default true"},
        "include_moves": {"type": "boolean", "default": False, "description": "add each game's move list"},
        "include_running": {"type": "boolean", "default": False, "description": "add the running score per ply"},
        "high_risk_threshold": {"type": "number", "description": "override tiers.high_risk for this request"},
        "elevated_threshold": {"type": "number", "description": "override tiers.elevated for this request"},
    },
}
DEMO_FORM_SCHEMA = {"type": "object", "properties": {k: v for k, v in FORM_SCHEMA["properties"].items()
                                                     if k not in ("file", "pgn", "pseudonymise")}}

settings = load_settings()
app = FastAPI(
    title=f"{settings['product']['name']} API",
    description=settings["product"]["tagline"] + ". Decision support for arbiters: a high score is a reason "
                "to review a game, never a finding that a player cheated.",
    version=RULE_VERSION, docs_url=None, redoc_url=None,  # /docs below: vendored Swagger UI, no CDN
)


@app.middleware("http")
async def security_headers(request: Request, call_next: Any) -> Any:
    response = await call_next(request)
    response.headers["Content-Security-Policy"] = CSP
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["Referrer-Policy"] = "no-referrer"
    if request.url.path.startswith("/api/"):
        response.headers["Cache-Control"] = "no-store"
    return response


def max_upload_bytes() -> int:
    return int(settings["limits"]["max_upload_mb"]) * 1024 * 1024


async def read_body(request: Request, cap: int) -> bytes:
    """The request body, refused with 413 as soon as it passes cap bytes."""
    declared = request.headers.get("content-length")
    if declared and declared.isdigit() and int(declared) > cap:
        raise HTTPException(413, f"upload larger than {settings['limits']['max_upload_mb']} MB")
    chunks, size = [], 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > cap:
            raise HTTPException(413, f"upload larger than {settings['limits']['max_upload_mb']} MB")
        chunks.append(chunk)
    return b"".join(chunks)


def parse_multipart(body: bytes, boundary: bytes) -> dict[str, tuple[str | None, bytes]]:
    """Form parts in memory: field name -> (filename or None, bytes). Duplicate fields are refused."""
    parts: list[dict[str, Any]] = []
    cur: dict[str, Any] = {}

    def on_part_begin() -> None:
        cur.clear()
        cur.update(headers={}, data=bytearray(), field=bytearray(), value=bytearray())

    def on_header_field(data: bytes, start: int, end: int) -> None:
        cur["field"] += data[start:end]

    def on_header_value(data: bytes, start: int, end: int) -> None:
        cur["value"] += data[start:end]

    def on_header_end() -> None:
        cur["headers"][bytes(cur["field"]).lower()] = bytes(cur["value"])
        cur["field"], cur["value"] = bytearray(), bytearray()

    def on_part_data(data: bytes, start: int, end: int) -> None:
        cur["data"] += data[start:end]

    def on_part_end() -> None:
        parts.append({"headers": dict(cur["headers"]), "data": bytes(cur["data"])})

    parser = MultipartParser(boundary, callbacks={
        "on_part_begin": on_part_begin, "on_header_field": on_header_field, "on_header_value": on_header_value,
        "on_header_end": on_header_end, "on_part_data": on_part_data, "on_part_end": on_part_end})
    try:
        parser.write(body)
        parser.finalize()
    except Exception as exc:
        raise HTTPException(422, "malformed multipart body") from exc
    out: dict[str, tuple[str | None, bytes]] = {}
    for p in parts:
        _, params = parse_options_header(p["headers"].get(b"content-disposition", b""))
        name = params.get(b"name", b"").decode("utf-8", "replace")
        if not name:
            continue
        if name in out:
            raise HTTPException(422, f"field {name!r} given more than once")
        filename = params.get(b"filename")
        out[name] = (filename.decode("utf-8", "replace") if filename is not None else None, p["data"])
    return out


async def read_form(request: Request) -> dict[str, tuple[str | None, bytes]]:
    """Multipart or urlencoded form (an empty body is an empty form)."""
    body = await read_body(request, max_upload_bytes() + FORM_SLACK)
    ctype, params = parse_options_header(request.headers.get("content-type", ""))
    if not body:
        return {}
    if ctype == b"multipart/form-data":
        if not params.get(b"boundary"):
            raise HTTPException(422, "multipart body without a boundary")
        return parse_multipart(body, params[b"boundary"])
    if ctype == b"application/x-www-form-urlencoded":
        qs = parse_qs(body.decode("utf-8", "replace"), keep_blank_values=True)
        if any(len(v) > 1 for v in qs.values()):
            raise HTTPException(422, "a field is given more than once")
        return {k: (None, v[0].encode()) for k, v in qs.items()}
    raise HTTPException(415, "send multipart/form-data (or application/x-www-form-urlencoded without a file)")


def _bool(form: dict[str, tuple[str | None, bytes]], name: str, default: bool) -> bool:
    if name not in form:
        return default
    v = form[name][1].decode("utf-8", "replace").strip().lower()
    if v in TRUE:
        return True
    if v in FALSE:
        return False
    raise HTTPException(422, f"{name} must be true or false")


def _float(form: dict[str, tuple[str | None, bytes]], name: str) -> float | None:
    if name not in form or not form[name][1].strip():
        return None
    try:
        return float(form[name][1].decode())
    except ValueError:
        raise HTTPException(422, f"{name} must be a number") from None


def options(form: dict[str, tuple[str | None, bytes]]) -> dict[str, Any]:
    """Scoring options from the form; thresholds must satisfy 0 < elevated < high_risk <= 5."""
    high = _float(form, "high_risk_threshold")
    elevated = _float(form, "elevated_threshold")
    h = high if high is not None else float(settings["tiers"]["high_risk"])
    e = elevated if elevated is not None else float(settings["tiers"]["elevated"])
    if not 0 < e < h <= 5:
        raise HTTPException(422, "thresholds must satisfy 0 < elevated_threshold < high_risk_threshold <= 5")
    return {"include_moves": _bool(form, "include_moves", False),
            "include_running": _bool(form, "include_running", False), "high": h, "elevated": e,
            "max_games": int(settings["limits"]["max_games"])}


async def run_scoring(data: bytes, pseudonymise: bool, opts: dict[str, Any]) -> dict[str, Any]:
    try:
        return await run_in_threadpool(score_upload, data, pseudonymise=pseudonymise, **opts)
    except TooManyGames as exc:
        raise HTTPException(413, str(exc)) from None


ERROR_RESPONSES = {413: {"description": "upload over the size or game limit"},
                   415: {"description": "unsupported content type"},
                   422: {"description": "neither or both of file and pgn, or an invalid option"}}


def demo_file() -> tuple[str | None, Path | None]:
    """("real", path) when data/demo/demo_event.pgn exists, else ("synthetic", path) for the committed synthetic
    event, else (None, None)."""
    for source, key in (("real", "pgn"), ("synthetic", "synthetic_pgn")):
        path = repo_path(settings["demo"][key]) if settings["demo"].get(key) else None
        if path is not None and path.is_file():
            return source, path
    return None, None


@app.get("/api/v1/health", response_model=Health, summary="Service status, rule version, baselines and thresholds")
def health() -> dict[str, Any]:
    _, manifest = product_baselines()
    shares_path = repo_path(settings["reference_shares"])
    return {
        "status": "ok", "product": settings["product"], "rule_version": RULE_VERSION,
        "thresholds": {"elevated": settings["tiers"]["elevated"], "high_risk": settings["tiers"]["high_risk"]},
        "limits": settings["limits"], "baselines": manifest,
        "reference_shares": json.loads(shares_path.read_text(encoding="utf-8")) if shares_path.exists() else None,
        "pricing": settings["pricing"], "demo_available": demo_file()[0] is not None, "demo_source": demo_file()[0],
        "method": METHOD,
    }


@app.post("/api/v1/score", response_model=ScoreResponse, responses=ERROR_RESPONSES,
          summary="Score an event's PGN and return the ranked review queue",
          openapi_extra={"requestBody": {"required": True, "content": {"multipart/form-data": {"schema": FORM_SCHEMA}}}})
async def score(request: Request) -> dict[str, Any]:
    form = await read_form(request)
    file_part = form.get("file")
    pgn_part = form.get("pgn")
    has_file = file_part is not None and len(file_part[1]) > 0
    has_pgn = pgn_part is not None and pgn_part[1].strip() != b""
    if has_file == has_pgn:
        raise HTTPException(422, "send exactly one of file or pgn")
    data = file_part[1] if has_file else pgn_part[1]
    if len(data) > max_upload_bytes():
        raise HTTPException(413, f"upload larger than {settings['limits']['max_upload_mb']} MB")
    return await run_scoring(data, _bool(form, "pseudonymise", True), options(form))


@app.post("/api/v1/demo", response_model=ScoreResponse, responses={404: {"description": "demo file missing"}},
          summary="Score the demo event: the real one if present, else the synthetic one (always pseudonymised)",
          openapi_extra={"requestBody": {"required": False,
                                         "content": {"multipart/form-data": {"schema": DEMO_FORM_SCHEMA}}}})
async def demo(request: Request) -> dict[str, Any]:
    form = await read_form(request)
    source, path = demo_file()
    if path is None:
        raise HTTPException(404, {"message": f"no demo file: neither {settings['demo']['pgn']} nor "
                                             f"{settings['demo'].get('synthetic_pgn')} exists.",
                                  "fetch": settings["demo"]["fetch_hint"]})
    result = await run_scoring(path.read_bytes(), True, options(form))
    result["demo"] = {"source": source, "label": settings["demo"]["labels"][source]}
    return result


@app.get("/docs", include_in_schema=False)
def docs() -> FileResponse:
    """Swagger UI for /openapi.json, from product/static/vendor/swagger-ui (no CDN)."""
    return FileResponse(STATIC_DIR / "docs.html")


@app.get("/", include_in_schema=False)
def index() -> Any:
    page = STATIC_DIR / "index.html"
    return FileResponse(page) if page.exists() else RedirectResponse("/docs")


if STATIC_DIR.is_dir():
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")
