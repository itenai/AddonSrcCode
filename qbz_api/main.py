"""Eclipse Music addon for the user's Qobuz FastAPI service."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import logging
import os
import re
from typing import Any, Optional
from urllib.parse import quote

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
import httpx

VERSION = "1.0.0"
APP_ID = "com.igameten10.qobuz"
TIMEOUT = float(os.getenv("UPSTREAM_TIMEOUT", "25"))
DEFAULT_QUALITY = os.getenv("QOBUZ_DEFAULT_QUALITY", "hi-res").strip().lower()

LOG = logging.getLogger("eclipse-qobuz")
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))

# The IDs are the exact format_id values accepted by qobuz.py.
QUALITY_FORMATS = {
    "mp3": 5, "320": 5, "320kbps": 5,
    "lossless": 6, "cd": 6, "16bit": 6,
    "hi-res": 7, "hires": 7, "hi_res": 7,
    "hi-res-24": 27, "hires-24": 27, "24bit": 27,
}

QUALITY_LABELS = {
    "mp3": "MP3 320 kbps",
    "lossless": "Lossless CD (16-bit)",
    "hi-res": "Hi-Res Lossless",
    "hi-res-24": "Hi-Res 24-bit (192 kHz)",
}

QUALITY_ORDER = ["hi-res-24", "hi-res", "lossless", "mp3"]

QUALITY_FALLBACKS = {
    "mp3": [5],
    "lossless": [6, 5],
    "hi-res": [7, 6, 5],
    "hires": [7, 6, 5],
    "hi_res": [7, 6, 5],
    "hi-res-24": [27, 7, 6, 5],
    "hires-24": [27, 7, 6, 5],
    "24bit": [27, 7, 6, 5],
    "cd": [6, 5],
    "16bit": [6, 5],
    "320": [5],
    "320kbps": [5],
}

QUALITY_BY_FORMAT_ID = {
    5: "mp3",
    6: "lossless",
    7: "hi-res",
    27: "hi-res-24",
}

try:
    import spaces

    @spaces.GPU(duration=5)
    def _zerogpu_startup_check():
        return True

    ZEROGPU_AVAILABLE = True
except ImportError:
    ZEROGPU_AVAILABLE = False

    class spaces:  # local fallback
        @staticmethod
        def GPU(func=None, duration=None):
            if func is None:
                return lambda wrapped: wrapped
            return func

    def _zerogpu_startup_check():
        return True

http: Optional[httpx.AsyncClient] = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global http
    _zerogpu_startup_check()
    http = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://eclipse.internal",
        timeout=httpx.Timeout(TIMEOUT, connect=10.0),
        headers={"Accept": "application/json", "User-Agent": f"Eclipse-Qobuz/{VERSION}"},
    )
    try:
        yield
    finally:
        await http.aclose()
        http = None


app = FastAPI(title="Eclipse Music — Qobuz", version=VERSION, lifespan=lifespan)

# Native Qobuz API implementation bundled with this Space (qobuz.py).
try:
    import qobuz as native_qobuz
except ImportError as exc:
    raise RuntimeError("The bundled qobuz.py module is required") from exc
app.include_router(native_qobuz.router, prefix="/qobuz")


def public_base_url(request: Request) -> str:
    """Build absolute public URLs correctly when running behind a reverse proxy."""
    forwarded_proto = request.headers.get("x-forwarded-proto", "").split(",", 1)[0].strip().lower()
    forwarded_host = request.headers.get("x-forwarded-host", "").split(",", 1)[0].strip()
    host = forwarded_host or request.headers.get("host", request.url.netloc)
    scheme = forwarded_proto or request.url.scheme

    if host.lower().split(":", 1)[0].endswith(".hf.space"):
        scheme = "https"
    elif scheme not in ("http", "https"):
        scheme = "https"

    return f"{scheme}://{host}".rstrip("/")


app.mount("/assets", StaticFiles(directory="assets", check_dir=False), name="assets")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["GET", "OPTIONS"],
    allow_headers=["*"],
)


async def api(path: str, params: Optional[dict] = None) -> Any:
    """Call the bundled Qobuz router in-process."""
    if http is None:
        raise HTTPException(503, "Addon is starting; retry shortly")
    try:
        response = await http.get(path, params=params)
        if response.status_code == 429:
            raise HTTPException(429, "Qobuz rate limit reached")
        if response.status_code >= 400:
            try:
                payload = response.json()
                detail = payload.get("detail", "") if isinstance(payload, dict) else ""
            except ValueError:
                detail = response.text[:300]
            raise HTTPException(
                response.status_code,
                str(detail or f"Native Qobuz API returned HTTP {response.status_code}"),
            )
        return response.json()
    except HTTPException:
        raise
    except httpx.RequestError as exc:
        LOG.exception("In-process Qobuz route call failed: %s", path)
        raise HTTPException(502, "Could not call the bundled Qobuz API") from exc
    except ValueError as exc:
        raise HTTPException(502, "Bundled Qobuz API returned invalid JSON") from exc


def as_dict(value: Any) -> dict:
    return value if isinstance(value, dict) else {}


def first(d: Any, *keys: str, default=None):
    d = as_dict(d)
    for key in keys:
        value = d.get(key)
        if value is not None and value != "":
            return value
    return default


def unwrap_envelope(value: Any) -> Any:
    cur = value
    for _ in range(4):
        if not isinstance(cur, dict):
            break
        next_value = None
        for key in ("data", "result", "response"):
            candidate = cur.get(key)
            if isinstance(candidate, (dict, list)):
                next_value = candidate
                break
        if next_value is None:
            break
        cur = next_value
    return cur


def collection(value: Any, kind: str) -> list:
    value = unwrap_envelope(value)
    singular = {"tracks": "track", "albums": "album", "artists": "artist", "playlists": "playlist"}[kind]
    visited: set[int] = set()

    def walk(node: Any, depth: int = 0) -> list:
        if isinstance(node, list):
            return node
        if not isinstance(node, dict) or depth > 12 or id(node) in visited:
            return []
        visited.add(id(node))
        for key in (kind, singular):
            child = node.get(key)
            if isinstance(child, (dict, list)):
                found = walk(child, depth + 1)
                if found:
                    return found
        for key in ("items", "results", "entries", "hits"):
            child = node.get(key)
            if isinstance(child, list) and child:
                return child
        for key in ("data", "result", "response", "pages"):
            child = node.get(key)
            if isinstance(child, (dict, list)):
                found = walk(child, depth + 1)
                if found:
                    return found
        for child in node.values():
            if isinstance(child, (dict, list)):
                found = walk(child, depth + 1)
                if found:
                    return found
        return []

    return walk(value)


def unwrap_entity(item: Any, kind: str) -> dict:
    d = as_dict(item)
    singular = {"tracks": "track", "albums": "album", "artists": "artist", "playlists": "playlist"}[kind]
    nested = d.get(singular)
    return as_dict(nested) if isinstance(nested, dict) and not ("id" in d and ("title" in d or "name" in d)) else d


def image_url(item: Any) -> Optional[str]:
    d = as_dict(item)
    for key in (
        "image", "images", "thumbnail", "artwork", "cover", "image_url",
        "artworkURL", "cover_url", "picture", "images300", "image_rectangle",
    ):
        value = d.get(key)
        if isinstance(value, str) and value.startswith(("https://", "http://")):
            return value
        if isinstance(value, list):
            for entry in value:
                if isinstance(entry, str) and entry.startswith(("https://", "http://")):
                    return entry
                if isinstance(entry, dict):
                    for sub in ("large", "extralarge", "600", "300", "medium", "small", "url", "href", "original"):
                        candidate = entry.get(sub)
                        if isinstance(candidate, str) and candidate.startswith(("https://", "http://")):
                            return candidate
        if isinstance(value, dict):
            for sub in ("large", "extralarge", "600", "300", "medium", "small", "url", "href", "original"):
                candidate = value.get(sub)
                if isinstance(candidate, str) and candidate.startswith(("https://", "http://")):
                    return candidate
    return None


def artist_name(item: Any) -> str:
    d = as_dict(item)
    value = first(d, "performer", "artist", "artists", "artist_name", "album_artist", "albumArtist", default="")
    if isinstance(value, list):
        names = []
        for entry in value:
            if isinstance(entry, dict):
                name = first(entry, "name", "title", default="")
            else:
                name = entry
            if name:
                names.append(str(name))
        return ", ".join(names)
    if isinstance(value, dict):
        return str(first(value, "name", "title", default=""))
    return str(value or "")


def duration_seconds(item: Any) -> Optional[int]:
    d = as_dict(item)
    value = first(d, "duration", "duration_seconds", "length")
    if value is not None:
        try:
            return int(float(value))
        except (TypeError, ValueError):
            pass
    value = first(d, "durationMs", "duration_ms", "duration_millis")
    try:
        return int(float(value) / 1000) if value is not None else None
    except (TypeError, ValueError):
        return None


def normalize_track(raw: Any) -> Optional[dict]:
    d = unwrap_entity(raw, "tracks")
    tid = first(d, "id", "qobuz_id", "track_id", "trackId")
    title = first(d, "title", "name")
    if tid is None or title is None:
        return None
    artist = artist_name(d)
    if not artist:
        album = as_dict(d.get("album"))
        artist = artist_name(album)
    out: dict[str, Any] = {"id": str(tid), "title": str(title), "artist": artist or "Unknown Artist"}
    dur = duration_seconds(d)
    if dur is not None:
        out["duration"] = dur
    album = d.get("album")
    if isinstance(album, dict):
        album_title = first(album, "title", "name")
        album_id = first(album, "id", "album_id", "albumId")
        cover = image_url(album)
    else:
        album_title = album
        album_id = first(d, "album_id", "albumId")
        cover = None
    if album_title:
        out["album"] = str(album_title)
    if album_id is not None:
        out["albumId"] = str(album_id)
    cover = cover or image_url(d)
    if cover:
        out["artworkURL"] = cover
    isrc = first(d, "isrc", "ISRC")
    if isrc:
        out["isrc"] = str(isrc).strip().upper()
    fmt = first(d, "format", "file_format")
    if fmt:
        out["format"] = str(fmt).lower()
    elif first(d, "hires", "hires_streamable", "maximum_bit_depth"):
        out["format"] = "flac"
    return out


def normalize_album(raw: Any) -> Optional[dict]:
    d = unwrap_entity(raw, "albums")
    aid, title = first(d, "id", "qobuz_id", "album_id", "albumId"), first(d, "title", "name")
    if aid is None or title is None:
        return None
    out: dict[str, Any] = {"id": str(aid), "title": str(title), "artist": artist_name(d) or "Unknown Artist"}
    year = first(d, "year", "release_year", "releaseYear")
    if year is not None:
        out["year"] = year
    cover = image_url(d)
    if cover:
        out["artworkURL"] = cover
    count = first(d, "tracks_count", "track_count", "trackCount")
    if count is not None:
        out["trackCount"] = count
    return out


def normalize_artist(raw: Any) -> Optional[dict]:
    d = unwrap_entity(raw, "artists")
    aid, name = first(d, "id", "qobuz_id", "artist_id", "artistId"), first(d, "name", "title")
    if aid is None or name is None:
        return None
    out: dict[str, Any] = {"id": str(aid), "name": str(name)}
    cover = image_url(d)
    if cover:
        out["artworkURL"] = cover
    genres = first(d, "genres", default=None)
    if isinstance(genres, list):
        out["genres"] = [str(x.get("name", "")) if isinstance(x, dict) else str(x) for x in genres if x]
    return out


def normalize_playlist(raw: Any) -> Optional[dict]:
    d = unwrap_entity(raw, "playlists")
    pid = first(d, "id", "qobuz_id", "playlist_id", "playlistId", "uuid")
    title = first(d, "name", "title")
    if pid is None or title is None:
        return None
    out: dict[str, Any] = {"id": str(pid), "title": str(title)}
    cover = image_url(d)
    if cover:
        out["artworkURL"] = cover
    owner = first(d, "owner", "creator", default=None)
    if owner:
        out["creator"] = str(first(owner, "name", default=owner) if isinstance(owner, dict) else owner)
    count = first(d, "tracks_count", "track_count", "trackCount")
    if count is not None:
        out["trackCount"] = count
    desc = first(d, "description", default=None)
    if desc:
        out["description"] = str(desc)
    return out


async def search_kind(kind: str, query: str, limit: int) -> Any:
    return await api(f"/qobuz/search/{kind}", {"q": query, "limit": min(max(limit, 1), 50)})


# ---------------------------------------------------------------------------
# Qobuz App-Inspired Front Page (Pitch-Black + Editorial Hi-Res Badges)
# ---------------------------------------------------------------------------

HOME_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Qobuz for Eclipse Music — Hi-Res Streaming Addon</title>
  <style>
    :root {
      --bg: #000000;
      --surface: #0b0b0c;
      --surface-elevated: #161618;
      --surface-hover: #202024;
      --border: rgba(255, 255, 255, 0.1);
      --border-strong: rgba(255, 255, 255, 0.2);
      --text: #ffffff;
      --text-secondary: #a3a3a8;
      --text-muted: #6e6e75;
      --hires-bg: #1e1908;
      --hires-border: #8c6d1f;
      --hires-text: #f3c64f;
      --green: #22c55e;
      --red: #ef4444;
      --radius: 12px;
      --radius-sm: 8px;
      --pill: 999px;
    }

    * {
      box-sizing: border-box;
      margin: 0;
      padding: 0;
    }

    body {
      background: var(--bg);
      color: var(--text);
      font-family: -apple-system, BlinkMacSystemFont, "Inter", "Segoe UI", Roboto, sans-serif;
      line-height: 1.5;
      -webkit-font-smoothing: antialiased;
      min-height: 100vh;
    }

    a {
      color: var(--text);
      text-decoration: none;
    }

    .container {
      max-width: 960px;
      margin: 0 auto;
      padding: 0 24px;
    }

    /* Top Nav */
    header {
      border-bottom: 1px solid var(--border);
      background: rgba(0, 0, 0, 0.88);
      backdrop-filter: blur(12px);
      position: sticky;
      top: 0;
      z-index: 20;
    }

    .nav {
      display: flex;
      align-items: center;
      justify-content: space-between;
      height: 64px;
      gap: 16px;
    }

    .brand {
      display: flex;
      align-items: center;
      gap: 11px;
      font-weight: 700;
      font-size: 20px;
      letter-spacing: -0.02em;
    }

    .qobuz-mark {
      width: 22px;
      height: 22px;
      flex-shrink: 0;
      color: var(--text);
    }

    .brand-sub {
      color: var(--text-secondary);
      font-weight: 400;
      font-size: 13.5px;
      letter-spacing: 0;
    }

    .status-pill {
      display: inline-flex;
      align-items: center;
      gap: 8px;
      padding: 6px 13px;
      border-radius: var(--pill);
      background: var(--surface-elevated);
      border: 1px solid var(--border);
      font-size: 12px;
      color: var(--text-secondary);
      white-space: nowrap;
    }

    .status-dot {
      width: 7px;
      height: 7px;
      border-radius: 50%;
      background: var(--text-muted);
    }

    .status-dot.online {
      background: var(--green);
      box-shadow: 0 0 8px rgba(34, 197, 94, 0.6);
    }

    .status-dot.offline {
      background: var(--red);
    }

    /* Hero */
    .hero {
      padding: 48px 0 32px;
    }

    .chips {
      display: flex;
      flex-wrap: wrap;
      gap: 8px;
      margin-bottom: 24px;
    }

    .chip {
      display: inline-flex;
      align-items: center;
      gap: 6px;
      padding: 7px 15px;
      border-radius: var(--pill);
      background: var(--surface-elevated);
      border: 1px solid var(--border);
      color: var(--text-secondary);
      font-size: 13px;
      font-weight: 500;
      cursor: pointer;
      transition: background 0.14s ease, color 0.14s ease, border-color 0.14s ease;
    }

    .chip:hover {
      background: var(--surface-hover);
      color: var(--text);
    }

    .chip.active {
      background: var(--text);
      color: #000000;
      border-color: var(--text);
      font-weight: 600;
    }

    h1 {
      font-size: clamp(2rem, 4.5vw, 3rem);
      font-weight: 800;
      letter-spacing: -0.03em;
      line-height: 1.08;
      margin-bottom: 10px;
    }

    .hero-sub {
      color: var(--text-secondary);
      font-size: 15px;
      margin-bottom: 26px;
      max-width: 580px;
    }

    /* Manifest Copy Card */
    .manifest-box {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 18px;
    }

    .manifest-label {
      display: flex;
      justify-content: space-between;
      align-items: center;
      font-size: 12px;
      color: var(--text-secondary);
      margin-bottom: 10px;
      font-weight: 500;
    }

    .manifest-row {
      display: flex;
      gap: 10px;
      align-items: stretch;
    }

    .manifest-input {
      flex: 1;
      background: var(--surface-elevated);
      border: 1px solid var(--border);
      border-radius: var(--radius-sm);
      color: var(--text);
      font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
      font-size: 13px;
      padding: 11px 14px;
      outline: none;
      width: 100%;
    }

    .manifest-input:focus {
      border-color: var(--border-strong);
    }

    .btn-primary {
      background: var(--text);
      color: #000000;
      border: 1px solid var(--text);
      border-radius: var(--radius-sm);
      font-weight: 600;
      font-size: 13.5px;
      padding: 0 18px;
      cursor: pointer;
      display: inline-flex;
      align-items: center;
      justify-content: center;
      gap: 7px;
      transition: background 0.14s ease, transform 0.1s ease;
      white-space: nowrap;
      min-height: 42px;
    }

    .btn-primary:hover {
      background: #e4e4e7;
    }

    .btn-primary:active {
      transform: scale(0.98);
    }

    .btn-secondary {
      background: var(--surface-elevated);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: var(--radius-sm);
      font-weight: 500;
      font-size: 13px;
      padding: 8px 14px;
      cursor: pointer;
      display: inline-flex;
      align-items: center;
      gap: 6px;
      transition: background 0.14s ease, border-color 0.14s ease;
    }

    .btn-secondary:hover {
      background: var(--surface-hover);
      border-color: var(--border-strong);
    }

    .quick-links {
      display: flex;
      flex-wrap: wrap;
      gap: 10px;
      margin-top: 14px;
    }

    /* Section Headings */
    .section {
      margin: 44px 0;
    }

    .section-top {
      display: flex;
      align-items: baseline;
      justify-content: space-between;
      gap: 12px;
      margin-bottom: 4px;
    }

    .section-top h2 {
      font-size: 21px;
      font-weight: 700;
      letter-spacing: -0.02em;
    }

    .see-all {
      font-size: 13px;
      color: var(--text-secondary);
      white-space: nowrap;
    }

    .section-desc {
      color: var(--text-secondary);
      font-size: 13.5px;
      margin-bottom: 18px;
    }

    /* Retro/Editorial Hi-Res Badge (matches Qobuz screenshot) */
    .hires-badge {
      display: inline-flex;
      flex-direction: column;
      align-items: center;
      justify-content: center;
      background: var(--hires-bg);
      border: 1px solid var(--hires-border);
      color: var(--hires-text);
      border-radius: 3px;
      padding: 2px 5px;
      line-height: 1;
      font-weight: 800;
      letter-spacing: 0.02em;
      flex-shrink: 0;
    }

    .hires-badge .hr-top {
      font-size: 8.5px;
    }

    .hires-badge .hr-bot {
      font-size: 7px;
      opacity: 0.9;
    }

    /* Quality Tier Grid */
    .tiers {
      display: grid;
      grid-template-columns: repeat(4, 1fr);
      gap: 14px;
    }

    .tier-card {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 14px;
    }

    .tier-head {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
      margin-bottom: 10px;
    }

    .tier-code {
      font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
      font-size: 11.5px;
      color: var(--text-secondary);
    }

    .tier-card h3 {
      font-size: 14.5px;
      font-weight: 700;
      margin-bottom: 4px;
    }

    .tier-card p {
      font-size: 12.5px;
      color: var(--text-secondary);
      line-height: 1.45;
    }

    /* Install Steps */
    .steps {
      display: grid;
      grid-template-columns: repeat(3, 1fr);
      gap: 14px;
    }

    .step {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 18px;
    }

    .step-num {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      width: 24px;
      height: 24px;
      border-radius: var(--pill);
      background: var(--surface-elevated);
      border: 1px solid var(--border);
      color: var(--text);
      font-size: 12px;
      font-weight: 700;
      margin-bottom: 12px;
    }

    .step h3 {
      font-size: 15px;
      font-weight: 700;
      margin-bottom: 6px;
    }

    .step p {
      font-size: 13px;
      color: var(--text-secondary);
    }

    .path-chip {
      display: inline-block;
      margin-top: 10px;
      padding: 4px 9px;
      border-radius: var(--radius-sm);
      background: var(--surface-elevated);
      border: 1px solid var(--border);
      font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
      font-size: 11.5px;
      color: var(--text-secondary);
    }

    /* Live Search Tester */
    .tester {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 18px;
    }

    .search-bar {
      display: flex;
      gap: 10px;
      margin-bottom: 16px;
    }

    .search-results {
      display: grid;
      grid-template-columns: repeat(2, 1fr);
      gap: 10px;
    }

    .track-row {
      display: flex;
      align-items: center;
      gap: 12px;
      padding: 10px;
      border-radius: var(--radius-sm);
      background: var(--surface-elevated);
      border: 1px solid var(--border);
      min-width: 0;
    }

    .track-art {
      width: 48px;
      height: 48px;
      border-radius: 6px;
      object-fit: cover;
      background: #0d0d0f;
      flex-shrink: 0;
    }

    .track-meta {
      flex: 1;
      min-width: 0;
    }

    .track-title {
      font-size: 13.5px;
      font-weight: 600;
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
    }

    .track-artist {
      font-size: 12px;
      color: var(--text-secondary);
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
    }

    .fmt-tag {
      font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
      font-size: 10.5px;
      font-weight: 700;
      padding: 3px 6px;
      border-radius: 4px;
      background: var(--surface);
      border: 1px solid var(--border);
      color: var(--text-secondary);
      text-transform: uppercase;
      flex-shrink: 0;
    }

    footer {
      border-top: 1px solid var(--border);
      padding: 24px 0 36px;
      color: var(--text-muted);
      font-size: 12.5px;
      display: flex;
      justify-content: space-between;
      flex-wrap: wrap;
      gap: 12px;
    }

    @media (max-width: 780px) {
      .tiers {
        grid-template-columns: repeat(2, 1fr);
      }
      .steps {
        grid-template-columns: 1fr;
      }
      .search-results {
        grid-template-columns: 1fr;
      }
      .manifest-row {
        flex-direction: column;
      }
    }
  </style>
</head>
<body>
  <header>
    <div class="container nav">
      <div class="brand">
        <svg class="qobuz-mark" viewBox="0 0 24 24" fill="none" aria-hidden="true">
          <circle cx="11.2" cy="11.2" r="7" stroke="currentColor" stroke-width="2.4" />
          <circle cx="11.2" cy="11.2" r="2.5" fill="currentColor" />
          <path d="M16.5 16.5L21 21" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" />
        </svg>
        <span>Discover</span>
        <span class="brand-sub">· Qobuz for Eclipse</span>
      </div>
      <div class="status-pill" id="statusPill">
        <span class="status-dot" id="statusDot"></span>
        <span id="statusText">Checking server…</span>
      </div>
    </div>
  </header>

  <main class="container">
    <section class="hero">
      <div class="chips" role="tablist" aria-label="Quick views">
        <button class="chip active" type="button" data-sample="daft punk random access memories">Editor's Picks</button>
        <button class="chip" type="button" data-sample="morphine cocoon">For You</button>
        <button class="chip" type="button" data-sample="quatuor modigliani beethoven">Hi-Res Classics</button>
      </div>

      <h1>Streaming with purpose</h1>
      <p class="hero-sub">
        Connect Qobuz to Eclipse Music to search tracks, albums, artists, and playlists—and stream
        up to 24-bit Hi-Res FLAC guided by expert curation.
      </p>

      <div class="manifest-box">
        <div class="manifest-label">
          <span>Addon Manifest URL</span>
          <span id="versionLabel">v1.0.0</span>
        </div>
        <div class="manifest-row">
          <input
            id="manifestUrl"
            class="manifest-input"
            type="text"
            readonly
            aria-label="Addon Manifest URL"
          />
          <button class="btn-primary" id="copyBtn" type="button">
            Copy URL
          </button>
        </div>
        <div class="quick-links">
          <a class="btn-secondary" href="/manifest.json" target="_blank" rel="noopener">View manifest.json</a>
          <a class="btn-secondary" href="/health" target="_blank" rel="noopener">Server Health</a>
        </div>
      </div>
    </section>

    <section class="section">
      <div class="section-top">
        <h2>Audio Quality</h2>
        <span class="see-all">FLAC · MP3</span>
      </div>
      <p class="section-desc">Handpicked quality tiers with automatic fallback to lower formats.</p>

      <div class="tiers" aria-label="Supported Audio Qualities">
        <div class="tier-card">
          <div class="tier-head">
            <span class="hires-badge"><span class="hr-top">Hi-Res</span><span class="hr-bot">AUDIO</span></span>
            <span class="tier-code">24-BIT</span>
          </div>
          <h3>Hi-Res 24-bit</h3>
          <p>Up to 24-bit / 192 kHz studio master FLAC streams.</p>
        </div>

        <div class="tier-card">
          <div class="tier-head">
            <span class="hires-badge"><span class="hr-top">Hi-Res</span><span class="hr-bot">LOSSLESS</span></span>
            <span class="tier-code">FMT 7</span>
          </div>
          <h3>Hi-Res Lossless</h3>
          <p>High-resolution FLAC playback with smart fallback.</p>
        </div>

        <div class="tier-card">
          <div class="tier-head">
            <span class="fmt-tag">FLAC</span>
            <span class="tier-code">16-BIT</span>
          </div>
          <h3>Lossless CD</h3>
          <p>Uncompressed 16-bit / 44.1 kHz CD-quality audio.</p>
        </div>

        <div class="tier-card">
          <div class="tier-head">
            <span class="fmt-tag">MP3</span>
            <span class="tier-code">320 KBPS</span>
          </div>
          <h3>MP3 High</h3>
          <p>Compact 320 kbps stream for mobile data usage.</p>
        </div>
      </div>
    </section>

    <section class="section">
      <div class="section-top">
        <h2>How to Install in Eclipse Music</h2>
      </div>
      <p class="section-desc">Curated for quick setup on iOS, Android, Desktop, or Web.</p>

      <div class="steps">
        <div class="step">
          <div class="step-num">1</div>
          <h3>Copy the Manifest URL</h3>
          <p>
            Click <strong>Copy URL</strong> above to copy your server's
            <code>/manifest.json</code> endpoint.
          </p>
          <span class="path-chip">/manifest.json</span>
        </div>

        <div class="step">
          <div class="step-num">2</div>
          <h3>Open Addon Management</h3>
          <p>
            Open <strong>Eclipse Music</strong> settings and add a custom source under Connections.
          </p>
          <span class="path-chip">Settings → Connections → Addon Management</span>
        </div>

        <div class="step">
          <div class="step-num">3</div>
          <h3>Install &amp; Pick Quality</h3>
          <p>
            Paste the manifest URL, tap <strong>Install</strong>, and select your preferred audio quality.
          </p>
          <span class="path-chip">Default: Hi-Res Lossless</span>
        </div>
      </div>
    </section>

    <section class="section">
      <div class="section-top">
        <h2>Live Addon Preview</h2>
        <span class="see-all">GET /search</span>
      </div>
      <p class="section-desc">Query the live Qobuz search endpoint to check metadata, artwork, and format tags.</p>

      <div class="tester">
        <form class="search-bar" id="testForm">
          <input
            id="testQuery"
            class="manifest-input"
            type="text"
            value="daft punk random access memories"
            placeholder="Search tracks on Qobuz…"
            required
          />
          <button class="btn-primary" type="submit" id="testBtn">Search</button>
        </form>
        <div class="search-results" id="testResults"></div>
      </div>
    </section>

    <footer>
      <span>Qobuz for Eclipse Music • <code>com.igameten10.qobuz</code></span>
      <span><code>/manifest.json</code> · <code>/search</code> · <code>/stream/{id}</code> · <code>/resolve-isrc</code></span>
    </footer>
  </main>

  <script>
    const origin = window.location.origin;
    const manifestInput = document.getElementById("manifestUrl");
    const copyBtn = document.getElementById("copyBtn");
    manifestInput.value = `${origin}/manifest.json`;

    copyBtn.addEventListener("click", async () => {
      try {
        await navigator.clipboard.writeText(manifestInput.value);
        copyBtn.textContent = "Copied!";
        setTimeout(() => (copyBtn.textContent = "Copy URL"), 1800);
      } catch {
        manifestInput.select();
        document.execCommand("copy");
        copyBtn.textContent = "Copied!";
        setTimeout(() => (copyBtn.textContent = "Copy URL"), 1800);
      }
    });

    async function checkHealth() {
      const dot = document.getElementById("statusDot");
      const text = document.getElementById("statusText");
      try {
        const res = await fetch("/health");
        const data = await res.json();
        if (res.ok && data.qobuzStatus === "ok") {
          dot.classList.add("online");
          text.textContent = "Online · Qobuz ready";
        } else {
          dot.classList.add("offline");
          text.textContent = data.qobuzError || "Qobuz upstream unavailable";
        }
      } catch {
        dot.classList.add("offline");
        text.textContent = "Server unreachable";
      }
    }

    function formatTime(sec) {
      const s = Number(sec) || 0;
      const m = Math.floor(s / 60);
      const rem = String(s % 60).padStart(2, "0");
      return `${m}:${rem}`;
    }

    async function runTestSearch(q) {
      const container = document.getElementById("testResults");
      const btn = document.getElementById("testBtn");
      btn.disabled = true;
      btn.textContent = "Searching…";
      container.innerHTML = "";
      try {
        const res = await fetch(`/search?q=${encodeURIComponent(q)}&limit=6`);
        const data = await res.json();
        const tracks = data.tracks || [];
        if (!tracks.length) {
          container.innerHTML = `<div style="color:var(--text-secondary);font-size:13px;">No tracks returned.</div>`;
          return;
        }
        container.innerHTML = tracks.map(t => {
          const fmt = String(t.format || "flac").toLowerCase();
          const badgeHtml = fmt === "flac"
            ? `<span class="hires-badge"><span class="hr-top">Hi-Res</span><span class="hr-bot">FLAC</span></span>`
            : `<span class="fmt-tag">${escapeHtml(fmt)}</span>`;
          return `
            <div class="track-row">
              <img class="track-art" src="${t.artworkURL || ""}" alt="" onerror="this.style.visibility='hidden'" />
              <div class="track-meta">
                <div class="track-title">${escapeHtml(t.title)}</div>
                <div class="track-artist">${escapeHtml(t.artist)} · ${formatTime(t.duration)}</div>
              </div>
              ${badgeHtml}
            </div>
          `;
        }).join("");
      } catch (err) {
        container.innerHTML = `<div style="color:var(--red);font-size:13px;">Search failed: ${escapeHtml(String(err))}</div>`;
      } finally {
        btn.disabled = false;
        btn.textContent = "Search";
      }
    }

    function escapeHtml(str) {
      return String(str ?? "")
        .replace(/&/g, "&amp;")
        .replace(/</g, "&lt;")
        .replace(/>/g, "&gt;")
        .replace(/"/g, "&quot;");
    }

    document.querySelectorAll(".chip[data-sample]").forEach((chip) => {
      chip.addEventListener("click", () => {
        document.querySelectorAll(".chip").forEach((c) => c.classList.remove("active"));
        chip.classList.add("active");
        const q = chip.getAttribute("data-sample") || "";
        document.getElementById("testQuery").value = q;
        if (q) runTestSearch(q);
      });
    });

    document.getElementById("testForm").addEventListener("submit", (e) => {
      e.preventDefault();
      const q = document.getElementById("testQuery").value.trim();
      if (q) runTestSearch(q);
    });

    checkHealth();
    runTestSearch("daft punk random access memories");
  </script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse, include_in_schema=False)
async def home_page():
    return HTMLResponse(HOME_HTML)


@app.get("/manifest.json")
async def manifest(request: Request):
    quality = DEFAULT_QUALITY if DEFAULT_QUALITY in QUALITY_FORMATS else "hi-res"
    base = public_base_url(request)
    resources = ["search", "stream", "catalog", "isrc", "resolve", "settings"]
    return JSONResponse(
        {
            "id": APP_ID,
            "name": "Qobuz",
            "version": VERSION,
            "icon": f"{base}/assets/qobuz-icon.png",
            "description": "Search, browse and stream Qobuz. Choose your audio quality in Eclipse addon settings.",
            "resources": resources,
            "types": ["track", "album", "artist", "playlist"],
            "contentType": "music",
            "catalogs": [
                {"id": "favorites", "type": "track", "name": "Qobuz Favorites"},
                {"id": "playlists", "type": "playlist", "name": "My Qobuz Playlists"},
            ],
            "settings": [
                {
                    "key": "quality",
                    "type": "select",
                    "label": "Audio quality",
                    "help": "Choose the Qobuz streaming quality. Higher quality uses more data.",
                    "default": quality,
                    "perNetwork": True,
                    "options": [
                        {"value": q, "label": QUALITY_LABELS[q]}
                        for q in QUALITY_ORDER
                    ],
                }
            ],
        },
        headers={
            "Cache-Control": "no-store, no-cache, must-revalidate",
            "Pragma": "no-cache",
        },
    )


@app.get("/health")
async def health():
    result: dict[str, Any] = {
        "status": "ok",
        "version": VERSION,
        "qobuzMode": "native",
        "zerogpuAvailable": ZEROGPU_AVAILABLE,
    }
    try:
        result["qobuz"] = await api("/qobuz/health")
        result["qobuzStatus"] = "ok"
    except HTTPException as exc:
        result["qobuzStatus"] = "error"
        result["qobuzError"] = exc.detail
    return result


async def _run_search(q: str, limit: int):
    kinds = ("tracks", "albums", "artists", "playlists")
    results = await asyncio.gather(*(search_kind(k, q, limit) for k in kinds), return_exceptions=True)
    output: dict[str, list] = {"tracks": [], "albums": [], "artists": [], "playlists": []}
    diagnostics: dict[str, Any] = {}
    failures: list[str] = []
    normalizers = {
        "tracks": normalize_track,
        "albums": normalize_album,
        "artists": normalize_artist,
        "playlists": normalize_playlist,
    }
    for kind, raw in zip(kinds, results):
        if isinstance(raw, BaseException):
            detail = raw.detail if isinstance(raw, HTTPException) else f"{type(raw).__name__}: {raw}"
            failures.append(f"{kind}: {detail}")
            diagnostics[kind] = {"error": str(detail)}
            LOG.error("Qobuz %s search failed: %s", kind, detail)
            continue
        rows = collection(raw, kind)
        output[kind] = [item for item in (normalizers[kind](row) for row in rows) if item]
        diagnostics[kind] = {
            "raw_type": type(raw).__name__,
            "raw_keys": list(as_dict(raw).keys()),
            "rows_found": len(rows),
            "normalized": len(output[kind]),
            "first_item_keys": list(as_dict(rows[0]).keys()) if rows else [],
        }
        if rows and not output[kind]:
            LOG.error("Qobuz %s rows could not normalize; first row=%s", kind, str(rows[0])[:1600])
        elif not rows:
            LOG.warning("Qobuz %s returned no extractable rows; raw=%s", kind, str(raw)[:1200])
    if failures and all(not output[k] for k in kinds):
        raise HTTPException(502, "All Qobuz search requests failed: " + "; ".join(failures))
    return output, diagnostics, failures


@app.get("/search")
async def search(
    q: str = Query(..., min_length=1, max_length=300),
    limit: int = Query(30, ge=1, le=50),
):
    output, _, _ = await _run_search(q, limit)
    return output


@app.get("/debug/search")
async def debug_search(
    q: str = Query(..., min_length=1, max_length=300),
    limit: int = Query(5, ge=1, le=10),
):
    """Diagnostic view of upstream response keys and normalized result counts."""
    output, diagnostics, failures = await _run_search(q, limit)
    return {"results": output, "diagnostics": diagnostics, "failures": failures}


def quality_fallback_ids(quality: str) -> list[int]:
    value = (quality or DEFAULT_QUALITY).strip().lower()
    if value not in QUALITY_FORMATS:
        raise HTTPException(422, "quality must be mp3, lossless, hi-res, or hi-res-24")
    return QUALITY_FALLBACKS.get(value, [QUALITY_FORMATS[value]])


def is_quality_unavailable(exc: HTTPException) -> bool:
    detail = str(exc.detail).lower()
    return any(
        marker in detail
        for marker in (
            "http 400", "http 404", "http 422", "format not available",
            "quality not available", "unsupported format", "no file",
            "no stream", "not available for this track", "route not found",
        )
    )


def extract_direct_url(value: Any) -> Optional[str]:
    url_keys = (
        "url", "file_url", "fileUrl", "stream_url", "streamURL", "download_url",
        "downloadUrl", "track_url", "audio_url", "playback_url",
    )
    if isinstance(value, str):
        return value if value.startswith(("https://", "http://")) else None
    if isinstance(value, dict):
        for key in url_keys:
            candidate = value.get(key)
            if isinstance(candidate, str) and candidate.startswith(("https://", "http://")):
                return candidate
        for child in value.values():
            found = extract_direct_url(child)
            if found:
                return found
    if isinstance(value, list):
        for child in value:
            found = extract_direct_url(child)
            if found:
                return found
    return None


@app.get("/stream/{track_id}")
async def stream(track_id: str, quality: Optional[str] = None):
    selected = (quality or DEFAULT_QUALITY).strip().lower()
    format_ids = quality_fallback_ids(selected)
    encoded = quote(track_id, safe="")
    failures = []
    raw = None
    url = None
    actual_format_id = None

    for fmt_id in format_ids:
        try:
            candidate = await api(
                f"/qobuz/tracks/{encoded}/file-url",
                {"format_id": fmt_id},
            )
            candidate_url = extract_direct_url(candidate)
            if candidate_url:
                raw, url, actual_format_id = candidate, candidate_url, fmt_id
                break
            failures.append(f"format {fmt_id}: API returned no direct playable URL")
        except HTTPException as exc:
            failures.append(f"format {fmt_id}: {exc.detail}")
            if not is_quality_unavailable(exc):
                raise

    if not url or actual_format_id is None:
        LOG.warning(
            "No playable Qobuz format for track %s; tried %s; failures=%s",
            track_id, format_ids, failures,
        )
        raise HTTPException(
            502,
            "No playable Qobuz format found. Tried "
            + ", ".join(QUALITY_BY_FORMAT_ID[x] for x in format_ids)
            + ". Details: " + "; ".join(failures),
        )

    lossy = actual_format_id == 5
    actual_quality = QUALITY_BY_FORMAT_ID[actual_format_id]
    result: dict[str, Any] = {
        "url": url,
        "format": "mp3" if lossy else "flac",
        "codec": "mp3" if lossy else "flac",
        "container": "mp3" if lossy else "flac",
        "manifest": "none",
        "encrypted": False,
        "requestedQuality": selected,
        "actualQuality": actual_quality,
        "formatId": actual_format_id,
        "qualityFallback": actual_format_id != QUALITY_FORMATS[selected],
    }

    metadata = as_dict(raw)
    for source_key, target_key in (
        ("sample_rate", "sampleRate"),
        ("sampling_rate", "sampleRate"),
        ("bit_depth", "bitDepth"),
        ("bitDepth", "bitDepth"),
    ):
        value = metadata.get(source_key)
        if value is not None and target_key not in result:
            try:
                result[target_key] = int(
                    float(value) * (1000 if target_key == "sampleRate" and float(value) < 1000 else 1)
                )
            except (TypeError, ValueError):
                pass

    return JSONResponse(
        result,
        headers={
            "Cache-Control": "no-store, no-cache, must-revalidate",
            "Pragma": "no-cache",
        },
    )


@app.get("/album/{album_id}")
async def album(album_id: str):
    raw = unwrap_envelope(await api(f"/qobuz/albums/{quote(album_id, safe='')}"))
    info = normalize_album(raw) or {"id": str(album_id), "title": "Qobuz Album", "artist": "Unknown Artist"}
    rows = collection(raw, "tracks")
    tracks = [t for t in (normalize_track(x) for x in rows) if t]
    return {**info, "tracks": tracks}


@app.get("/artist/{artist_id}")
async def artist(artist_id: str):
    raw = await api(f"/qobuz/artists/{quote(artist_id, safe='')}/albums")
    pages = raw.get("pages", []) if isinstance(raw, dict) else []
    albums_raw = collection(raw, "albums")
    albums = [a for a in (normalize_album(x) for x in albums_raw) if a]
    name = ""
    for page in pages if isinstance(pages, list) else []:
        artist_data = first(page, "artist", default={})
        name = name or str(first(artist_data, "name", default="") or "")
    if not name and albums:
        name = albums[0].get("artist", "")

    async def load_album_tracks(a):
        detail = await api(f"/qobuz/albums/{quote(a['id'], safe='')}")
        return collection(detail, "tracks")

    top_tracks: list[dict] = []
    seen: set[str] = set()
    for album_info in albums[:4]:
        try:
            rows = await load_album_tracks(album_info)
        except HTTPException as exc:
            LOG.warning("Could not load album %s for artist page: %s", album_info["id"], exc.detail)
            continue
        for row in rows:
            item = normalize_track(row)
            if item and item["id"] not in seen:
                seen.add(item["id"])
                top_tracks.append(item)
            if len(top_tracks) >= 20:
                break
        if len(top_tracks) >= 20:
            break
    return {
        "id": str(artist_id),
        "name": name or "Qobuz Artist",
        "topTracks": top_tracks,
        "albums": albums,
    }


@app.get("/playlist/{playlist_id}")
async def playlist(playlist_id: str):
    raw = await api(f"/qobuz/playlists/{quote(playlist_id, safe='')}")
    pages = raw.get("pages", []) if isinstance(raw, dict) else []
    info_source = pages[0] if pages else raw
    info = normalize_playlist(info_source) or {"id": str(playlist_id), "title": "Qobuz Playlist"}
    rows = collection(raw, "tracks")
    tracks = [t for t in (normalize_track(x) for x in rows) if t]
    return {**info, "tracks": tracks}


@app.get("/lyrics/{track_id}")
async def lyrics(track_id: str):
    """Optional Qobuz lyrics passthrough."""
    return await api(f"/qobuz/tracks/{quote(track_id, safe='')}/lyrics")


def norm_text(value: str) -> str:
    return re.sub(r"[^a-z0-9]+", "", (value or "").lower())


@app.get("/resolve")
async def resolve(isrc: str = "", title: str = "", artist: str = "", durationMs: Optional[int] = None):
    if isrc.strip():
        wanted = isrc.strip().upper()
        raw = await search_kind("tracks", wanted, 50)
        for source in collection(raw, "tracks"):
            item = normalize_track(source)
            if item and item.get("isrc", "").upper() == wanted:
                return {"item": {**item, "type": "track"}}
        return {"item": None}
    if not title.strip():
        return {"item": None}
    query = f"{artist} {title}".strip()
    raw = await search_kind("tracks", query, 50)
    wanted_duration = round(durationMs / 1000) if durationMs is not None else None
    for source in collection(raw, "tracks"):
        item = normalize_track(source)
        if not item or norm_text(item["title"]) != norm_text(title):
            continue
        if artist and norm_text(artist) not in norm_text(item.get("artist", "")):
            continue
        if wanted_duration is not None and (item.get("duration") is None or abs(item["duration"] - wanted_duration) > 5):
            continue
        return {"item": {**item, "type": "track"}}
    return {"item": None}


@app.get("/resolve-isrc")
async def resolve_isrc(isrc: str = Query(..., min_length=5, max_length=20)):
    result = await resolve(isrc=isrc)
    item = result.get("item")
    if not item:
        raise HTTPException(404, "No exact Qobuz track found for this ISRC")
    return {"trackId": item["id"]}


@app.get("/catalog/{catalog_id}")
async def catalog(catalog_id: str, skip: int = Query(0, ge=0)):
    if skip % 100:
        raise HTTPException(400, "skip must be a multiple of 100")
    if catalog_id == "favorites":
        raw = await api("/qobuz/favorites/tracks", {"offset": skip, "limit": 100})
        rows = collection(raw, "tracks")
        items = [t for t in (normalize_track(x) for x in rows) if t]
        return {"items": [{**item, "type": "track"} for item in items[:100]]}
    if catalog_id == "playlists":
        raw = await api("/qobuz/playlists", {"limit": 500})
        rows = collection(raw, "playlists")
        items = [p for p in (normalize_playlist(x) for x in rows) if p]
        page = items[skip:skip + 100]
        return {"items": [{**item, "type": "playlist"} for item in page]}
    raise HTTPException(404, "Unknown Qobuz catalog")


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "app:app",
        host="0.0.0.0",
        port=int(os.getenv("PORT", "24610")),
        proxy_headers=False,
        forwarded_allow_ips="*",
    )
