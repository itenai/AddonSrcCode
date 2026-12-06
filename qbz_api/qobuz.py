"""Single-file Qobuz API wrapper.

Install: pip install fastapi uvicorn requests
Run:     uvicorn qobuz_api:app --host 127.0.0.1 --port 8000

Configure QOBUZ_EMAIL, QOBUZ_PASSWORD, QOBUZ_APP_ID, QOBUZ_APP_SECRETS
(comma-separated authorized values) and optionally API_KEY in the environment.
A local .env file is loaded if python-dotenv is installed; otherwise a minimal
.env reader is used. Do not commit credentials or expose this API publicly without
TLS and a strong API_KEY.
"""
from __future__ import annotations

import os, time, hashlib, logging, json, re, threading, concurrent.futures
from typing import Optional

import requests
from fastapi import APIRouter, HTTPException, Query

# Credentials can come from one Hugging Face Secret (preferred) or an optional
# local qbz.json file placed beside app.py. Both use the same JSON structure.
# Individual environment variables still take priority over either source.
_JSON_SECRET_NAME = None
_JSON_SECRET = ""
_CONFIG_SOURCE = None
for _candidate in ("QOBUZ_CONFIG_JSON", "QOBUZ_ENV_CONTENTS", "ENV_CONTENTS"):
    _candidate_value = os.getenv(_candidate)
    if _candidate_value and _candidate_value.strip():
        _JSON_SECRET_NAME, _JSON_SECRET = _candidate, _candidate_value.strip()
        _CONFIG_SOURCE = "huggingface_secret"
        break

if not _JSON_SECRET:
    _local_config_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "qbz.json")
    if os.path.isfile(_local_config_path):
        try:
            with open(_local_config_path, "r", encoding="utf-8-sig") as _config_file:
                _JSON_SECRET = _config_file.read().strip()
            if _JSON_SECRET:
                _JSON_SECRET_NAME = "qbz.json"
                _CONFIG_SOURCE = "qbz.json"
        except OSError:
            logging.getLogger("qobuz-api").warning("Could not read optional qbz.json configuration file")

_JSON_CONFIG_KEYS = {
    "QOBUZ_EMAIL", "QOBUZ_PASSWORD", "QOBUZ_APP_ID",
    "QOBUZ_APP_SECRETS", "QOBUZ_APP_SECRET", "CORS_ORIGINS", "LOG_LEVEL",
}
_JSON_CONFIG_OK = False
_JSON_CONFIG_ERROR = None
if _JSON_SECRET:
    try:
        # Allow a pasted Markdown code fence; never log secret contents.
        if _JSON_SECRET.startswith("```"):
            _lines = _JSON_SECRET.splitlines()
            if _lines and _lines[0].strip().startswith("```"):
                _lines = _lines[1:]
            if _lines and _lines[-1].strip() == "```":
                _lines = _lines[:-1]
            _JSON_SECRET = "\n".join(_lines).strip()
        _parsed_config = json.loads(_JSON_SECRET.lstrip("\ufeff"))
        if not isinstance(_parsed_config, dict):
            raise ValueError("JSON root must be an object")
        for _key, _value in _parsed_config.items():
            if _key not in _JSON_CONFIG_KEYS or _value is None:
                continue
            if _key == "QOBUZ_APP_SECRET":
                _key = "QOBUZ_APP_SECRETS"
            if _key == "QOBUZ_APP_SECRETS" and isinstance(_value, list):
                _value = ",".join(str(item).strip() for item in _value if str(item).strip())
            elif isinstance(_value, (dict, list)):
                logging.getLogger("qobuz-api").warning(
                    "Invalid JSON config value type for %s; expected a string%s",
                    _key, " or array" if _key == "QOBUZ_APP_SECRETS" else "")
                continue
            else:
                _value = str(_value).strip() if _key != "QOBUZ_PASSWORD" else str(_value)
            # Explicit Space variables override JSON values.
            if not os.getenv(_key, "").strip():
                os.environ[_key] = _value
        _JSON_CONFIG_OK = True
    except (json.JSONDecodeError, ValueError):
        _JSON_CONFIG_ERROR = "invalid_json"
        logging.getLogger("qobuz-api").warning(
            "Qobuz JSON configuration from %s is invalid; contents are not logged.",
            _JSON_SECRET_NAME or "configuration")
elif not _JSON_SECRET_NAME:
    _JSON_CONFIG_ERROR = "missing_secret_or_qbz_json"

# Load .env without requiring another dependency.
def _load_env_file(path: str = ".env") -> None:
    if not os.path.isfile(path):
        return
    try:
        from dotenv import load_dotenv
        load_dotenv(path)
        return
    except ImportError:
        pass
    try:
        with open(path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, value = line.split("=", 1)
                key, value = key.strip(), value.strip()
                if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                    value = value[1:-1]
                if key and key not in os.environ:
                    os.environ[key] = value
    except OSError:
        pass

_load_env_file()
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("qobuz-api")

class AuthenticationError(Exception): pass
class IneligibleError(Exception): pass
class InvalidAppIdError(Exception): pass
class InvalidAppSecretError(Exception): pass
class InvalidQuality(Exception): pass
class NonStreamable(Exception): pass

RESET = "Check your Qobuz credentials and authorized app configuration."

class QobuzClient:
    """Compact, self-contained version of the upstream project's API client."""
    def __init__(self, email: str, password: str, app_id: str, secrets: list[str]):
        self.secrets = secrets
        self.id = str(app_id)
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:83.0) Gecko/20100101 Firefox/83.0",
            "X-App-Id": self.id,
            "Content-Type": "application/json;charset=UTF-8",
        })
        self.base = "https://www.qobuz.com/api.json/0.2/"
        self.sec = None
        # Search uses a separate unauthenticated session: public proxies must
        # never receive the account token or signed playback credentials.
        self.search_session = requests.Session()
        self.search_session.headers.update({
            "User-Agent": "Mozilla/5.0 (compatible; EclipseQobuzSearch/1.0)",
            "X-App-Id": self.id,
            "Accept": "application/json",
        })
        self._proxy_lock = threading.RLock()
        self._proxy_pool = []
        self._proxy_last_refresh = 0.0
        self._proxy_refresh_interval = max(900, int(os.getenv("QOBUZ_PROXY_REFRESH_SECONDS", "1800")))
        self._proxy_max_candidates = max(50, int(os.getenv("QOBUZ_PROXY_MAX_CANDIDATES", "400")))
        self._proxy_test_workers = max(1, min(64, int(os.getenv("QOBUZ_PROXY_TEST_WORKERS", "32"))))
        self._proxy_timeout = max(2, min(15, int(os.getenv("QOBUZ_PROXY_TEST_TIMEOUT", "7"))))
        self._proxy_cooldown = max(30, int(os.getenv("QOBUZ_PROXY_COOLDOWN", "300")))
        self._proxy_failures = {}
        # Search requests are hedged across the fastest known relays so one
        # overloaded public proxy cannot serialize the whole request.
        self._proxy_latency = {}
        self._proxy_max_attempts = max(1, min(4, int(os.getenv("QOBUZ_PROXY_MAX_ATTEMPTS", "3"))))
        self._proxy_connect_timeout = max(1, min(4, int(os.getenv("QOBUZ_PROXY_CONNECT_TIMEOUT", "2"))))
        self._proxy_read_timeout = max(2, min(8, int(os.getenv("QOBUZ_PROXY_READ_TIMEOUT", "3"))))
        self._proxy_index = 0
        default_sources = [
            "https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/http.txt",
            "https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/https.txt",
            "https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/all/data.txt",
            "https://raw.githubusercontent.com/clarketm/proxy-list/master/proxy-list-raw.txt",
            "https://proxylist.geonode.com/api/proxy-list?limit=500&page=1&sort_by=lastChecked&sort_type=desc",
        ]
        configured_sources = os.getenv("QOBUZ_PROXY_SOURCES", "").strip()
        self._proxy_sources = [u.strip() for u in configured_sources.split(",") if u.strip()] or default_sources
        self._proxy_refresh_thread = None
        self.auth(email, password)
        self.cfg_setup()
        if os.getenv("QOBUZ_AUTO_SCRAPE_PROXIES", "1").strip().lower() not in ("0", "false", "no", "off"):
            self.refresh_search_proxies_async()

    def api_call(self, endpoint: str, **kwargs):
        if endpoint == "user/login":
            params = {"email": kwargs["email"], "password": kwargs["pwd"], "app_id": self.id}
        elif endpoint == "track/get": params = {"track_id": kwargs["id"]}
        elif endpoint == "album/get": params = {"album_id": kwargs["id"]}
        elif endpoint == "playlist/get":
            params = {"extra": "tracks", "playlist_id": kwargs["id"], "limit": 500, "offset": kwargs["offset"]}
        elif endpoint == "artist/get":
            params = {"app_id": self.id, "artist_id": kwargs["id"], "limit": 500, "offset": kwargs["offset"], "extra": "albums"}
        elif endpoint == "label/get":
            params = {"label_id": kwargs["id"], "limit": 500, "offset": kwargs["offset"], "extra": "albums"}
        elif endpoint == "favorite/getUserFavorites":
            unix = time.time()
            sig = "favoritegetUserFavorites" + str(unix) + kwargs["sec"]
            params = {"app_id": self.id, "user_auth_token": self.uat,
                      "type": kwargs.get("type", "albums"), "offset": kwargs.get("offset", 0),
                      "limit": kwargs.get("limit", 50), "request_ts": unix,
                      "request_sig": hashlib.md5(sig.encode("utf-8")).hexdigest()}
        elif endpoint == "track/getFileUrl":
            unix, track_id, fmt_id = time.time(), kwargs["id"], kwargs["fmt_id"]
            if int(fmt_id) not in (5, 6, 7, 27):
                raise InvalidQuality("format_id must be 5, 6, 7, or 27")
            sig = "trackgetFileUrlformat_id{}intentstreamtrack_id{}{}{}".format(
                fmt_id, track_id, unix, kwargs.get("sec", self.sec))
            params = {"request_ts": unix, "request_sig": hashlib.md5(sig.encode("utf-8")).hexdigest(),
                      "track_id": track_id, "format_id": fmt_id, "intent": "stream"}
        else:
            params = kwargs
        if endpoint in ("track/search", "album/search", "artist/search", "playlist/search"):
            response = self._search_request(endpoint, params)
        else:
            try:
                response = self.session.get(self.base + endpoint, params=params, timeout=30)
            except requests.RequestException as exc:
                raise RuntimeError("Unable to reach Qobuz API") from exc
        if endpoint == "user/login":
            if response.status_code == 401: raise AuthenticationError("Invalid Qobuz credentials")
            if response.status_code == 400: raise InvalidAppIdError("Invalid app ID")
        elif endpoint in ("track/getFileUrl", "favorite/getUserFavorites") and response.status_code == 400:
            raise InvalidAppSecretError("Qobuz rejected the app signature/secret")
        response.raise_for_status()
        try: return response.json()
        except ValueError as exc: raise RuntimeError("Qobuz returned invalid JSON") from exc

    # Qobuz's current official availability list (27 markets, Nov 2026).
    # Public proxy feeds without trustworthy country metadata are deliberately
    # excluded: an IP is eligible only when its reported exit country is allowed.
    QOBUZ_SUPPORTED_COUNTRIES = {
        "AR", "AU", "AT", "BE", "BR", "CA", "CL", "CO", "DK",
        "FI", "FR", "DE", "IE", "IT", "JP", "LU", "NL", "MX",
        "NZ", "NO", "PL", "PT", "ES", "SE", "CH", "GB", "US",
    }

    @classmethod
    def _extract_country_proxy_candidates(cls, payload, requested_country=None):
        """Extract only proxy records whose explicit country is Qobuz-supported."""
        found = set()

        def walk(obj):
            if isinstance(obj, dict):
                host = obj.get("ip") or obj.get("host") or obj.get("ip_address")
                port = obj.get("port")
                country = obj.get("country_code") or obj.get("countryCode") or obj.get("country")
                if host and port and country:
                    code = str(country).strip().upper()
                    if len(code) != 2:
                        # Some feeds provide country names rather than ISO codes.
                        names = {
                            "ARGENTINA": "AR", "AUSTRALIA": "AU", "AUSTRIA": "AT",
                            "BELGIUM": "BE", "BRAZIL": "BR", "CANADA": "CA",
                            "CHILE": "CL", "COLOMBIA": "CO", "DENMARK": "DK",
                            "FINLAND": "FI", "FRANCE": "FR", "GERMANY": "DE",
                            "IRELAND": "IE", "ITALY": "IT", "JAPAN": "JP",
                            "LUXEMBOURG": "LU", "NETHERLANDS": "NL", "MEXICO": "MX",
                            "NEW ZEALAND": "NZ", "NORWAY": "NO", "POLAND": "PL",
                            "PORTUGAL": "PT", "SPAIN": "ES", "SWEDEN": "SE",
                            "SWITZERLAND": "CH", "UNITED KINGDOM": "GB",
                            "UNITED STATES": "US",
                        }
                        code = names.get(code, "")
                    try:
                        valid_ip = all(0 <= int(part) <= 255 for part in str(host).split("."))
                        valid_ip = valid_ip and len(str(host).split(".")) == 4
                        valid_port = 1 <= int(port) <= 65535
                    except (TypeError, ValueError):
                        valid_ip = valid_port = False
                    if (code in cls.QOBUZ_SUPPORTED_COUNTRIES
                            and (requested_country is None or code == requested_country)
                            and valid_ip and valid_port):
                        found.add(f"{host}:{int(port)}")
                for value in obj.values():
                    walk(value)
            elif isinstance(obj, list):
                for value in obj:
                    walk(value)

        walk(payload)
        return found

    def _scrape_proxy_candidates(self):
        """Fetch country-filtered GeoNode results; never trust country-less lists."""
        candidates = set()
        scraper = requests.Session()
        scraper.headers.update({
            "User-Agent": "Mozilla/5.0 EclipseQobuzProxyPool/1.0",
            "Accept": "application/json",
        })
        endpoint = os.getenv(
            "QOBUZ_COUNTRY_PROXY_SOURCE",
            "https://proxylist.geonode.com/api/proxy-list",
        ).strip()
        per_country_limit = max(10, min(500, int(os.getenv("QOBUZ_PROXY_COUNTRY_LIMIT", "100"))))

        def fetch_country(country):
            try:
                response = scraper.get(
                    endpoint,
                    params={
                        "limit": per_country_limit,
                        "page": 1,
                        "sort_by": "lastChecked",
                        "sort_type": "desc",
                        "country": country,
                    },
                    timeout=12,
                )
                response.raise_for_status()
                payload = response.json()
                return self._extract_country_proxy_candidates(payload, country)
            except (requests.RequestException, ValueError) as exc:
                log.debug("Country proxy feed unavailable for %s: %s", country, exc)
                return set()

        # Fetch country feeds concurrently; country is checked again against
        # each returned record so a feed ignoring its query cannot add other regions.
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
            for result in executor.map(fetch_country, sorted(self.QOBUZ_SUPPORTED_COUNTRIES)):
                candidates.update(result)
                if len(candidates) >= self._proxy_max_candidates:
                    break
        return list(candidates)[:self._proxy_max_candidates]

    def _test_search_proxy(self, candidate):
        proxy_url = candidate if "://" in candidate else "http://" + candidate
        proxy_cfg = {"http": proxy_url, "https": proxy_url}
        # Validate against the actual public Qobuz search API and record latency.
        try:
            started = time.monotonic()
            response = requests.get(
                self.base + "artist/search",
                params={"app_id": self.id, "query": "Daft Punk", "limit": 1},
                headers={"User-Agent": "Mozilla/5.0 EclipseQobuzSearch/1.0", "Accept": "application/json"},
                proxies=proxy_cfg, timeout=(self._proxy_connect_timeout, self._proxy_read_timeout),
            )
            if response.status_code != 200:
                return None
            data = response.json()
            if isinstance(data, dict) and isinstance(data.get("artists"), dict):
                return proxy_url, time.monotonic() - started
        except (requests.RequestException, ValueError):
            pass
        return None

    def refresh_search_proxies(self):
        """Scrape public feeds, validate Qobuz access, and rank by latency."""
        candidates = self._scrape_proxy_candidates()
        working = []
        if candidates:
            with concurrent.futures.ThreadPoolExecutor(max_workers=self._proxy_test_workers) as executor:
                for result in executor.map(self._test_search_proxy, candidates):
                    if result:
                        working.append(result)
        with self._proxy_lock:
            if working:
                for proxy, latency in working:
                    self._proxy_latency[proxy] = latency
                self._proxy_pool = [p for p, _ in sorted(working, key=lambda item: item[1])]
                self._proxy_failures = {p: until for p, until in self._proxy_failures.items() if p in self._proxy_pool}
                self._proxy_latency = {p: v for p, v in self._proxy_latency.items() if p in self._proxy_pool}
            self._proxy_last_refresh = time.time()
            count = len(self._proxy_pool)
        log.info("Qobuz proxy pool refresh: %d working proxies (%d candidates)", count, len(candidates))
        return count

    def refresh_search_proxies_async(self):
        with self._proxy_lock:
            if self._proxy_refresh_thread and self._proxy_refresh_thread.is_alive():
                return
            self._proxy_refresh_thread = threading.Thread(
                target=self._proxy_refresh_loop, name="qobuz-proxy-scraper", daemon=True
            )
            self._proxy_refresh_thread.start()

    def _proxy_refresh_loop(self):
        while True:
            try:
                self.refresh_search_proxies()
            except Exception:
                log.exception("Automatic Qobuz proxy scraping failed")
            time.sleep(self._proxy_refresh_interval)

    def _next_search_proxies(self):
        now = time.time()
        with self._proxy_lock:
            active = [p for p in self._proxy_pool if self._proxy_failures.get(p, 0) <= now]
            active.sort(key=lambda p: self._proxy_latency.get(p, float("inf")))
            return active[:self._proxy_max_attempts]

    def _search_via_proxy(self, endpoint, params, proxy):
        """One isolated unauthenticated search request through a public relay."""
        started = time.monotonic()
        response = requests.get(
            self.base + endpoint,
            params=params,
            headers={"User-Agent": "Mozilla/5.0 (compatible; EclipseQobuzSearch/1.0)",
                     "X-App-Id": self.id, "Accept": "application/json"},
            proxies={"http": proxy, "https": proxy},
            timeout=(self._proxy_connect_timeout, self._proxy_read_timeout),
        )
        elapsed = time.monotonic() - started
        if response.status_code != 200:
            raise RuntimeError(f"Search proxy returned HTTP {response.status_code}")
        # Reject proxy error pages that happen to use HTTP 200.
        try:
            payload = response.json()
        except ValueError as exc:
            raise RuntimeError("Search proxy returned non-JSON content") from exc
        if not isinstance(payload, dict):
            raise RuntimeError("Search proxy returned an invalid JSON response")
        return response, elapsed

    def _search_request(self, endpoint, params):
        proxies = self._next_search_proxies()
        if proxies:
            # Hedged requests: race the fastest few validated proxies and use
            # the first successful Qobuz response instead of waiting serially.
            executor = concurrent.futures.ThreadPoolExecutor(max_workers=len(proxies))
            futures = {executor.submit(self._search_via_proxy, endpoint, params, proxy): proxy
                       for proxy in proxies}
            pending = set(futures)
            last_error = None
            try:
                while pending:
                    done, pending = concurrent.futures.wait(
                        pending, timeout=self._proxy_connect_timeout + self._proxy_read_timeout,
                        return_when=concurrent.futures.FIRST_COMPLETED,
                    )
                    if not done:
                        break
                    for future in done:
                        proxy = futures[future]
                        try:
                            response, elapsed = future.result()
                            with self._proxy_lock:
                                previous = self._proxy_latency.get(proxy, elapsed)
                                self._proxy_latency[proxy] = previous * 0.7 + elapsed * 0.3
                                self._proxy_pool.sort(key=lambda p: self._proxy_latency.get(p, float("inf")))
                            return response
                        except Exception as exc:
                            last_error = exc
                            with self._proxy_lock:
                                self._proxy_failures[proxy] = time.time() + self._proxy_cooldown
            finally:
                # Cancel work that has not started. Running requests have strict
                # connect/read timeouts and cannot hold up the caller.
                for future in pending:
                    future.cancel()
                executor.shutdown(wait=False, cancel_futures=True)
        # If no relay responds quickly, keep search available via direct fallback.
        try:
            return self.search_session.get(
                self.base + endpoint, params=params, timeout=(2, 6)
            )
        except requests.RequestException as exc:
            raise RuntimeError("Unable to reach Qobuz search API via proxy pool or direct connection") from exc

    def auth(self, email, password):
        data = self.api_call("user/login", email=email, pwd=password)
        user = data.get("user", {})
        credential = user.get("credential", {})
        parameters = credential.get("parameters") or {}
        if not parameters:
            raise IneligibleError("The configured account is not eligible for this operation")
        self.uat = data["user_auth_token"]
        self.session.headers.update({"X-User-Auth-Token": self.uat})
        self.label = parameters.get("short_label", "unknown")

    def cfg_setup(self):
        # Tests only the explicitly supplied app secrets; it does not discover secrets.
        for secret in self.secrets:
            if not secret: continue
            try:
                self.api_call("track/getFileUrl", id=5966783, fmt_id=5, sec=secret)
                self.sec = secret
                break
            except InvalidAppSecretError:
                continue
            except requests.HTTPError:
                # A different upstream failure doesn't prove that the secret is invalid.
                continue
        if self.sec is None:
            raise InvalidAppSecretError("None of the configured QOBUZ_APP_SECRETS values was accepted")

    def multi_meta(self, endpoint, key, item_id, item_type=None):
        offset, remaining = 0, 1
        while remaining > 0:
            if item_type in ("tracks", "albums"):
                data = self.api_call(endpoint, id=item_id, offset=offset, type=item_type)[item_type]
            else:
                data = self.api_call(endpoint, id=item_id, offset=offset)
            yield data
            if offset == 0:
                remaining = max(0, int(data.get(key, 0)) - 500)
            else:
                remaining -= 500
            offset += 500

    def get_album_meta(self, id): return self.api_call("album/get", id=id)
    def get_track_meta(self, id): return self.api_call("track/get", id=id)
    def get_track_url(self, id, fmt_id): return self.api_call("track/getFileUrl", id=id, fmt_id=fmt_id)

    def get_track_lyrics(self, track_id):
        """Fetch Qobuz's signed lyrics URL, then resolve the actual lyrics JSON.

        Qobuz's lyricsUrl endpoint is signed independently from getFileUrl. The
        returned CloudFront URL is short-lived, so resolve it server-side rather
        than caching it in the browser.
        """
        if not self.sec:
            raise InvalidAppSecretError("No accepted Qobuz app secret is configured")
        try:
            track_id = int(track_id)
        except (TypeError, ValueError) as exc:
            raise ValueError("track_id must be an integer") from exc

        request_ts = int(time.time())
        signature_source = f"tracklyricsUrltrack_id{track_id}{request_ts}{self.sec}"
        request_sig = hashlib.md5(signature_source.encode("utf-8")).hexdigest()
        headers = {
            "Authorization": f"Bearer {self.uat}",
            "X-Device-Platform": "android",
            "X-Device-Model": "ChatGPT-HiFi-Player",
            "X-Device-OS-Version": "16",
            "X-App-Version": "10.1.2.0",
            "User-Agent": "Dalvik/2.1.0 (Linux; U; Android 16) QobuzMobileAndroid/10.1.2.0",
            "Accept-Encoding": "gzip",
        }
        params = {
            "track_id": track_id,
            "app_id": self.id,
            "request_ts": request_ts,
            "request_sig": request_sig,
        }
        try:
            response = self.session.get(self.base + "track/lyricsUrl", params=params,
                                        headers=headers, timeout=25)
            response.raise_for_status()
            url_data = response.json()
            lyrics_url = url_data.get("lyrics_url") if isinstance(url_data, dict) else None
            if not lyrics_url:
                raise RuntimeError("Qobuz did not return lyrics_url")
            lyrics_response = requests.get(lyrics_url, headers={
                "User-Agent": headers["User-Agent"], "Accept-Encoding": "gzip",
            }, timeout=25)
            lyrics_response.raise_for_status()
            lyrics_data = lyrics_response.json()
        except requests.RequestException as exc:
            raise RuntimeError("Unable to retrieve Qobuz lyrics") from exc
        except ValueError as exc:
            raise RuntimeError("Qobuz returned invalid lyrics JSON") from exc

        original = lyrics_data.get("original") or {}
        source_lines = original.get("lines") or []
        synced = []
        plain_lines = []
        lrc_lines = []
        for line in source_lines:
            if not isinstance(line, dict):
                continue
            text = str(line.get("line") or "").strip()
            if not text:
                # Keep paragraph breaks in plain text but don't create timed blanks.
                if plain_lines and plain_lines[-1] != "":
                    plain_lines.append("")
                continue
            plain_lines.append(text)
            start = line.get("start")
            if start is None:
                continue
            try:
                seconds = max(0.0, float(start) / 1000.0)
            except (TypeError, ValueError):
                continue
            synced.append({"t": seconds, "text": text})
            minutes = int(seconds // 60)
            remainder = seconds - minutes * 60
            lrc_lines.append(f"[{minutes:02d}:{remainder:05.2f}]{text}")
        plain_text = "\n".join(plain_lines).strip()
        lrc_text = "\n".join(lrc_lines)
        return {
            "track_id": lyrics_data.get("track_id", track_id),
            "album_id": lyrics_data.get("album_id"),
            "language": original.get("lang"),
            "type": original.get("type"),
            "lyrics": plain_text or None,
            "subtitles": lrc_text or None,
            "synced": synced or None,
            "original": original,
            "translation_langs": lyrics_data.get("translation_langs", []),
            "publishers": lyrics_data.get("publishers", []),
            "writers": lyrics_data.get("writers"),
        }

    def get_artist_meta(self, id): return self.multi_meta("artist/get", "albums_count", id)
    def get_plist_meta(self, id): return self.multi_meta("playlist/get", "tracks_count", id)
    def get_label_meta(self, id): return self.multi_meta("label/get", "albums_count", id)
    def search_albums(self, query, limit): return self.api_call("album/search", query=query, limit=limit)
    def search_artists(self, query, limit): return self.api_call("artist/search", query=query, limit=limit)
    def search_playlists(self, query, limit): return self.api_call("playlist/search", query=query, limit=limit)
    def search_tracks(self, query, limit): return self.api_call("track/search", query=query, limit=limit)
    def get_favorite_albums(self, offset, limit): return self.api_call("favorite/getUserFavorites", type="albums", offset=offset, limit=limit, sec=self.sec)
    def get_favorite_tracks(self, offset, limit): return self.api_call("favorite/getUserFavorites", type="tracks", offset=offset, limit=limit, sec=self.sec)
    def get_favorite_artists(self, offset, limit): return self.api_call("favorite/getUserFavorites", type="artists", offset=offset, limit=limit, sec=self.sec)
    def get_user_playlists(self, limit): return self.api_call("playlist/getUserPlaylists", limit=limit)

router = APIRouter(tags=["Qobuz"])
_client: Optional[QobuzClient] = None

def get_client() -> QobuzClient:
    global _client
    if _client is not None: return _client
    email, password = os.getenv("QOBUZ_EMAIL", "").strip(), os.getenv("QOBUZ_PASSWORD", "")
    app_id = os.getenv("QOBUZ_APP_ID", "").strip()
    secrets = [s.strip() for s in os.getenv("QOBUZ_APP_SECRETS", "").split(",") if s.strip()]
    missing = [k for k, v in {"QOBUZ_EMAIL": email, "QOBUZ_PASSWORD": password,
                              "QOBUZ_APP_ID": app_id, "QOBUZ_APP_SECRETS": secrets}.items() if not v]
    if missing: raise HTTPException(status_code=503, detail="Missing environment configuration: " + ", ".join(missing))
    try:
        _client = QobuzClient(email, password, app_id, secrets)
        return _client
    except (AuthenticationError, IneligibleError, InvalidAppIdError, InvalidAppSecretError) as exc:
        log.warning("Client initialization failed: %s", type(exc).__name__)
        raise HTTPException(status_code=502, detail=f"Qobuz client initialization failed: {type(exc).__name__}") from exc
    except Exception as exc:
        log.warning("Client initialization error: %s", type(exc).__name__)
        raise HTTPException(status_code=502, detail="Qobuz initialization failed; check credentials and upstream availability") from exc

def call(fn, *args, **kwargs):
    try: return fn(*args, **kwargs)
    except HTTPException: raise
    except InvalidQuality as exc: raise HTTPException(status_code=422, detail=str(exc)) from exc
    except (AuthenticationError, IneligibleError, InvalidAppIdError, InvalidAppSecretError) as exc:
        raise HTTPException(status_code=502, detail=f"Qobuz request failed: {type(exc).__name__}") from exc
    except Exception as exc:
        log.warning("Upstream request failed: %s", type(exc).__name__)
        raise HTTPException(status_code=502, detail="Qobuz request failed; check IDs, access rights, and upstream response") from exc

@router.get("/")
@router.get("/api")
def root(): return {"name": "Qobuz REST API", "version": "2.1.0", "docs": "/docs", "health": "/qobuz/health", "endpoints": {"search": "/qobuz/search/{kind}?q=...&limit=20", "track": "/qobuz/tracks/{track_id}", "track_file_url": "/qobuz/tracks/{track_id}/file-url?format_id=7", "lyrics": "/qobuz/tracks/{track_id}/lyrics", "album": "/qobuz/albums/{album_id}", "artist_albums": "/qobuz/artists/{artist_id}/albums", "playlist": "/qobuz/playlists/{playlist_id}", "user_playlists": "/qobuz/playlists", "label_albums": "/qobuz/labels/{label_id}/albums", "favorites": "/qobuz/favorites/{kind}"}}
@router.get("/health")
def health():
    return {
        "status": "ok",
        "client_initialized": _client is not None,
        "json_secret_configured": bool(_JSON_SECRET_NAME),
        "json_secret_source": _CONFIG_SOURCE,
        "json_secret_parsed": _JSON_CONFIG_OK,
        "json_secret_error": _JSON_CONFIG_ERROR,
        "required_config_present": {
            "QOBUZ_EMAIL": bool(os.getenv("QOBUZ_EMAIL", "").strip()),
            "QOBUZ_PASSWORD": bool(os.getenv("QOBUZ_PASSWORD", "")),
            "QOBUZ_APP_ID": bool(os.getenv("QOBUZ_APP_ID", "").strip()),
            "QOBUZ_APP_SECRETS": bool(os.getenv("QOBUZ_APP_SECRETS", "").strip()),
        },
    }
@router.get("/search/{kind}")
def search(kind: str, q: str = Query(min_length=1, max_length=300), limit: int = Query(20, ge=1, le=50)):
    c = get_client(); methods = {"tracks": c.search_tracks, "albums": c.search_albums, "artists": c.search_artists, "playlists": c.search_playlists}
    if kind not in methods: raise HTTPException(status_code=404, detail="kind must be tracks, albums, artists, or playlists")
    return call(methods[kind], q, limit)
@router.get("/tracks/{track_id}")
def track_metadata(track_id: str): return call(get_client().get_track_meta, track_id)
@router.get("/albums/{album_id}")
def album_metadata(album_id: str): return call(get_client().get_album_meta, album_id)
@router.get("/tracks/{track_id}/file-url")
def track_file_url(track_id: str, format_id: int = Query(7, description="Qobuz format ID: 5, 6, 7, or 27")):
    if format_id not in (5, 6, 7, 27): raise HTTPException(status_code=422, detail="format_id must be one of 5, 6, 7, 27")
    return call(get_client().get_track_url, track_id, format_id)
@router.get("/tracks/{track_id}/lyrics")
def track_lyrics(track_id: str):
    """Return Qobuz synced and plain lyrics for playback and file tagging."""
    try:
        return call(get_client().get_track_lyrics, track_id)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
@router.get("/artists/{artist_id}/albums")
def artist_albums(artist_id: str): return {"pages": call(lambda: list(get_client().get_artist_meta(artist_id)))}
@router.get("/playlists/{playlist_id}")
def playlist(playlist_id: str): return {"pages": call(lambda: list(get_client().get_plist_meta(playlist_id)))}
@router.get("/labels/{label_id}/albums")
def label_albums(label_id: str): return {"pages": call(lambda: list(get_client().get_label_meta(label_id)))}
@router.get("/favorites/{kind}")
def favorites(kind: str, offset: int = Query(0, ge=0), limit: int = Query(50, ge=1, le=500)):
    c = get_client(); methods = {"albums": c.get_favorite_albums, "tracks": c.get_favorite_tracks, "artists": c.get_favorite_artists}
    if kind not in methods: raise HTTPException(status_code=404, detail="kind must be albums, tracks, or artists")
    return call(methods[kind], offset, limit)
@router.get("/playlists")
def user_playlists(limit: int = Query(50, ge=1, le=500)): return call(get_client().get_user_playlists, limit)

