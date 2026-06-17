#!/usr/bin/env python3
"""
Minimal MDCx-style Japanese AV metadata scraper demo.

Resolve one or more product numbers across DMM-style and fallback sources, merge
metadata field by field, and write poster/NFO output with conservative request
pacing for batch runs.
"""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import html
import json
import re
import sys
import threading
import time
import warnings
from pathlib import Path
from typing import Iterable, Optional
from urllib.parse import quote, urljoin, urlparse
from xml.sax.saxutils import escape as xml_escape

warnings.filterwarnings("ignore", message="urllib3 v2 only supports OpenSSL")

import requests


USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/126.0.0.0 Safari/537.36"
)

DMM_HEADERS = {
    "User-Agent": USER_AGENT,
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "ja-JP,ja;q=0.9,en-US;q=0.8,en;q=0.7",
    "Cache-Control": "no-cache",
}

_INLINE_SCRIPT_SPLIT_RE = re.compile(
    r'\\?"]\)\s*</script>\s*<script>\s*self\.__next_f\.push\(\[1,\s*\\?"',
    re.IGNORECASE,
)


class HostRateLimiter:
    """Small per-host limiter mirroring MDCx's network-layer request pacing."""

    def __init__(
        self,
        requests_per_second: float = 8.0,
        *,
        clock=time.monotonic,
        sleeper=time.sleep,
    ):
        self.interval = 1.0 / requests_per_second if requests_per_second > 0 else 0.0
        self._clock = clock
        self._sleeper = sleeper
        self._next_allowed_at: dict[str, float] = {}
        self._lock = threading.Lock()

    def wait(self, url: str) -> float:
        if self.interval <= 0:
            return 0.0

        host = urlparse(url).netloc.lower()
        if not host:
            return 0.0

        with self._lock:
            now = self._clock()
            next_allowed_at = self._next_allowed_at.get(host, 0.0)
            delay = max(next_allowed_at - now, 0.0)
            scheduled_at = max(now, next_allowed_at)
            self._next_allowed_at[host] = scheduled_at + self.interval

        if delay > 0:
            self._sleeper(delay)
        return delay


class ThrottledSession(requests.Session):
    RETRY_STATUS_CODES = {429, 500, 502, 503, 504}

    def __init__(
        self,
        *,
        rate_limiter: HostRateLimiter | None = None,
        request_retries: int = 3,
        retry_base_delay: float = 0.8,
        sleeper=time.sleep,
    ):
        super().__init__()
        self.rate_limiter = rate_limiter
        self.request_retries = max(int(request_retries), 1)
        self.retry_base_delay = max(float(retry_base_delay), 0.0)
        self._sleeper = sleeper

    def request(self, method: str, url: str, **kwargs) -> requests.Response:
        last_error: requests.RequestException | None = None
        for attempt in range(self.request_retries):
            if self.rate_limiter is not None:
                self.rate_limiter.wait(url)

            try:
                response = self._raw_request(method, url, **kwargs)
            except requests.RequestException as exc:
                last_error = exc
                if attempt >= self.request_retries - 1:
                    raise
                self._sleep_before_retry(attempt)
                continue

            if response.status_code in self.RETRY_STATUS_CODES and attempt < self.request_retries - 1:
                try:
                    response.close()
                except AttributeError:
                    pass
                self._sleep_before_retry(attempt, response=response)
                continue
            return response

        if last_error is not None:
            raise last_error
        raise RuntimeError(f"{method} {url} failed without response")

    def _raw_request(self, method: str, url: str, **kwargs) -> requests.Response:
        return super().request(method, url, **kwargs)

    def _sleep_before_retry(self, attempt: int, response: requests.Response | None = None) -> None:
        delay = retry_after_seconds(response) if response is not None else 0.0
        if delay <= 0:
            delay = self.retry_base_delay * (attempt + 1)
        if delay > 0:
            self._sleeper(delay)


def retry_after_seconds(response: requests.Response | None) -> float:
    if response is None:
        return 0.0
    value = response.headers.get("Retry-After")
    if not value:
        return 0.0
    try:
        return max(float(value), 0.0)
    except ValueError:
        return 0.0


@dataclasses.dataclass
class Movie:
    number: str
    title: str = ""
    actors: list[str] = dataclasses.field(default_factory=list)
    outline: str = ""
    originalplot: str = ""
    outline_source: str = ""
    release_date: str = ""
    runtime: str = ""
    director: str = ""
    maker: str = ""
    label: str = ""
    series: str = ""
    genres: list[str] = dataclasses.field(default_factory=list)
    detail_url: str = ""
    poster_url: str = ""
    source: str = "dmm"


MAIN_SOURCE_PRIORITY = [
    "mgstage",
    "official",
    "missav",
    "javbus",
    "javdbapi",
    "jav321",
    "dmm",
    "avbase",
]

OUTLINE_SOURCE_PRIORITY = [
    "theporndb",
    "dmm",
    "official",
    "mgstage",
    "prestige",
    "avbase",
    "jav321",
    "javdbapi",
    "javdb",
    "javbus",
]


def normalize_number(value: str) -> str:
    number = re.sub(r"\s+", "", value.strip()).upper()
    if not number:
        raise ValueError("empty product number")
    return number


def dmm_search_terms(number: str) -> list[str]:
    """Mirror the important MDCx DMM normalization for censored IDs."""
    current = number.lower()
    digit_groups = re.findall(r"[a-z]+-?(\d+)", current, re.IGNORECASE)
    if digit_groups:
        digits = digit_groups[0]
        if len(digits) >= 5 and digits.startswith("00"):
            current = current.replace(digits, digits[2:], 1)
        elif len(digits) == 4:
            current = current.replace("-", "0")

    terms = [current.replace("-", "00"), current.replace("-", "")]
    return unique([term for term in terms if term])


def dmm_search_urls(number: str) -> list[str]:
    urls: list[str] = []
    for term in dmm_search_terms(number):
        encoded = quote(term)
        urls.append(f"https://www.dmm.co.jp/search/=/searchstr={encoded}/sort=ranking/")
        urls.append(f"https://www.dmm.com/search/=/searchstr={encoded}/sort=ranking/")
    return unique(urls)


def unique(values: Iterable[str]) -> list[str]:
    seen: set[str] = set()
    result: list[str] = []
    for value in values:
        if value and value not in seen:
            seen.add(value)
            result.append(value)
    return result


def movie_has_payload(movie: Movie) -> bool:
    return bool(
        movie.title
        or movie.actors
        or movie.outline
        or movie.originalplot
        or movie.release_date
        or movie.runtime
        or movie.director
        or movie.maker
        or movie.label
        or movie.series
        or movie.genres
        or movie.detail_url
        or movie.poster_url
    )


def source_rank(source: str, priority: list[str]) -> int:
    normalized = source.lower()
    try:
        return priority.index(normalized)
    except ValueError:
        return len(priority)


def movies_by_source_priority(candidates: Iterable[Movie], priority: list[str]) -> list[Movie]:
    return sorted(
        [movie for movie in candidates if movie_has_payload(movie)],
        key=lambda movie: source_rank(movie.source, priority),
    )


def merge_movie_fields(candidates: Iterable[Movie]) -> Movie:
    movies = [movie for movie in candidates if movie_has_payload(movie)]
    if not movies:
        raise RuntimeError("No metadata candidates to merge")

    result = Movie(number=movies[0].number)
    for movie in movies_by_source_priority(movies, MAIN_SOURCE_PRIORITY):
        for field_name in (
            "title",
            "release_date",
            "runtime",
            "director",
            "maker",
            "label",
            "series",
            "detail_url",
            "poster_url",
        ):
            if not getattr(result, field_name) and getattr(movie, field_name):
                setattr(result, field_name, getattr(movie, field_name))
        if not result.actors and movie.actors:
            result.actors = movie.actors
        if not result.genres and movie.genres:
            result.genres = movie.genres

    for movie in movies_by_source_priority(movies, OUTLINE_SOURCE_PRIORITY):
        if not result.outline and movie.outline:
            result.outline = movie.outline
            result.outline_source = movie.source
        if not result.originalplot and movie.originalplot:
            result.originalplot = movie.originalplot
            if not result.outline_source:
                result.outline_source = movie.source

    result.source = "+".join(unique([movie.source for movie in movies]))
    return result


def build_session(
    *,
    rate_limiter: HostRateLimiter | None = None,
    request_retries: int = 3,
    retry_base_delay: float = 0.8,
) -> requests.Session:
    session = ThrottledSession(
        rate_limiter=rate_limiter,
        request_retries=request_retries,
        retry_base_delay=retry_base_delay,
    )
    session.headers.update(DMM_HEADERS)
    session.cookies.set("age_check_done", "1", domain=".dmm.co.jp")
    session.cookies.set("age_check_done", "1", domain=".dmm.com")
    session.cookies.set("existmag", "mag", domain=".javbus.com")
    return session


def fetch_text(session: requests.Session, url: str, referer: str = "") -> str:
    headers = {"Referer": referer} if referer else None
    response = session.get(url, headers=headers, timeout=25, allow_redirects=True)
    response.raise_for_status()
    response.encoding = response.apparent_encoding or response.encoding
    return response.text


def collapse_inline_script_splits(text: str) -> str:
    return _INLINE_SCRIPT_SPLIT_RE.sub("", text)


def decode_js_text(value: str) -> str:
    value = html.unescape(value)
    value = value.replace("\\/", "/")
    for escaped, plain in {
        "\\u0026": "&",
        "\\u003d": "=",
        "\\u003D": "=",
        "\\u003f": "?",
        "\\u003F": "?",
        "\\u002f": "/",
        "\\u002F": "/",
        "\\u003a": ":",
        "\\u003A": ":",
    }.items():
        value = value.replace(escaped, plain)
    return re.sub(r"\\u([0-9a-fA-F]{4})", lambda m: chr(int(m.group(1), 16)), value)


def extract_attrs(tag: str) -> dict[str, str]:
    return {
        match.group(1).lower(): html.unescape(match.group(3))
        for match in re.finditer(r"([a-zA-Z_:][-a-zA-Z0-9_:.]*)\s*=\s*(['\"])(.*?)\2", tag)
    }


def meta_content(document: str, names: Iterable[str]) -> str:
    wanted = {name.lower() for name in names}
    for tag in re.findall(r"(?is)<meta\b[^>]*>", document):
        attrs = extract_attrs(tag)
        key = (attrs.get("property") or attrs.get("name") or "").lower()
        if key in wanted and attrs.get("content"):
            return clean_text(attrs["content"])
    return ""


def extract_dmm_outline(document: str) -> str:
    selectors = [
        r'(?is)<p\b[^>]*class=["\'][^"\']*\bmg-b20\b[^"\']*["\'][^>]*>(.*?)</p>',
        r'(?is)<p\b[^>]*itemprop=["\']description["\'][^>]*>(.*?)</p>',
        r'(?is)<div\b[^>]*class=["\'][^"\']*\bmg-b20\b[^"\']*["\'][^>]*>(.*?)</div>',
    ]
    for pattern in selectors:
        for match in re.findall(pattern, document):
            text = clean_text(match)
            if text:
                return text

    description = meta_content(document, ["description", "og:description"])
    if description and not re.search(r"FANZA|DMM|通販|動画|レンタル", description):
        return description
    return ""


def clean_text(fragment: str) -> str:
    fragment = re.sub(r"(?is)<script\b.*?</script>", "", fragment)
    fragment = re.sub(r"(?is)<style\b.*?</style>", "", fragment)
    fragment = re.sub(r"(?i)<br\s*/?>", " / ", fragment)
    fragment = re.sub(r"(?is)<[^>]+>", " ", fragment)
    fragment = html.unescape(fragment)
    fragment = decode_js_text(fragment)
    return re.sub(r"\s+", " ", fragment).strip(" \t\r\n:：/|")


def anchor_texts(fragment: str) -> list[str]:
    values = [clean_text(match) for match in re.findall(r"(?is)<a\b[^>]*>(.*?)</a>", fragment)]
    return unique([value for value in values if value])


def extract_h1(document: str) -> str:
    matches = re.findall(r"(?is)<h1\b[^>]*>(.*?)</h1>", document)
    for match in matches:
        text = clean_text(match)
        if text:
            return text
    return ""


def trim_site_suffix(title: str) -> str:
    for marker in (" - FANZA", " - DMM", " | FANZA", " | DMM", "｜FANZA", "｜DMM"):
        if marker in title:
            return title.split(marker, 1)[0].strip()
    return title.strip()


def extract_labeled_values(document: str, labels: Iterable[str]) -> list[str]:
    for label in labels:
        values = extract_from_table_rows(document, label)
        if values:
            return values
        values = extract_from_definition_lists(document, label)
        if values:
            return values
    return []


def extract_from_table_rows(document: str, label: str) -> list[str]:
    for row in re.findall(r"(?is)<tr\b[^>]*>(.*?)</tr>", document):
        cells = re.findall(r"(?is)<t[dh]\b[^>]*>(.*?)</t[dh]>", row)
        if not cells:
            continue
        for index, cell in enumerate(cells):
            if label not in clean_text(cell):
                continue
            value_fragment = " ".join(cells[index + 1 :]) or row
            anchors = anchor_texts(value_fragment)
            if anchors:
                return anchors
            text = clean_text(value_fragment).replace(label, "").strip(" :：")
            if text:
                return split_loose_values(text)
    return []


def extract_from_definition_lists(document: str, label: str) -> list[str]:
    pattern = re.compile(
        r"(?is)<dt\b[^>]*>.*?" + re.escape(label) + r".*?</dt>\s*<dd\b[^>]*>(.*?)</dd>"
    )
    for match in pattern.findall(document):
        anchors = anchor_texts(match)
        if anchors:
            return anchors
        text = clean_text(match)
        if text:
            return split_loose_values(text)
    return []


def split_loose_values(text: str) -> list[str]:
    parts = re.split(r"\s*/\s*|\s*,\s*|\s+、\s*|\s+，\s*", text)
    return unique([part.strip() for part in parts if part.strip()])


def normalize_date(value: str) -> str:
    match = re.search(r"(20\d{2}|19\d{2})[/-](\d{1,2})[/-](\d{1,2})", value)
    if not match:
        return ""
    year, month, day = match.groups()
    return f"{year}-{int(month):02d}-{int(day):02d}"


def normalize_runtime(value: str) -> str:
    match = re.search(r"(\d{1,4})", value)
    return match.group(1) if match else clean_text(value)


def preferred_poster_url(image_url: str) -> str:
    url = decode_js_text(image_url)
    if url.startswith("//"):
        url = "https:" + url
    if url.endswith("ps.jpg"):
        return url[:-6] + "pl.jpg"
    return url


def is_dmm_detail_url(url: str) -> bool:
    parsed = urlparse(url)
    host = parsed.netloc.lower()
    return (
        (host.endswith("dmm.co.jp") and "/-/detail/=/cid=" in url)
        or (host.endswith("dmm.com") and "/-/detail/=/cid=" in url)
        or (host == "video.dmm.co.jp" and "/av/content/" in parsed.path)
        or (
            host in {"tv.dmm.co.jp", "tv.dmm.com"}
            and ("content=" in parsed.query or "seasonId=" in parsed.query)
        )
    )


def url_matches_number(url: str, terms: Iterable[str]) -> bool:
    content_id = detail_content_id(url)
    compact_id = re.sub(r"[^a-z0-9]+", "", content_id.lower())
    if not compact_id:
        return False
    return any(re.sub(r"[^a-z0-9]+", "", term.lower()) == compact_id for term in terms)


def detail_content_id(url: str) -> str:
    decoded = decode_js_text(url)
    patterns = [
        r"/cid=([^/?&#]+)",
        r"[?&](?:id|content|seasonId)=([^&#]+)",
    ]
    for pattern in patterns:
        match = re.search(pattern, decoded, re.IGNORECASE)
        if match:
            return match.group(1)
    return ""


def normalize_url(url: str, base_url: str) -> str:
    url = decode_js_text(url).strip()
    if not url or url.startswith("javascript:"):
        return ""
    if url.startswith("//"):
        return "https:" + url
    return urljoin(base_url, url)


def extract_detail_urls(search_html: str, search_url: str, terms: list[str]) -> list[str]:
    collapsed = collapse_inline_script_splits(search_html)
    decoded = decode_js_text(collapsed)
    candidates: list[str] = []

    for match in re.finditer(r"(?is)<a\b[^>]*\bhref\s*=\s*(['\"])(.*?)\1", collapsed):
        candidates.append(match.group(2))

    detail_value_re = re.compile(
        r"(?:detailUrl|detail_url)\\?\"\s*:\s*\\?\"((?:\\.|[^\"\\])*)",
        re.IGNORECASE,
    )
    candidates.extend(match.group(1) for match in detail_value_re.finditer(collapsed))

    url_res = [
        re.compile(
            r"https?://(?:www\.)?dmm\.(?:co\.jp|com)/[^\"'<>\\\s]+/-/detail/=/cid=[^\"'<>\\\s]+",
            re.IGNORECASE,
        ),
        re.compile(r"https?://video\.dmm\.co\.jp/av/content/\?[^\"'<>\\\s]+", re.IGNORECASE),
        re.compile(r"https?://tv\.dmm\.co\.jp/list/\?[^\"'<>\\\s]+", re.IGNORECASE),
        re.compile(r"https?://tv\.dmm\.com/[^\"'<>\\\s]+", re.IGNORECASE),
    ]
    for expression in url_res:
        candidates.extend(expression.findall(decoded))

    normalized = [normalize_url(candidate, search_url) for candidate in candidates]
    normalized = [url for url in normalized if is_dmm_detail_url(url)]
    normalized = [url for url in normalized if url_matches_number(url, terms)]
    return unique(normalized)


def parse_detail_html(number: str, detail_url: str, document: str) -> Movie:
    title = trim_site_suffix(extract_h1(document) or meta_content(document, ["og:title", "twitter:title"]))
    actors = extract_labeled_values(document, ["出演者", "女優", "モデル"])
    release_values = extract_labeled_values(document, ["発売日", "配信開始日", "商品発売日", "配信開始"])
    runtime_values = extract_labeled_values(document, ["収録時間", "再生時間"])
    maker_values = extract_labeled_values(document, ["メーカー"])
    label_values = extract_labeled_values(document, ["レーベル"])
    series_values = extract_labeled_values(document, ["シリーズ"])
    director_values = extract_labeled_values(document, ["監督"])
    genres = extract_labeled_values(document, ["ジャンル"])
    poster = preferred_poster_url(meta_content(document, ["og:image", "twitter:image"]))
    outline = extract_dmm_outline(document)

    movie = Movie(
        number=number,
        title=title,
        actors=actors,
        outline=outline,
        originalplot=outline,
        outline_source="dmm" if outline else "",
        release_date=normalize_date(" ".join(release_values)),
        runtime=normalize_runtime(" ".join(runtime_values)),
        maker=maker_values[0] if maker_values else "",
        label=label_values[0] if label_values else "",
        series=series_values[0] if series_values else "",
        director=director_values[0] if director_values else "",
        genres=genres,
        detail_url=detail_url,
        poster_url=poster,
        source="dmm",
    )
    enrich_from_json_ld(movie, document)
    return movie


def enrich_from_json_ld(movie: Movie, document: str) -> None:
    for block in re.findall(
        r"(?is)<script\b[^>]+type\s*=\s*(['\"])application/ld\+json\1[^>]*>(.*?)</script>",
        document,
    ):
        try:
            data = json.loads(html.unescape(block[1]))
        except json.JSONDecodeError:
            continue
        objects = data if isinstance(data, list) else [data]
        for item in objects:
            if not isinstance(item, dict):
                continue
            if not movie.title and isinstance(item.get("name"), str):
                movie.title = trim_site_suffix(item["name"])
            if not movie.outline and isinstance(item.get("description"), str):
                movie.outline = clean_text(item["description"])
                movie.originalplot = movie.originalplot or movie.outline
                movie.outline_source = movie.outline_source or movie.source
            if not movie.poster_url:
                image = item.get("image")
                if isinstance(image, str):
                    movie.poster_url = preferred_poster_url(image)
                elif isinstance(image, list) and image:
                    movie.poster_url = preferred_poster_url(str(image[0]))
            if not movie.release_date:
                date = item.get("datePublished") or item.get("uploadDate")
                if isinstance(date, str):
                    movie.release_date = normalize_date(date)
            if not movie.actors:
                movie.actors = names_from_jsonld(item.get("actor") or item.get("actors"))
            if not movie.genres:
                genre = item.get("genre")
                if isinstance(genre, str):
                    movie.genres = split_loose_values(genre)
                elif isinstance(genre, list):
                    movie.genres = unique([str(value) for value in genre if value])
            subject = item.get("subjectOf")
            if isinstance(subject, dict) and not movie.outline:
                description = subject.get("description")
                if isinstance(description, str):
                    movie.outline = clean_text(description)
                    movie.originalplot = movie.originalplot or movie.outline
                    movie.outline_source = movie.outline_source or movie.source


def names_from_jsonld(value: object) -> list[str]:
    if isinstance(value, dict):
        name = value.get("name")
        return [str(name)] if name else []
    if isinstance(value, list):
        values: list[str] = []
        for item in value:
            if isinstance(item, dict) and item.get("name"):
                values.append(str(item["name"]))
            elif isinstance(item, str):
                values.append(item)
        return unique(values)
    if isinstance(value, str):
        return split_loose_values(value)
    return []


def fallback_detail_urls(number: str) -> list[str]:
    return [
        f"https://www.dmm.co.jp/mono/dvd/-/detail/=/cid={term}/"
        for term in dmm_search_terms(number)
    ]


def resolve_movie(session: requests.Session, number: str) -> Movie:
    terms = dmm_search_terms(number)
    detail_urls: list[str] = []
    errors: list[str] = []
    candidates: list[Movie] = []

    for search_url in dmm_search_urls(number):
        try:
            search_html = fetch_text(session, search_url)
        except requests.RequestException as exc:
            errors.append(f"DMM search {search_url}: {exc}")
            continue
        detail_urls.extend(extract_detail_urls(search_html, search_url, terms))

    detail_urls = unique(detail_urls + fallback_detail_urls(number))
    for detail_url in detail_urls:
        try:
            detail_html = fetch_text(session, detail_url, referer=dmm_search_urls(number)[0])
            movie = parse_detail_html(number, detail_url, detail_html)
        except requests.RequestException as exc:
            errors.append(f"DMM detail {detail_url}: {exc}")
            continue
        if movie_has_payload(movie):
            candidates.append(movie)

    for resolver in (
        resolve_from_official,
        resolve_from_mgstage,
        resolve_from_javdb_api,
        resolve_from_jav321,
        resolve_from_javbus,
    ):
        try:
            movie = resolver(session, number)
        except Exception as exc:
            errors.append(f"{resolver.__name__}: {exc}")
            continue
        if movie_has_payload(movie):
            candidates.append(movie)

    if candidates:
        movie = merge_movie_fields(candidates)
        if movie.title and movie.poster_url:
            return movie

    raise RuntimeError(
        f"Could not parse complete metadata for {number}. "
        + ("; ".join(errors[-8:]) if errors else "no source returned metadata")
    )


def fetch_javbus_text(session: requests.Session, url: str) -> str:
    headers = {
        "Referer": "https://www.javbus.com/",
        "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
    }
    response = session.get(url, headers=headers, timeout=25, allow_redirects=True)
    response.raise_for_status()
    response.encoding = response.apparent_encoding or response.encoding
    if "driver-verify" in response.url or "Age Verification" in response.text:
        session.cookies.set("existmag", "mag", domain=".javbus.com")
        response = session.get(url, headers=headers, timeout=25, allow_redirects=True)
        response.raise_for_status()
        response.encoding = response.apparent_encoding or response.encoding
    return response.text


def resolve_from_javbus(session: requests.Session, number: str) -> Movie:
    detail_url = f"https://www.javbus.com/{quote(number)}"
    document = fetch_javbus_text(session, detail_url)
    movie = parse_javbus_html(number, detail_url, document)
    if movie.title and movie.poster_url:
        return movie
    raise RuntimeError(f"partial metadata from {detail_url}: {movie}")


def parse_javbus_html(number: str, detail_url: str, document: str) -> Movie:
    full_title = extract_h1(document) or extract_first(document, r"(?is)<h3\b[^>]*>(.*?)</h3>")
    if not full_title:
        full_title = trim_site_suffix(meta_content(document, ["og:title"]) or extract_title_tag(document))
    title = re.sub(rf"^{re.escape(number)}\s*", "", full_title, flags=re.IGNORECASE)
    title = trim_site_suffix(title.replace(" - JavBus", ""))

    poster = extract_raw_first(
        document,
        r'(?is)<a\b[^>]*class=["\']bigImage["\'][^>]*href=["\']([^"\']+)',
    )
    if poster:
        poster = urljoin(detail_url, poster)

    movie = Movie(
        number=number,
        title=title,
        actors=javbus_actors(document),
        release_date=normalize_date(javbus_info_value(document, "發行日期")),
        runtime=normalize_runtime(javbus_info_value(document, "長度")),
        director=first_or_empty(anchor_texts(javbus_info_fragment(document, "導演"))),
        maker=first_or_empty(anchor_texts(javbus_info_fragment(document, "製作商"))),
        label=first_or_empty(anchor_texts(javbus_info_fragment(document, "發行商"))),
        genres=javbus_genres(document),
        detail_url=detail_url,
        poster_url=poster,
        source="javbus",
    )
    return movie


def resolve_from_jav321(session: requests.Session, number: str) -> Movie:
    headers = {
        "Referer": "https://www.jav321.com/",
        "Accept-Language": "ja-JP,ja;q=0.9,zh-CN;q=0.8,zh;q=0.7,en;q=0.6",
        "User-Agent": USER_AGENT,
    }
    response = session.post(
        "https://www.jav321.com/search",
        data={"sn": number},
        headers=headers,
        timeout=15,
        allow_redirects=True,
    )
    response.raise_for_status()
    response.encoding = response.apparent_encoding or response.encoding
    movie = parse_jav321_html(number, response.url, response.text)
    if movie_has_payload(movie):
        return movie
    raise RuntimeError("empty Jav321 result")


def parse_jav321_html(number: str, detail_url: str, document: str) -> Movie:
    h3 = extract_raw_first(document, r"(?is)<h3\b[^>]*>(.*?)</h3>")
    title = clean_text(re.sub(r"(?is)<small\b.*?</small>", "", h3))
    if not title:
        title = clean_text(re.sub(r"(?is)<small\b.*?</small>", "", extract_title_tag(document)))
    web_number = jav321_value(document, "品番") or number
    title = re.sub(rf"^{re.escape(web_number)}\s*", "", title, flags=re.IGNORECASE)
    title = re.sub(rf"^{re.escape(number)}\s*", "", title, flags=re.IGNORECASE)

    poster = extract_raw_first(
        document,
        r'(?is)<img\b[^>]*class=["\'][^"\']*\bimg-responsive\b[^"\']*["\'][^>]*src=["\']([^"\']+)',
    )
    if poster:
        poster = normalize_url(poster, detail_url)

    actors = [
        clean_text(actor)
        for actor in re.findall(r'(?is)<a\b[^>]*href=["\']/star/[^"\']+["\'][^>]*>(.*?)</a>', document)
    ]
    if not actors:
        actors = split_loose_values(jav321_value(document, "出演者").replace("&nbsp;", " "))

    outline = extract_jav321_outline(document)
    return Movie(
        number=number,
        title=title,
        actors=unique([actor for actor in actors if actor]),
        outline=outline,
        originalplot=outline,
        outline_source="jav321" if outline else "",
        release_date=normalize_date(jav321_value(document, "配信開始日")),
        runtime=normalize_runtime(jav321_value(document, "収録時間")),
        maker=first_or_empty(anchor_texts(jav321_info_fragment(document, "製作会社"))),
        series=first_or_empty(anchor_texts(jav321_info_fragment(document, "シリーズ"))),
        genres=unique(re.findall(r'(?is)<a\b[^>]*href=["\']/genre/[^"\']+["\'][^>]*>(.*?)</a>', document)),
        detail_url=detail_url,
        poster_url=poster,
        source="jav321",
    )


def jav321_info_fragment(document: str, label: str) -> str:
    pattern = re.compile(r"(?is)<b>\s*" + re.escape(label) + r"\s*</b>\s*:\s*(.*?)<br\s*/?>")
    match = pattern.search(document)
    return match.group(1) if match else ""


def jav321_value(document: str, label: str) -> str:
    return clean_text(jav321_info_fragment(document, label))


def extract_jav321_outline(document: str) -> str:
    for label in ("简介", "簡介", "概要", "紹介", "Story", "Description"):
        pattern = re.compile(
            r"(?is)(?:<b>\s*" + re.escape(label) + r"\s*</b>|" + re.escape(label) + r")\s*[:：]\s*(.*?)<br\s*/?>"
        )
        if match := pattern.search(document):
            text = clean_text(match.group(1))
            if text:
                return text

    text_block_re = re.compile(
        r'(?is)<div\b[^>]*class=["\']row["\'][^>]*>\s*'
        r'<div\b[^>]*class=["\'][^"\']*\bcol-md-12\b[^"\']*["\'][^>]*>'
        r'\s*((?:(?!</div>).)+?)\s*</div>\s*</div>'
    )
    for match in text_block_re.finditer(document):
        block = match.group(1)
        if "<" in block:
            continue
        text = clean_text(block)
        if len(text) >= 30 and not any(
            marker in text for marker in ("品番", "出演者", "収録時間", "配信開始日", "Download")
        ):
            return text
    return ""


def resolve_from_javdb_api(session: requests.Session, number: str) -> Movie:
    response = session.get(
        "https://api.thejavdb.net/v1/movies",
        params={"q": number},
        headers={"Accept": "application/json", "User-Agent": USER_AGENT},
        timeout=15,
    )
    response.raise_for_status()
    payload = response.json()
    if isinstance(payload, dict) and isinstance(payload.get("data"), list):
        payload = payload["data"][0] if payload["data"] else {}
    elif isinstance(payload, dict) and isinstance(payload.get("movies"), list):
        payload = payload["movies"][0] if payload["movies"] else {}
    if not isinstance(payload, dict):
        raise RuntimeError("unexpected JavDB API response")

    outline = clean_text(str(payload.get("description") or ""))
    actors = payload.get("actresses") or payload.get("actors") or []
    genres = payload.get("genres") or []
    return Movie(
        number=clean_text(str(payload.get("universal_id") or "")) or number,
        title=clean_text(str(payload.get("title") or "")),
        actors=unique([clean_text(str(actor)) for actor in actors if actor]),
        outline=outline,
        originalplot=outline,
        outline_source="javdbapi" if outline else "",
        release_date=normalize_date(str(payload.get("release_date") or "")),
        runtime=normalize_runtime(str(payload.get("duration") or "")),
        maker=clean_text(str(payload.get("maker") or "")),
        label=clean_text(str(payload.get("label") or "")),
        series=clean_text(str(payload.get("series") or "")),
        genres=unique([clean_text(str(genre)) for genre in genres if genre]),
        detail_url=clean_text(str(payload.get("source_url") or "")),
        poster_url=normalize_url(str(payload.get("frontcover_url") or payload.get("fullcover_url") or ""), ""),
        source="javdbapi",
    )


OFFICIAL_PREFIXES = {
    "BBI": "https://bi-av.com",
    "BIB": "https://bi-av.com",
    "BEB": "https://bi-av.com",
    "BID": "https://bi-av.com",
    "BIST": "https://bi-av.com",
    "BWB": "https://bi-av.com",
    "CJOD": "https://bi-av.com",
    "CJVR": "https://bi-av.com",
    "CJOB": "https://bi-av.com",
}


def resolve_from_official(session: requests.Session, number: str) -> Movie:
    prefix = re.match(r"[A-Z]+", number.upper())
    base_url = OFFICIAL_PREFIXES.get(prefix.group(0) if prefix else "")
    if not base_url:
        raise RuntimeError("no official site mapping")

    search_url = f"{base_url}/search/list?keyword={number.replace('-', '')}"
    document = fetch_text(session, search_url)
    detail_url, poster_url = official_search_match(document, search_url, number)
    if not detail_url:
        raise RuntimeError("official search had no exact match")

    detail_html = fetch_text(session, detail_url, referer=search_url)
    movie = parse_official_html(number, detail_url, detail_html)
    if poster_url and not movie.poster_url:
        movie.poster_url = poster_url
    if movie_has_payload(movie):
        return movie
    raise RuntimeError("empty official result")


def official_search_match(document: str, search_url: str, number: str) -> tuple[str, str]:
    compact_number = number.upper().replace("-", "")
    for tag in re.findall(r"(?is)<a\b[^>]*class=[\"'][^\"']*\bimg\b[^\"']*\bhover\b[^\"']*[\"'][^>]*>.*?</a>", document):
        attrs = extract_attrs(tag)
        href = attrs.get("href") or ""
        if not href.upper().rstrip("/").endswith(compact_number):
            continue
        poster = extract_raw_first(tag, r'(?is)<img\b[^>]*(?:data-src|src)=["\']([^"\']+)')
        return normalize_url(href, search_url), normalize_url(poster, search_url)
    return "", ""


def parse_official_html(number: str, detail_url: str, document: str) -> Movie:
    title = extract_first(
        document,
        r'(?is)<h2\b[^>]*class=["\'][^"\']*\bp-workPage__title\b[^"\']*["\'][^>]*>(.*?)</h2>',
    )
    outline = extract_first(
        document,
        r'(?is)<p\b[^>]*class=["\'][^"\']*\bp-workPage__text\b[^"\']*["\'][^>]*>(.*?)</p>',
    )
    actors = [
        clean_text(actor)
        for actor in re.findall(
            r'(?is)<a\b[^>]*href=["\'][^"\']*/actress/[^"\']+["\'][^>]*>(.*?)</a>',
            document,
        )
    ]
    cover = extract_raw_first(
        document,
        r'(?is)<img\b[^>]*class=["\'][^"\']*\bswiper-lazy\b[^"\']*["\'][^>]*(?:data-src|src)=["\']([^"\']+)',
    )
    return Movie(
        number=number,
        title=title,
        actors=unique([actor for actor in actors if actor]),
        outline=outline,
        originalplot=outline,
        outline_source="official" if outline else "",
        release_date=normalize_official_date(official_adjacent_value(document, "発売日")),
        runtime=normalize_runtime(official_adjacent_value(document, "収録時間")),
        director=official_adjacent_value(document, "監督"),
        maker=official_adjacent_value(document, "製作商"),
        label=official_adjacent_value(document, "レーベル"),
        series=official_adjacent_value(document, "シリーズ"),
        genres=split_loose_values(official_adjacent_value(document, "ジャンル")),
        detail_url=detail_url,
        poster_url=normalize_url(cover, detail_url),
        source="official",
    )


def official_adjacent_value(document: str, label: str) -> str:
    pattern = re.compile(
        r"(?is)<div\b[^>]*>\s*" + re.escape(label) + r"\s*</div>\s*<div\b[^>]*>(.*?)</div>"
    )
    if match := pattern.search(document):
        return clean_text(match.group(1))
    return ""


def normalize_official_date(value: str) -> str:
    normalized = value.replace("年", "-").replace("月", "-").replace("日", "")
    return normalize_date(normalized)


def resolve_from_mgstage(session: requests.Session, number: str) -> Movie:
    errors: list[str] = []
    for candidate in mgstage_candidate_numbers(number):
        detail_url = f"https://www.mgstage.com/product/product_detail/{quote(candidate)}/"
        try:
            response = session.get(
                detail_url,
                headers={"Referer": "https://www.mgstage.com/", "User-Agent": USER_AGENT},
                cookies={"adc": "1"},
                timeout=15,
                allow_redirects=True,
            )
            response.raise_for_status()
            response.encoding = response.apparent_encoding or response.encoding
        except requests.RequestException as exc:
            errors.append(f"{candidate}: {exc}")
            continue
        movie = parse_mgstage_html(number, response.url, response.text)
        if movie.title or movie.outline or movie.poster_url:
            return movie
    raise RuntimeError("; ".join(errors) or "no MGStage candidate matched")


def mgstage_candidate_numbers(number: str) -> list[str]:
    compact = number.upper().replace("-", "")
    return unique(
        [
            remove_number_leading_zero(number),
            number.upper(),
            compact,
            remove_number_leading_zero(compact),
        ]
    )


def remove_number_leading_zero(number: str) -> str:
    normalized = number.upper().strip()
    if match := re.fullmatch(r"([A-Z0-9]+)-0+(\d+)", normalized):
        return f"{match.group(1)}-{match.group(2)}"
    return normalized


def parse_mgstage_html(number: str, detail_url: str, document: str) -> Movie:
    title = extract_first(
        document,
        r'(?is)<div\b[^>]*id=["\']center_column["\'][^>]*>.*?<h1\b[^>]*>(.*?)</h1>',
    )
    outline = extract_mgstage_outline(document)
    cover = extract_raw_first(document, r'(?is)<a\b[^>]*id=["\']EnlargeImage["\'][^>]*href=["\']([^"\']+)')
    return Movie(
        number=mgstage_table_value(document, "品番") or number,
        title=title,
        actors=split_loose_values(mgstage_table_value(document, "出演")),
        outline=outline,
        originalplot=outline,
        outline_source="mgstage" if outline else "",
        release_date=normalize_date(mgstage_table_value(document, "配信開始日")),
        runtime=normalize_runtime(mgstage_table_value(document, "収録時間")),
        maker=mgstage_table_value(document, "メーカー"),
        label=mgstage_table_value(document, "レーベル"),
        series=mgstage_table_value(document, "シリーズ"),
        genres=split_loose_values(mgstage_table_value(document, "ジャンル")),
        detail_url=detail_url,
        poster_url=normalize_url(cover, detail_url),
        source="mgstage",
    )


def mgstage_table_value(document: str, label: str) -> str:
    pattern = re.compile(
        r"(?is)<th\b[^>]*>\s*" + re.escape(label) + r"\s*：?\s*</th>\s*<td\b[^>]*>(.*?)</td>"
    )
    if match := pattern.search(document):
        return clean_text(match.group(1))
    return ""


def extract_mgstage_outline(document: str) -> str:
    block = extract_raw_first(
        document,
        r'(?is)<dl\b[^>]*id=["\']introduction["\'][^>]*>.*?<dd\b[^>]*>(.*?)</dd>',
    )
    return clean_text(block)


def extract_first(document: str, pattern: str) -> str:
    match = re.search(pattern, document)
    return clean_text(match.group(1)) if match else ""


def extract_raw_first(document: str, pattern: str) -> str:
    match = re.search(pattern, document)
    return html.unescape(match.group(1)).strip() if match else ""


def extract_title_tag(document: str) -> str:
    return extract_first(document, r"(?is)<title\b[^>]*>(.*?)</title>")


def first_or_empty(values: list[str]) -> str:
    return values[0] if values else ""


def javbus_info_fragment(document: str, label: str) -> str:
    pattern = re.compile(
        r'(?is)<p\b[^>]*>\s*<span\b[^>]*class=["\']header["\'][^>]*>\s*'
        + re.escape(label)
        + r"\s*:\s*</span>(.*?)</p>"
    )
    match = pattern.search(document)
    return match.group(1) if match else ""


def javbus_info_value(document: str, label: str) -> str:
    return clean_text(javbus_info_fragment(document, label))


def javbus_genres(document: str) -> list[str]:
    start = document.find("類別")
    end = document.find("star-show", start)
    if start >= 0 and end > start:
        document = document[start:end]
    values = [
        clean_text(value)
        for value in re.findall(r'(?is)<span\b[^>]*class=["\']genre["\'][^>]*>.*?<a\b[^>]*>(.*?)</a>', document)
    ]
    return unique([value for value in values if value])


def javbus_actors(document: str) -> list[str]:
    blocks = re.findall(r'(?is)<div\b[^>]*class=["\']star-name["\'][^>]*>(.*?)</div>', document)
    values: list[str] = []
    for block in blocks:
        values.extend(anchor_texts(block))
    if values:
        return unique(values)
    values = [
        clean_text(value)
        for value in re.findall(
            r'(?is)<a\b[^>]*class=["\']avatar-box["\'][^>]*>.*?<span>(.*?)</span>',
            document,
        )
    ]
    return unique([value for value in values if value])


def download_file(session: requests.Session, url: str, target: Path, referer: str = "") -> None:
    headers = {"Referer": referer} if referer else None
    response = session.get(url, headers=headers, stream=True, timeout=30)
    if response.status_code >= 400 and url.endswith("pl.jpg"):
        fallback = url[:-6] + "ps.jpg"
        response = session.get(fallback, headers=headers, stream=True, timeout=30)
    response.raise_for_status()
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("wb") as file:
        for chunk in response.iter_content(chunk_size=1024 * 64):
            if chunk:
                file.write(chunk)


def xml_node(name: str, value: str, indent: str = "  ") -> str:
    return f"{indent}<{name}>{xml_escape(value)}</{name}>"


def write_nfo(movie: Movie, poster_name: str, target: Path) -> None:
    year = movie.release_date[:4] if movie.release_date else ""
    lines = ['<?xml version="1.0" encoding="UTF-8" standalone="yes" ?>', "<movie>"]
    for name, value in [
        ("title", f"[{movie.number}] {movie.title}" if movie.title else movie.number),
        ("originaltitle", movie.title),
        ("sorttitle", movie.number),
        ("id", movie.number),
        ("num", movie.number),
        ("plot", movie.outline),
        ("outline", movie.outline),
        ("originalplot", movie.originalplot),
        ("premiered", movie.release_date),
        ("release", movie.release_date),
        ("year", year),
        ("runtime", movie.runtime),
        ("director", movie.director),
        ("studio", movie.maker),
        ("maker", movie.maker),
        ("label", movie.label),
        ("set", movie.series),
        ("website", movie.detail_url),
        ("thumb", poster_name),
    ]:
        if value:
            lines.append(xml_node(name, value))

    for genre in movie.genres:
        lines.append(xml_node("genre", genre))
    for genre in movie.genres:
        lines.append(xml_node("tag", genre))
    for actor in movie.actors:
        lines.extend(["  <actor>", xml_node("name", actor, indent="    "), "  </actor>"])

    lines.extend(["  <art>", xml_node("poster", poster_name, indent="    "), "  </art>", "</movie>", ""])
    target.write_text("\n".join(lines), encoding="utf-8")


def write_metadata(movie: Movie, target: Path) -> None:
    target.write_text(
        json.dumps(dataclasses.asdict(movie), ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )


@dataclasses.dataclass
class BatchResult:
    number: str
    output_dir: Path | None = None
    error: str = ""


class AsyncStartScheduler:
    def __init__(self, interval_seconds: float):
        self.interval_seconds = max(float(interval_seconds), 0.0)
        self._next_start_at = 0.0
        self._lock = asyncio.Lock()

    async def wait_turn(self) -> float:
        if self.interval_seconds <= 0:
            return 0.0

        async with self._lock:
            loop = asyncio.get_running_loop()
            now = loop.time()
            scheduled_at = max(now, self._next_start_at)
            delay = max(scheduled_at - now, 0.0)
            self._next_start_at = scheduled_at + self.interval_seconds

        if delay > 0:
            await asyncio.sleep(delay)
        return delay


def collect_number_args(cli_numbers: list[str], numbers_file: Path | None = None) -> list[str]:
    numbers = list(cli_numbers)
    if numbers_file is not None:
        for line in numbers_file.read_text(encoding="utf-8").splitlines():
            value = line.strip()
            if not value or value.startswith("#"):
                continue
            numbers.append(value)
    return numbers


def run(
    number_arg: str,
    out_dir: Path,
    *,
    rate_limiter: HostRateLimiter | None = None,
    request_retries: int = 3,
    retry_base_delay: float = 0.8,
) -> Path:
    number = normalize_number(number_arg)
    session = build_session(
        rate_limiter=rate_limiter,
        request_retries=request_retries,
        retry_base_delay=retry_base_delay,
    )
    movie = resolve_movie(session, number)
    movie_dir = out_dir / number
    movie_dir.mkdir(parents=True, exist_ok=True)

    poster_path = movie_dir / "poster.jpg"
    nfo_path = movie_dir / f"{number}.nfo"
    metadata_path = movie_dir / "metadata.json"

    download_file(session, movie.poster_url, poster_path, referer=movie.detail_url)
    write_nfo(movie, poster_path.name, nfo_path)
    write_metadata(movie, metadata_path)
    return movie_dir


async def run_batch(
    number_args: list[str],
    out_dir: Path,
    *,
    concurrency: int = 10,
    thread_time: float = 1.0,
    host_rate: float = 8.0,
    request_retries: int = 3,
    retry_base_delay: float = 0.8,
) -> list[BatchResult]:
    semaphore = asyncio.Semaphore(max(int(concurrency), 1))
    scheduler = AsyncStartScheduler(thread_time)
    rate_limiter = HostRateLimiter(requests_per_second=host_rate)

    async def scrape_one(number_arg: str) -> BatchResult:
        try:
            number = normalize_number(number_arg)
        except ValueError:
            number = number_arg
        async with semaphore:
            await scheduler.wait_turn()
            try:
                output_dir = await asyncio.to_thread(
                    run,
                    number_arg,
                    out_dir,
                    rate_limiter=rate_limiter,
                    request_retries=request_retries,
                    retry_base_delay=retry_base_delay,
                )
                return BatchResult(number=number, output_dir=output_dir)
            except Exception as exc:
                return BatchResult(number=number, error=str(exc))

    tasks = [asyncio.create_task(scrape_one(number_arg)) for number_arg in number_args]
    return await asyncio.gather(*tasks)


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Minimal MDCx-style poster/NFO CLI.")
    parser.add_argument("numbers", nargs="*", help="Product numbers, for example bbi-138 ssni-589")
    parser.add_argument("--out", default="output", type=Path, help="Output directory")
    parser.add_argument("--numbers-file", type=Path, help="Text file with one product number per line")
    parser.add_argument("--concurrency", default=10, type=int, help="Maximum concurrent scrape tasks")
    parser.add_argument("--thread-time", default=1.0, type=float, help="Delay in seconds between task starts")
    parser.add_argument("--host-rate", default=8.0, type=float, help="Maximum requests per second per host")
    parser.add_argument("--retries", default=3, type=int, help="HTTP retry attempts for retryable failures")
    parser.add_argument("--retry-base-delay", default=0.8, type=float, help="Base retry backoff in seconds")
    args = parser.parse_args(argv)

    numbers = collect_number_args(args.numbers, args.numbers_file)
    if not numbers:
        parser.error("provide at least one product number or --numbers-file")

    try:
        if len(numbers) == 1:
            movie_dir = run(
                numbers[0],
                args.out,
                rate_limiter=HostRateLimiter(requests_per_second=args.host_rate),
                request_retries=args.retries,
                retry_base_delay=args.retry_base_delay,
            )
            print(movie_dir)
            return 0

        results = asyncio.run(
            run_batch(
                numbers,
                args.out,
                concurrency=args.concurrency,
                thread_time=args.thread_time,
                host_rate=args.host_rate,
                request_retries=args.retries,
                retry_base_delay=args.retry_base_delay,
            )
        )
    except Exception as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    failed = False
    for result in results:
        if result.error:
            failed = True
            print(f"FAIL {result.number}: {result.error}", file=sys.stderr)
        else:
            print(f"OK {result.number}: {result.output_dir}")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
