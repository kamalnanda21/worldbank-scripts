"""
Shared HTTP client for all World Bank API calls.

Provides a per-thread requests.Session with automatic retry, exponential
backoff and an always-on timeout, so a transient 5xx/429 or a hung socket
no longer truncates a fetch silently.
"""
import threading
import requests
from requests.adapters import HTTPAdapter

try:
    from urllib3.util.retry import Retry
except ImportError:  # very old urllib3
    from requests.packages.urllib3.util.retry import Retry

# Tunables
DEFAULT_TIMEOUT = 60          # seconds; applied to every request
PDF_TIMEOUT = 180             # PDFs are larger and slower
MAX_RETRIES = 5
BACKOFF_FACTOR = 1.5          # 0s, 1.5s, 3s, 6s, 12s between attempts
RETRY_STATUSES = (429, 500, 502, 503, 504)

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0 Safari/537.36"
)

_local = threading.local()


class FetchError(Exception):
    """Raised when a fetch fails after all retries, so callers can stop
    instead of silently continuing with partial data."""


def _build_retry():
    kwargs = dict(
        total=MAX_RETRIES,
        connect=MAX_RETRIES,
        read=MAX_RETRIES,
        status=MAX_RETRIES,
        backoff_factor=BACKOFF_FACTOR,
        status_forcelist=RETRY_STATUSES,
        raise_on_status=False,
    )
    # urllib3 >= 1.26 renamed method_whitelist -> allowed_methods
    try:
        return Retry(allowed_methods=frozenset(["GET", "HEAD"]), **kwargs)
    except TypeError:
        return Retry(method_whitelist=frozenset(["GET", "HEAD"]), **kwargs)


def _build_session():
    session = requests.Session()
    adapter = HTTPAdapter(
        max_retries=_build_retry(),
        pool_connections=32,
        pool_maxsize=32,
    )
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update({"User-Agent": USER_AGENT})
    return session


def get_session():
    """Return this thread's session (sessions are not shared across threads)."""
    session = getattr(_local, "session", None)
    if session is None:
        session = _build_session()
        _local.session = session
    return session


def get(url, params=None, timeout=DEFAULT_TIMEOUT, **kwargs):
    """GET with retry + timeout. Raises requests exceptions on final failure."""
    return get_session().get(url, params=params, timeout=timeout, **kwargs)


def get_json(url, params=None, timeout=DEFAULT_TIMEOUT, context=""):
    """
    GET and parse JSON, retrying transient failures.

    Raises FetchError if the request or JSON decode fails after all retries,
    so the caller can abort rather than proceed with incomplete data.
    """
    try:
        response = get(url, params=params, timeout=timeout)
        response.raise_for_status()
        return response.json()
    except Exception as e:
        raise FetchError(f"{context or url}: {type(e).__name__}: {e}") from e


def download(url, timeout=PDF_TIMEOUT, max_bytes=None):
    """
    Download a binary body (a PDF) with retry, timeout and a real size limit.

    Redirects are followed, and the size cap is enforced while streaming, so
    an oversized file is abandoned instead of being read fully into memory.
    Returns bytes, or None if the file exceeds max_bytes.
    """
    with get_session().get(
        url, timeout=timeout, stream=True, allow_redirects=True
    ) as response:
        response.raise_for_status()

        # Trust content-length only after redirects have been followed.
        if max_bytes:
            declared = response.headers.get("content-length")
            if declared and declared.isdigit() and int(declared) > max_bytes:
                return None

        chunks = []
        total = 0
        for chunk in response.iter_content(chunk_size=65536):
            if not chunk:
                continue
            total += len(chunk)
            if max_bytes and total > max_bytes:
                return None
            chunks.append(chunk)
        return b"".join(chunks)
