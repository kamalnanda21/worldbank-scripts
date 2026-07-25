"""
Small pickle-backed disk cache keyed by URL.

Used to avoid re-downloading and re-parsing the same PDF on every run.
"""
import hashlib
import os
import pickle
import time

DEFAULT_EXPIRY = 86400 * 7  # 7 days


def cache_key(url):
    """Stable filename-safe key for a URL."""
    return hashlib.md5(url.encode("utf-8")).hexdigest()


def setup(cache_dir):
    os.makedirs(cache_dir, exist_ok=True)


def load(cache_dir, url, expiry=DEFAULT_EXPIRY):
    """Return the cached value, or None if absent/expired/unreadable."""
    path = os.path.join(cache_dir, f"{cache_key(url)}.pkl")
    if not os.path.exists(path):
        return None
    try:
        if time.time() - os.path.getmtime(path) >= expiry:
            return None
        with open(path, "rb") as f:
            return pickle.load(f)
    except Exception as e:
        print(f"Cache read failed for {url}: {e}")
        return None


def save(cache_dir, url, value):
    """Persist a value. Never raises - a cache failure must not fail the run."""
    if value is None:
        return
    path = os.path.join(cache_dir, f"{cache_key(url)}.pkl")
    tmp = path + ".tmp"
    try:
        os.makedirs(cache_dir, exist_ok=True)
        # Write to a temp file first so a crash cannot leave a corrupt entry.
        with open(tmp, "wb") as f:
            pickle.dump(value, f)
        os.replace(tmp, path)
    except Exception as e:
        print(f"Cache write failed for {url}: {e}")
        try:
            if os.path.exists(tmp):
                os.remove(tmp)
        except OSError:
            pass
