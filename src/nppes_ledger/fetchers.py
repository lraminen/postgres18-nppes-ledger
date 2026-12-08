"""Download public CMS archives without extracting or retaining partial files."""

from __future__ import annotations

import os
from pathlib import Path
import tempfile
import time
from urllib.parse import unquote, urljoin, urlsplit

import httpx


_RETRY_STATUSES = {408, 429, 500, 502, 503, 504}
_REDIRECT_STATUSES = {301, 302, 303, 307, 308}


def _https_url(url: str) -> None:
    parts = urlsplit(url)
    if parts.scheme.lower() != "https" or not parts.hostname or parts.username or parts.password:
        raise ValueError("Archive URL must be an HTTPS URL without credentials")


def fetch_archive(url: str, directory: Path) -> Path:
    """Stream an HTTPS ZIP to *directory*, atomically replacing any existing file.

    Transient HTTP and transport failures are retried from the beginning; incomplete
    downloads are removed. Redirects are accepted only to HTTPS destinations.
    """
    _https_url(url)
    name = unquote(urlsplit(url).path.rsplit("/", 1)[-1])
    if not name or name in {".", ".."} or "/" in name or "\\" in name or not name.lower().endswith(".zip"):
        raise ValueError("Archive URL must end in a ZIP filename")
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    destination = directory / name
    timeout = httpx.Timeout(60.0, connect=15.0)
    with httpx.Client(timeout=timeout, headers={"Accept-Encoding": "identity"}) as client:
        for attempt in range(3):
            temporary = None
            try:
                current = url
                for _ in range(11):
                    _https_url(current)
                    with client.stream("GET", current) as response:
                        if response.status_code in _REDIRECT_STATUSES:
                            location = response.headers.get("location")
                            if not location:
                                raise ValueError("Redirect is missing a location")
                            current = urljoin(current, location)
                            continue
                        response.raise_for_status()
                        with tempfile.NamedTemporaryFile(dir=directory, prefix=f".{name}.", suffix=".part", delete=False) as output:
                            temporary = Path(output.name)
                            for chunk in response.iter_bytes(chunk_size=1024 * 1024):
                                output.write(chunk)
                        os.replace(temporary, destination)
                        return destination
                raise ValueError("Too many archive redirects")
            except (httpx.TransportError, httpx.HTTPStatusError) as exc:
                if isinstance(exc, httpx.HTTPStatusError) and exc.response.status_code not in _RETRY_STATUSES:
                    raise
                if attempt == 2:
                    raise
                time.sleep(2**attempt)
            finally:
                if temporary is not None:
                    temporary.unlink(missing_ok=True)
    raise RuntimeError("Archive download failed")
