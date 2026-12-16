"""The one trust store for every Python script in this repo.

Why this exists: the cluster's routes (CPD, MinIO, Presto) are served with the
OpenShift ingress CA, which is self-signed. Python's bundled CAs (certifi) reject it,
so each script grew its own ``_ssl_verify()`` and its own warning suppression, and
the MinIO upload simply ran with verification off.

Trust sources, in order — all behind ``verify()``:

  1. ``WXD_SSL_VERIFY=false``       explicit opt-out -> False (one warning, no spam)
  2. ``WXD_SSL_VERIFY=<path>``      that CA bundle (relative paths resolve from the repo root)
  3. ``certs/watsonxdata-ca.pem``   the cluster CA bundle written by ``bin/demo setup``
  4. the operating system store     via the ``truststore`` package (macOS keychain,
                                    Windows store, Linux system CAs) -> True
  5. nothing available              False, with a warning

Usage — ``init()`` must run BEFORE ``requests``, ``urllib3`` or ``boto3`` are imported
(truststore replaces ``ssl.SSLContext``; injecting after urllib3 has subclassed it ends
in a RecursionError):

    from lib import tls          # scripts/ is on sys.path
    tls.init()
    import requests
    requests.get(url, verify=tls.verify())
"""
from __future__ import annotations

import os
import warnings
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CA = ROOT / "certs" / "watsonxdata-ca.pem"

_FALSE = {"0", "false", "no"}
_TRUE = {"1", "true", "yes"}
_os_store = False
_inited = False
_warned: set[str] = set()


def init() -> bool:
    """Make Python's ssl use the OS trust store. Idempotent; True when active."""
    global _inited, _os_store
    if not _inited:
        _inited = True
        try:
            import truststore
            truststore.inject_into_ssl()
            _os_store = True
        except Exception:                     # not installed / unsupported platform
            _os_store = False
    return _os_store


def ca_file(env: str = "WXD_SSL_VERIFY") -> str | None:
    """Path of the cluster CA bundle (env value if it is a file, else certs/), or None."""
    value = os.getenv(env, "").strip()
    if value and value.lower() not in _FALSE | _TRUE:
        p = Path(value).expanduser()
        p = p if p.is_absolute() else ROOT / p
        if p.is_file():
            return str(p)
    return str(DEFAULT_CA) if DEFAULT_CA.is_file() else None


def verify(env: str = "WXD_SSL_VERIFY", *, label: str = "") -> bool | str:
    """The value to hand ``requests`` / boto3 / prestodb as ``verify``."""
    init()
    value = os.getenv(env, "").strip().lower()
    if value in _FALSE:
        return _insecure(f"{env}=false", label)
    ca = ca_file(env)
    if ca:
        return ca
    if _os_store:
        return True
    return _insecure("no CA bundle and no OS trust store (pip install truststore)", label)


def describe(v: bool | str) -> str:
    """Short text for a banner line."""
    if v is False:
        return "off"
    if v is True:
        return "operating-system trust store"
    return f"CA bundle {Path(v).name}"


def explain(exc: BaseException) -> str:
    """One line for a failed HTTPS call (a `requests` exception), with the fix - instead of a
    traceback. A certificate failure names the trust sources; anything else says what failed."""
    text = str(exc)
    url = getattr(getattr(exc, "request", None), "url", "") or ""
    where = f" ({url.split('?')[0]})" if url else ""
    low = text.lower()
    if "certificate" in low or "ssl" in type(exc).__name__.lower() or "ssl" in low:
        ca = ca_file()
        trusted = f"CA bundle {Path(ca).name}" if ca else (
            "the operating-system store" if _os_store else "nothing (no CA bundle, no OS store)")
        return (f"TLS verification failed{where}: the server's certificate is not trusted by "
                f"{trusted} - run `bin/demo setup` (it writes certs/watsonxdata-ca.pem), or set "
                f"WXD_SSL_VERIFY in .env to the cluster's CA bundle")
    if "timed out" in low or "timeout" in type(exc).__name__.lower():
        return f"no answer in time{where} - check VPN / network and WXD_CPD_HOST in .env"
    if "connection" in type(exc).__name__.lower() or "refused" in low or "resolve" in low:
        return f"cannot connect{where} - check VPN / network and WXD_CPD_HOST in .env"
    return f"{type(exc).__name__}{where}: {text[:300]}"


def _insecure(reason: str, label: str) -> bool:
    """Verification off: say so once per reason and silence urllib3's per-request warning."""
    if reason not in _warned:
        _warned.add(reason)
        print(f"  [tls] WARN {label + ': ' if label else ''}TLS verification is OFF ({reason})",
              file=__import__("sys").stderr)
    try:
        import urllib3
        warnings.filterwarnings("ignore", category=urllib3.exceptions.InsecureRequestWarning)
    except Exception:
        pass
    return False
