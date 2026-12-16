"""oc_env._ssl_context must return a stdlib SSLContext even after tls.init() (truststore) or any
other subclass replaced ssl.SSLContext - and must not recurse setting verify_flags (Python 3.14)."""
import ssl
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import oc_env  # noqa: E402

CA = Path(__file__).resolve().parents[2] / "certs" / "watsonxdata-ca.pem"


def test_pristine_class_survives_a_replaced_ssl_context():
    class Sub(ssl.SSLContext):
        pass

    orig = ssl.SSLContext
    ssl.SSLContext = Sub
    try:
        if not CA.is_file():
            return                      # no bundle in a fresh checkout: nothing to load
        ctx = oc_env._ssl_context(str(CA))
        assert type(ctx).__module__ == "ssl" and not isinstance(ctx, Sub)
        assert ssl.SSLContext is Sub    # the temporary restore is undone
    finally:
        ssl.SSLContext = orig
