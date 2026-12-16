# load_medallion_legacy.py — backward-compatibility shim
# Renamed to load_medallion.py.  Import the new module so old
# Spark application paths still work (e.g. via WXD_SPARK_APP env override).
from load_medallion import *  # noqa: F401,F403
