import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))


@pytest.fixture(scope="session")
def spark():
    os.environ.setdefault("SPARK_MASTER", "local[1]")
    os.environ.setdefault("SHUFFLE_PARTITIONS", "1")
    from ctl.jobs.common import spark_session

    s = spark_session("tests")
    yield s
    s.stop()
