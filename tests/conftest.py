import os

import pytest

os.environ.setdefault("STRAITWATCH_ROOT", os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


@pytest.fixture(scope="session")
def spark():
    pyspark = pytest.importorskip("pyspark")  # noqa: F841
    from straitwatch.common.spark import get_spark

    s = get_spark("straitwatch-tests", local=True)
    yield s
    s.stop()
