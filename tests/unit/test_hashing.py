import pytest

from straitwatch.common.hashing import token_col, token_py


def test_token_deterministic_and_keyed():
    assert token_py("p1", 224000000) == token_py("p1", "224000000")
    assert len(token_py("p1", 224000000)) == 16
    assert token_py("p1", 224000000) != token_py("p2", 224000000)  # keyed by the pepper
    assert token_py("p1", 224000000) != token_py("p1", 224000001)
    assert token_py("p1", None) is None


@pytest.mark.spark
def test_spark_token_equals_python(spark):
    df = spark.createDataFrame([("224000000",), ("538012594",), (None,)], "mmsi string")
    got = [r.t for r in df.select(token_col("pep", "mmsi").alias("t")).collect()]
    assert got == [token_py("pep", "224000000"), token_py("pep", "538012594"), None]
