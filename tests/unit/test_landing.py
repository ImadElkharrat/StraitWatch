"""T3.3 — landing loader helpers."""
import gzip

import pytest

pytestmark = pytest.mark.spark  # module imports pyspark


def test_truncated_gzip_is_salvaged(tmp_path):
    from straitwatch.batch.landing_loader import read_gzip_lines

    good = tmp_path / "good.ndjson.gz"
    with gzip.open(good, "wt", encoding="utf-8") as fh:
        fh.write("".join(f'{{"i":{i}}}\n' for i in range(1000)))
    assert read_gzip_lines(good) == ([f'{{"i":{i}}}' for i in range(1000)], 0)

    cut = tmp_path / "cut.ndjson.gz"
    cut.write_bytes(good.read_bytes()[:-30])  # crash: gzip trailer and last block missing
    lines, truncated = read_gzip_lines(cut)
    assert truncated == 1 and 0 < len(lines) <= 1000
    assert all(x.startswith('{"i":') and x.endswith("}") for x in lines)  # only complete lines kept


def test_ready_skips_recent_files(tmp_path):
    import os
    import time

    from straitwatch.batch.landing_loader import _ready

    old, new = tmp_path / "old.gz", tmp_path / "new.gz"
    old.write_text("x")
    new.write_text("y")
    os.utime(old, (time.time() - 3600, time.time() - 3600))
    assert _ready([old, new], 300) == [old]
