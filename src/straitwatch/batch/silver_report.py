"""WP4 Verify — Silver health report (read-only): uniqueness, quarantine reasons, SCD2 invariants, data minimisation,
quality-gate history, CDC state. Exit code 1 if an invariant is broken."""
from __future__ import annotations

import sys

from pyspark.sql import functions as F

from straitwatch.common.spark import get_spark
from straitwatch.common.tables import GOLD_DQ, SILVER

FORBIDDEN = {"mmsi", "name", "callsign", "owner_name", "owner_email", "owner_phone", "agent_name", "agent_email",
             "agent_phone", "master_name", "subject_mmsi"}


def main() -> int:
    s = get_spark("silver-report")
    ok = True
    rd = lambda k: s.read.format("delta").load(SILVER[k].path)  # noqa: E731
    for k in ("ais_position", "ais_position_dk"):
        df = rd(k)
        n, u = df.count(), df.select("msg_id").distinct().count()
        ok &= n == u
        print(f"{SILVER[k].name:28s} rows={n} distinct_msg_id={u} {'OK' if n == u else 'DUPLICATES!'}")
        if n:
            df.groupBy("ship_type_group").count().orderBy(F.desc("count")).show(10, truncate=False)
    q = rd("ais_quarantine")
    print("silver.ais_quarantine rows=", q.count())
    q.select(F.explode("dq_reasons").alias("reason")).groupBy("reason").count().orderBy(F.desc("count")).show()
    st = rd("ais_static")
    cur = st.filter("is_current")
    nv, ncur = st.select("vessel_token").distinct().count(), cur.count()
    ok &= nv == ncur
    print(f"silver.ais_static versions={st.count()} vessels={nv} current_rows={ncur} "
          f"{'OK (one current row per vessel)' if nv == ncur else 'BROKEN SCD2'}")
    for k in SILVER:
        bad = FORBIDDEN & set(rd(k).columns)
        ok &= not bad
        print(f"  minimisation {SILVER[k].name:28s} forbidden columns: {sorted(bad) or 'none'}")
    for k in ("port_calls", "vessel_registry", "erasure_requests"):
        print(f"{SILVER[k].name:28s} rows={rd(k).count()}")
    rd("port_calls").groupBy("status").count().orderBy("status").show()
    dq = s.read.format("delta").load(GOLD_DQ["dq_results"].path)
    print("gold.dq_results rows=", dq.count())
    dq.orderBy(F.desc("run_ts")).select("run_ts", "run_kind", "table_name", "checked_rows", "failed_rows",
                                        "success_pct", "blocking_failed", "failed_expectations").show(8, truncate=60)
    print("SILVER_REPORT", "OK" if ok else "FAILED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
