"""T6.1 — exploratory analysis on Silver + gate tuning. Produces docs/eda/*.png, docs/eda/eda.json and
notebooks/01_eda.ipynb (outputs embedded: maps, distributions, gate search).

Gate search (Denmark): for each candidate meridian (0.1° steps), count in-trip crossings (consecutive reports < 20 min
apart on both sides) per 0.1° latitude band; the densest meridian × 0.4° latitude window becomes the gate, its span
being the 5th–95th percentile of the crossing latitudes in that window.
"""
from __future__ import annotations

import base64
import json
import os
import sys

from pyspark.sql import Window
from pyspark.sql import functions as F

from straitwatch.common.config import load_config, project_root
from straitwatch.common.spark import get_spark
from straitwatch.common.tables import SILVER
from straitwatch.transforms.kpis import one_report_per_instant

OUT = project_root() / "docs" / "eda"


def _plt():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    return plt


def coverage_map(pdf, title, path, gate=None, zones=None, bbox=None):
    plt = _plt()
    fig, ax = plt.subplots(figsize=(8, 6))
    hb = ax.hexbin(pdf["lon"], pdf["lat"], gridsize=120, bins="log", mincnt=1, cmap="viridis")
    fig.colorbar(hb, ax=ax, label="positions (log)")
    if gate:
        ax.plot([gate["lon"], gate["lon"]], [gate["lat_min"], gate["lat_max"]], color="red", lw=3, label="gate")
    for zid, z in (zones or {}).items():
        if z["type"] == "bbox":
            ax.plot([z["lon_min"], z["lon_max"], z["lon_max"], z["lon_min"], z["lon_min"]],
                    [z["lat_min"], z["lat_min"], z["lat_max"], z["lat_max"], z["lat_min"]], "--", lw=1, label=zid)
    if bbox:
        ax.set_xlim(bbox[0], bbox[1])
        ax.set_ylim(bbox[2], bbox[3])
    ax.set_title(title)
    ax.set_xlabel("longitude")
    ax.set_ylabel("latitude")
    ax.legend(loc="lower left", fontsize=8)
    fig.savefig(path, dpi=110, bbox_inches="tight")
    plt.close(fig)


def sog_hist(pdfs: dict, path):
    plt = _plt()
    fig, ax = plt.subplots(figsize=(7, 4))
    for name, pdf in pdfs.items():
        ax.hist(pdf["sog_kn"].dropna().clip(0, 30), bins=60, alpha=0.5, density=True, label=name)
    ax.set_xlabel("SOG (kn)")
    ax.set_title("Speed over ground")
    ax.legend()
    fig.savefig(path, dpi=110, bbox_inches="tight")
    plt.close(fig)


def gate_search(pos, max_gap_min=20):
    w = Window.partitionBy("vessel_token").orderBy("event_ts")
    d = (pos.select("vessel_token", "event_ts", "lat", "lon")
         .withColumn("lon_p", F.lag("lon").over(w)).withColumn("lat_p", F.lag("lat").over(w))
         .withColumn("gap", F.col("event_ts").cast("long") - F.lag("event_ts").over(w).cast("long"))
         .filter(F.col("lon_p").isNotNull() & (F.col("gap") < max_gap_min * 60)))
    lo = F.least("lon", "lon_p")
    hi = F.greatest("lon", "lon_p")
    d = d.filter((F.floor(hi * 10) > F.floor(lo * 10)) & ((hi - lo) < 0.5))  # crosses ≥ 1 candidate meridian
    c = (d.withColumn("m", F.explode(F.sequence(F.floor(lo * 10).cast("int") + 1, F.floor(hi * 10).cast("int"))))
         .withColumn("meridian", F.col("m") / 10.0)
         .withColumn("lat_x", F.col("lat_p") + (F.col("meridian") - F.col("lon_p")) / (F.col("lon") - F.col("lon_p"))
                     * (F.col("lat") - F.col("lat_p")))
         .withColumn("dir", F.when(F.col("lon") > F.col("lon_p"), "EB").otherwise("WB")))
    band = c.groupBy("meridian", (F.floor(F.col("lat_x") * 10) / 10).alias("lat_band")).agg(
        F.count("*").alias("n"), F.sum((F.col("dir") == "EB").cast("int")).alias("eb"))
    return c, band


def notebook(cells, path):
    meta = {"kernelspec": {"name": "python3", "display_name": "Python 3"}, "language_info": {"name": "python"}}
    nb = {"nbformat": 4, "nbformat_minor": 5, "metadata": meta, "cells": []}
    for i, (kind, src, img) in enumerate(cells):
        if kind == "md":
            nb["cells"].append({"cell_type": "markdown", "id": f"c{i}", "metadata": {}, "source": src})
        else:
            outs = []
            if img:
                outs.append({"output_type": "display_data", "metadata": {},
                             "data": {"image/png": base64.b64encode(open(img, "rb").read()).decode(),
                                      "text/plain": f"<{os.path.basename(img)}>"}})
            nb["cells"].append({"cell_type": "code", "id": f"c{i}", "metadata": {}, "execution_count": i,
                                "source": src, "outputs": outs})
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(nb, indent=1), encoding="utf-8")


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    spark = get_spark("eda")
    aoi = load_config("aoi")
    gib = spark.read.format("delta").load(SILVER["ais_position"].path)
    dk = spark.read.format("delta").load(SILVER["ais_position_dk"].path)
    res = {"gibraltar": {"rows": gib.count(), "vessels": gib.select("vessel_token").distinct().count()},
           "denmark": {"rows": dk.count(), "vessels": dk.select("vessel_token").distinct().count(),
                       "hours": dk.select(F.date_trunc("hour", "event_ts")).distinct().count()}}
    g_pdf = gib.select("lat", "lon", "sog_kn").toPandas()
    d_pdf = dk.select("lat", "lon", "sog_kn").sample(fraction=min(1.0, 400_000 / max(res["denmark"]["rows"], 1)),
                                                    seed=1).toPandas()
    ib = aoi["ingest_bbox"]
    coverage_map(g_pdf, "Gibraltar — Silver positions (receiver coverage)", OUT / "gibraltar_coverage.png",
                 gate=aoi["gates"]["g1_meridian"], zones=aoi["zones"],
                 bbox=(ib["lon_min"], ib["lon_max"], ib["lat_min"], ib["lat_max"]))
    sog_hist({"Gibraltar": g_pdf, "Denmark": d_pdf}, OUT / "sog_distribution.png")
    res["gibraltar"]["moving_share_sog_gt_3"] = float((g_pdf["sog_kn"] > 3).mean())
    res["denmark"]["moving_share_sog_gt_3"] = float((d_pdf["sog_kn"] > 3).mean())

    # gate search (Denmark)
    c, band = gate_search(one_report_per_instant(dk))
    b = band.toPandas()
    best = None
    for m, grp in b.groupby("meridian"):
        grp = grp.set_index("lat_band")["n"]
        for lat0 in grp.index:  # densest 0.4° latitude window on this meridian
            n = int(grp[(grp.index >= lat0) & (grp.index < lat0 + 0.4)].sum())
            if best is None or n > best[0]:
                best = (n, float(m), float(lat0))
    n, m, lat0 = best
    lats = c.filter((F.col("meridian") == m) & F.col("lat_x").between(lat0, lat0 + 0.4)) \
        .agg(F.percentile_approx("lat_x", [0.05, 0.95]).alias("q")).first().q
    gate_dk = {"lon": round(m, 2), "lat_min": round(lats[0], 3), "lat_max": round(lats[1], 3)}
    top = (b.groupby("meridian")["n"].sum().sort_values(ascending=False).head(8))
    res["denmark"]["gate"] = gate_dk
    res["denmark"]["gate_crossings_in_window"] = n
    res["denmark"]["top_meridians"] = {str(k): int(v) for k, v in top.items()}
    coverage_map(d_pdf, f"Denmark — Silver positions, gate {gate_dk}", OUT / "denmark_coverage_gate.png",
                 gate=gate_dk)
    (OUT / "eda.json").write_text(json.dumps(res, indent=2), encoding="utf-8")

    show_plot = ("from pathlib import Path\n\nfrom IPython.display import Image, display\n\n"
                 "root = next(p for p in (Path.cwd(), *Path.cwd().parents) if (p / 'docs/eda').is_dir())\n"
                 "plots = root / 'docs' / 'eda'\n")
    notebook([
        ("md", "# 01 — EDA (T6.1)\nCoverage, speeds and gate tuning on Silver. Generated by "
               "`src/straitwatch/ml/eda.py` (outputs embedded; re-run the script to refresh).", None),
        ("md", f"## Volumes\n```json\n{json.dumps({k: {kk: vv for kk, vv in v.items() if kk != 'top_meridians'} for k, v in res.items()}, indent=1)}\n```", None),  # noqa: E501
        ("code", show_plot + "display(Image(filename=str(plots / 'gibraltar_coverage.png')))",
         str(OUT / "gibraltar_coverage.png")),
        ("md", "Gibraltar: coastal receivers (Algeciras, Tanger Med, Ceuta, Málaga, Cádiz) → few reports mid-strait, "
               "hence very few observed G1 crossings (5 so far). ETA model developed on the Danish archive (ADR-008).",
         None),
        ("code", "display(Image(filename=str(plots / 'sog_distribution.png')))", str(OUT / "sog_distribution.png")),
        ("code", "display(Image(filename=str(plots / 'denmark_coverage_gate.png')))",
         str(OUT / "denmark_coverage_gate.png")),
        ("md", f"Top meridians by in-trip crossings: `{res['denmark']['top_meridians']}`\n\n"
               f"**Chosen Danish gate → `config/ml.yaml`**: `{gate_dk}` ({n} crossings in the window).", None),
        ("md", "## Reproduce from Silver\nRun `spark-submit src/straitwatch/ml/eda.py` in the Spark environment "
               "with the Gibraltar and Danish Silver tables available.", None),
    ], project_root() / "notebooks" / "01_eda.ipynb")
    print("EDA", json.dumps(res, default=str))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
