"""Geometry as plain Column expressions (no Spark 4.2 geo types needed) + pure-Python twins for tests/tools."""
from __future__ import annotations

import math

R_NM = 3440.065  # Earth radius in nautical miles


# ---------- pure Python (reference implementation) ----------
def haversine_nm_py(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dphi, dlmb = math.radians(lat2 - lat1), math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dlmb / 2) ** 2
    return 2 * R_NM * math.asin(math.sqrt(a))


def bearing_deg_py(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2, dl = math.radians(lat1), math.radians(lat2), math.radians(lon2 - lon1)
    x = math.sin(dl) * math.cos(p2)
    y = math.cos(p1) * math.sin(p2) - math.sin(p1) * math.cos(p2) * math.cos(dl)
    return (math.degrees(math.atan2(x, y)) + 360) % 360


def in_bbox_py(lat: float, lon: float, bb: dict) -> bool:
    return bb["lat_min"] <= lat <= bb["lat_max"] and bb["lon_min"] <= lon <= bb["lon_max"]


# ---------- Spark Column expressions ----------
def _c(x):
    from pyspark.sql import functions as F

    if isinstance(x, str):
        return F.col(x)
    if isinstance(x, (int, float)):
        return F.lit(float(x))
    return x


def haversine_nm(lat1, lon1, lat2, lon2):
    from pyspark.sql import functions as F

    lat1, lon1, lat2, lon2 = map(_c, (lat1, lon1, lat2, lon2))
    p1, p2 = F.radians(lat1), F.radians(lat2)
    dphi, dlmb = F.radians(lat2 - lat1), F.radians(lon2 - lon1)
    a = F.sin(dphi / 2) ** 2 + F.cos(p1) * F.cos(p2) * F.sin(dlmb / 2) ** 2
    return F.lit(2 * R_NM) * F.asin(F.sqrt(a))


def bearing_deg(lat1, lon1, lat2, lon2):
    from pyspark.sql import functions as F

    lat1, lon1, lat2, lon2 = map(_c, (lat1, lon1, lat2, lon2))
    p1, p2, dl = F.radians(lat1), F.radians(lat2), F.radians(lon2 - lon1)
    x = F.sin(dl) * F.cos(p2)
    y = F.cos(p1) * F.sin(p2) - F.sin(p1) * F.cos(p2) * F.cos(dl)
    return (F.degrees(F.atan2(x, y)) + 360) % 360


def zone_id_col(zones: dict, lat="lat", lon="lon"):
    """First matching zone from config/aoi.yaml#zones (bbox or circle), else 'OTHER'."""
    from pyspark.sql import functions as F

    lat_c, lon_c = _c(lat), _c(lon)
    expr = None
    for zid, z in zones.items():
        if z["type"] == "bbox":
            cond = lat_c.between(z["lat_min"], z["lat_max"]) & lon_c.between(z["lon_min"], z["lon_max"])
        elif z["type"] == "circle":
            cond = haversine_nm(lat_c, lon_c, z["lat"], z["lon"]) <= z["radius_nm"]
        else:
            raise ValueError(f"unknown zone type {z['type']}")
        expr = F.when(cond, F.lit(zid)) if expr is None else expr.when(cond, F.lit(zid))
    return F.lit("OTHER") if expr is None else expr.otherwise(F.lit("OTHER"))
