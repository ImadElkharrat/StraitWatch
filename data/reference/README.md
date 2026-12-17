# Reference data (S4)

| File | Source | Notes |
|---|---|---|
| `mid_flags.csv` | ITU — Table of Maritime Identification Digits, <https://www.itu.int/gladapp/Allocation/MIDs> (downloaded 18/11/2026, 292 MIDs) | MID = first 3 digits of the MMSI → flag state. Several MIDs can map to one country (e.g. 224/225 Spain). |
| `ports_strait.csv` | Curated by the team for the ingest bbox (ADR-002); UN/LOCODEs cross-checked against AIS `Destination` values seen in the spike | **Approximate coordinates** (`coord_quality = approx`). The NGA World Port Index (Pub. 150) download returned HTTP 503 on 18/11/2026 → `python tools/fetch_reference.py` retries it and stores `data/reference/wpi.csv`. |
| zones | `config/aoi.yaml` | Loaded into `bronze.ref_zones` by the reference loader. |
