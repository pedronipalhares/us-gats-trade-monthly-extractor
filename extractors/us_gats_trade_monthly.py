"""
US monthly trade (imports, exports, re-exports) by partner country for 7 agri/input
product groups.

Sources
  1. USDA FAS GATS API — https://api.fas.usda.gov/api/gats  (header: X-Api-Key)
     Used ONLY as the commodity reference table: it enumerates every HS10 code
     that belongs to each HS chapter/heading and gives it a USDA commodity name.
     GATS republishes US Census trade data, but its data endpoints are rate
     limited to 1,000 requests/hour and only accept one partner x one month per
     call, which makes a 7-year bilateral panel impractical. So GATS supplies the
     commodity dictionary and Census supplies the numbers.
  2. US Census Bureau intltrade API — https://api.census.gov/data/timeseries/intltrade
     The data engine. One request per (HS prefix, flow) — the commodity
     predicate takes a trailing "*", e.g. "0203*" — returns the full multi-year
     monthly panel for every HS10 under that heading, across all partners.

     IMPORTANT: quantities are only populated at COMM_LVL=HS10. Querying at HS4
     or HS6 returns QTY=0 and UNIT="-", so every request is made at HS10.

Product groups (HS prefixes) — BICO-style aggregations
  soy          1201 (beans), 2304 (meal), 1507 (oil)
  corn         1005, 230330 (DDGS, conventionally tracked with the corn complex)
  poultry      0207, 160231, 160232, 160239
  beef         0201, 0202, 020610/020621/020622/020629 (bovine offal),
               021020 (dried/salted), 160250 (prepared)
  cattle       0102 (live bovine)
  pork         0203, 020630/020641/020649 (pork offal), 020910 (pig fat),
               021011/021012/021019 (cured hams & bacon), 160241/160242/160249 (prepared)
  fertilizers  2814, 3101, 3102, 3103, 3104, 3105

Offal matters: pork offal to China and bovine offal to Mexico/Japan/Egypt are both
large and volatile, and a beef/pork panel that omits them understates trade badly.

Flows — three values, not two
  imports     general imports (all physical arrivals)
  exports     DOMESTIC exports only (US-origin goods)
  re_exports  foreign exports: goods of foreign origin re-exported from the US

  The Census exports endpoint collapses to one total row per country-month unless
  DF is requested. With DF: "-" = total, "1" = domestic, "2" = foreign/re-export.
  We drop the "-" total rows and keep the split, because mixing the two badly
  distorts some series: HS 3104 to Brazil in 2023-03 was $45.4M total but only
  $89k domestic — 99.8% of it was re-exported Canadian potash, not a US export.
  This also matches GATS, whose censusExports series is domestic-only (GATS keeps
  re-exports in a separate endpoint). Total exports remain recoverable as
  exports + re_exports.

Value basis
  exports / re_exports  ALL_VAL_MO is FAS (free alongside ship): value at the US
                        port of export, excluding post-port freight and insurance.
                        There is no CIF concept on the export side.
  imports               GEN_VAL_MO is the general-imports customs value — all
                        physical arrivals, including goods entering bonded
                        warehouses and foreign trade zones.
                        CON_VAL_MO is the imports-for-consumption customs value,
                        which is the right series for apparent-consumption work.
                        GEN_CIF_MO is the CIF value: TOTAL landed value, i.e.
                        customs value plus freight and insurance to the first US
                        port. So cif_value_usd >= value_usd, and the freight and
                        insurance wedge is the difference between them.

                        CAUTION: GATS uses the OPPOSITE convention — its cifValue
                        field is the freight/insurance INCREMENT, not the total.
                        Do not cross-check the two without adjusting for this.

Output
  datasets/US_GATS_TRADE_MONTHLY.csv           HS10 x country x month detail
  datasets/US_GATS_TRADE_MONTHLY_BY_GROUP.csv  product group x country x month

Units
  value_usd / consumption_value_usd : nominal USD (consumption value = imports only)
  cif_value_usd                     : nominal USD, imports only (NaN otherwise)
  quantity                          : as reported by Census, in quantity_unit
  quantity_unit                     : "T" (metric tons), "KG", "NO" (head/number), ...
  quantity_mt                       : quantity normalised to metric tons
                                      (T as-is, KG/1000, NaN for anything else)
  volume_heads                      : sum of quantity where unit == "NO" (live cattle)

Rows that are zero on value and quantity alike are dropped — Census reports a
structural zero for every country x month a code has ever been traded under.

Timing & revisions
  Census publishes a reference month roughly 5 weeks after it ends, tracking the
  FT-900 release. Every June, the annual revision rewrites the whole prior year.
  Because each run re-pulls the entire window and overwrites both CSVs, revisions
  are absorbed automatically — there is no incremental state to reconcile.

Auth
  USDA_GATS_API_KEY (fallback USDA_API_KEY) — free key at https://api.data.gov/signup/
  US_CENSUS_API_KEY                          — free key at https://api.census.gov/data/key_signup.html
  Both read from the repo-root .env via python-dotenv.

Config
  GATS_TRADE_START   first month to pull, "YYYY-MM" (default "2020-01").
                     End month is always the current month; Census data lags ~2
                     months so the tail simply returns no rows.

Standalone
  python extractors/us_gats_trade_monthly.py
  python extractors/us_gats_trade_monthly.py --smoke   # 1 HS prefix/group from 2024-01
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from import_utils import save_dataset  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from offline_io import track_run, record_series  # noqa: E402

OFFLINE_ENABLED = True

try:
    from dotenv import load_dotenv
    load_dotenv(Path(__file__).resolve().parent.parent / ".env")
except ImportError:
    pass

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)


GATS_BASE_URL = "https://api.fas.usda.gov/api/gats"
CENSUS_IMPORTS_URL = "https://api.census.gov/data/timeseries/intltrade/imports/hs"
CENSUS_EXPORTS_URL = "https://api.census.gov/data/timeseries/intltrade/exports/hs"

OUTPUT_DETAIL = "US_GATS_TRADE_MONTHLY.csv"
OUTPUT_BY_GROUP = "US_GATS_TRADE_MONTHLY_BY_GROUP.csv"
SERIES_ID = "US_GATS_TRADE_MONTHLY"

CACHE_DIR = Path(__file__).resolve().parent.parent / "cache"
GATS_CACHE_FILE = CACHE_DIR / "gats_reference.json"
GATS_CACHE_TTL_SECONDS = 7 * 24 * 3600

DEFAULT_START = "2020-01"
MAX_WORKERS = 12

# Prefixes are mutually exclusive across groups (0206 and 1602 are split at the
# 6-digit level between beef, pork and poultry), so each HS10 lands in exactly one
# group and the matching order below does not matter.
PRODUCT_GROUPS: Dict[str, List[str]] = {
    "soy":         ["1201", "2304", "1507"],
    "corn":        ["1005", "230330"],
    "poultry":     ["0207", "160231", "160232", "160239"],
    "beef":        ["0201", "0202",
                    "020610", "020621", "020622", "020629",
                    "021020", "160250"],
    "cattle":      ["0102"],
    "pork":        ["0203",
                    "020630", "020641", "020649", "020910",
                    "021011", "021012", "021019",
                    "160241", "160242", "160249"],
    "fertilizers": ["2814", "3101", "3102", "3103", "3104", "3105"],
}

# Census returns partner aggregates (world total, continents, trade blocs) mixed
# in with real countries. Genuine country codes are 4 digits starting 1-7.
COUNTRY_CODE_RE = re.compile(r"^[1-7][0-9]{3}$")

# Minimum coverage required before overwriting the published CSVs.
MIN_MONTHS = 48
MIN_GROUPS = 5

_thread_local = threading.local()


def _get_session() -> requests.Session:
    """Thread-local session so each worker gets its own connection pool."""
    if not hasattr(_thread_local, "session"):
        session = requests.Session()
        retry = Retry(
            total=4,
            backoff_factor=1,
            status_forcelist=[429, 500, 502, 503, 504],
        )
        adapter = HTTPAdapter(max_retries=retry, pool_connections=25, pool_maxsize=25)
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        _thread_local.session = session
    return _thread_local.session


# --------------------------------------------------------------------------- #
# Keys & window
# --------------------------------------------------------------------------- #

def _require_gats_key() -> str:
    for var in ("USDA_GATS_API_KEY", "USDA_API_KEY"):
        val = os.getenv(var)
        if val:
            return val
    raise SystemExit(
        "No USDA GATS API key found. Set USDA_GATS_API_KEY (or USDA_API_KEY) in .env.\n"
        "The key is needed to enumerate the HS10 commodity codes for each product "
        "group. Register a free api.data.gov key at https://api.data.gov/signup/."
    )


def _require_census_key() -> str:
    val = os.getenv("US_CENSUS_API_KEY")
    if not val:
        raise SystemExit(
            "US_CENSUS_API_KEY is not set in .env — it is required to pull the "
            "bilateral monthly trade panel.\n"
            "Request a free key at https://api.census.gov/data/key_signup.html."
        )
    return val


def _resolve_window(start: Optional[str] = None) -> Tuple[str, str]:
    """Return (start, end) as 'YYYY-MM'. End is always the current month."""
    start = start or os.getenv("GATS_TRADE_START", DEFAULT_START)
    if not re.match(r"^\d{4}-\d{2}$", start):
        raise SystemExit(f"GATS_TRADE_START must look like 'YYYY-MM', got {start!r}")
    now = datetime.now(timezone.utc)
    end = f"{now.year}-{now.month:02d}"
    if start > end:
        raise SystemExit(f"Start month {start} is after the current month {end}")
    return start, end


# --------------------------------------------------------------------------- #
# GATS reference tables
# --------------------------------------------------------------------------- #

def _read_gats_cache() -> Optional[Dict[str, Any]]:
    if not GATS_CACHE_FILE.exists():
        return None
    try:
        payload = json.loads(GATS_CACHE_FILE.read_text())
    except (OSError, ValueError) as exc:
        logger.warning("Could not read GATS cache %s: %s", GATS_CACHE_FILE, exc)
        return None
    if not payload.get("commodities"):
        return None
    return payload


def _gats_cache_is_fresh(payload: Dict[str, Any]) -> bool:
    fetched_at = payload.get("fetched_at", 0)
    try:
        return (time.time() - float(fetched_at)) < GATS_CACHE_TTL_SECONDS
    except (TypeError, ValueError):
        return False


def fetch_gats_reference(api_key: str, force_refresh: bool = False) -> Dict[str, Any]:
    """Fetch /commodities and /unitsOfMeasure, with a 7-day on-disk cache.

    GATS is rate limited to 1,000 requests/hour, so reruns should not re-pull
    these ~25k-row tables. On any request failure we fall back to a stale cache
    rather than aborting the run.
    """
    cached = _read_gats_cache()
    if cached and not force_refresh and _gats_cache_is_fresh(cached):
        logger.info("Using cached GATS reference tables (%d commodities)",
                    len(cached["commodities"]))
        return cached

    session = requests.Session()
    session.headers.update({
        "X-Api-Key": api_key,
        "Accept": "application/json",
        "User-Agent": "data-extratos/us_gats_trade_monthly",
    })

    payload: Dict[str, Any] = {"fetched_at": time.time()}
    for key, path in (("commodities", "/commodities"), ("unitsOfMeasure", "/unitsOfMeasure")):
        try:
            resp = session.get(f"{GATS_BASE_URL}{path}", timeout=120)
            resp.raise_for_status()
            payload[key] = resp.json()
            logger.info("GATS %s: %d rows", path, len(payload[key]))
        except (requests.RequestException, ValueError) as exc:
            if cached:
                logger.warning("GATS %s failed (%s) — falling back to cached copy", path, exc)
                return cached
            raise SystemExit(
                f"Failed to fetch GATS {path}: {exc}\n"
                "Check USDA_GATS_API_KEY in .env (https://api.data.gov/signup/)."
            )

    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    try:
        GATS_CACHE_FILE.write_text(json.dumps(payload))
    except OSError as exc:
        logger.warning("Could not write GATS cache: %s", exc)
    return payload


def _group_for_code(hs10: str) -> Optional[str]:
    for group, prefixes in PRODUCT_GROUPS.items():
        if any(hs10.startswith(p) for p in prefixes):
            return group
    return None


def build_code_catalog(commodities: List[Dict[str, Any]], start: str) -> pd.DataFrame:
    """Map every in-scope HS10 code to a product group and a USDA commodity name.

    GATS lists a code once per direction, so a code carries different short names
    for imports and exports; we keep one name per (code, productType) and resolve
    the preferred one at query time.
    """
    window_start = start.replace("-", "")  # "2020-01" -> "202001"
    by_code: Dict[str, Dict[str, str]] = {}

    for row in commodities:
        raw = row.get("hS10Code")
        if not raw:
            continue
        code = str(raw).strip()
        if len(code) != 10 or not code.isdigit():
            continue
        # "endDtate" is a real (misspelt) field name in the GATS response.
        end_date = row.get("endDtate")
        if end_date and str(end_date).strip() < window_start:
            continue
        group = _group_for_code(code)
        if group is None:
            continue
        name = (row.get("commodityName") or "").strip()
        if not name:
            continue
        product_type = (row.get("productType") or "").strip().upper()
        by_code.setdefault(code, {})
        by_code[code].setdefault("group", group)
        by_code[code].setdefault(product_type or "?", name)
        # Latest startDate across the code's rows — used to prefer codes that are
        # actually current (HS headings get resplit, leaving dead legacy codes).
        start_date = str(row.get("startDate") or "").strip()
        if start_date > by_code[code].get("start_date", ""):
            by_code[code]["start_date"] = start_date

    skip_keys = {"group", "start_date"}
    rows = []
    for code, info in by_code.items():
        rows.append({
            "hs10_code": code,
            "product_group": info["group"],
            "start_date": info.get("start_date", ""),
            "name_import": info.get("M") or info.get("B") or info.get("T"),
            "name_export": info.get("X") or info.get("B") or info.get("T"),
            "name_any": next(
                (v for k, v in info.items() if k not in skip_keys and v), ""
            ),
        })
    df = pd.DataFrame(rows).sort_values(["product_group", "hs10_code"]).reset_index(drop=True)
    return df


def commodity_name(catalog_row: Dict[str, Any], flow: str) -> str:
    preferred = catalog_row.get("name_import" if flow == "imports" else "name_export")
    return preferred or catalog_row.get("name_any") or ""


# --------------------------------------------------------------------------- #
# Census data pulls
# --------------------------------------------------------------------------- #

IMPORT_FIELDS = (
    "I_COMMODITY,GEN_VAL_MO,CON_VAL_MO,GEN_CIF_MO,GEN_QY1_MO,UNIT_QY1,CTY_CODE,CTY_NAME"
)
# DF splits exports into domestic vs foreign (re-exports); without it the API
# returns a single combined total row per country-month.
EXPORT_FIELDS = "E_COMMODITY,ALL_VAL_MO,QTY_1_MO,UNIT_QY1,DF,CTY_CODE,CTY_NAME"

# DF code -> flow label. "-" is the domestic+foreign total and is dropped so the
# two components are never double counted with their own sum.
DF_TO_FLOW = {"1": "exports", "2": "re_exports"}


def fetch_census_panel(commodity: str, flow: str, start: str, end: str, key: str) -> pd.DataFrame:
    """Pull the full monthly panel for one commodity predicate and one flow.

    `commodity` is either a literal HS10 code or an HS prefix with a trailing
    "*" (e.g. "0203*"), which Census expands to every HS10 beneath it. A single
    request covers the whole date range and every partner country. Predicates
    with no trade in the window come back empty (200 with a blank body, 204, or
    occasionally 400) — all of which mean "skip", never "fail".
    """
    if flow == "imports":
        url, fields, comm_param = CENSUS_IMPORTS_URL, IMPORT_FIELDS, "I_COMMODITY"
    else:
        url, fields, comm_param = CENSUS_EXPORTS_URL, EXPORT_FIELDS, "E_COMMODITY"

    params = {
        "get": fields,
        comm_param: commodity,
        "COMM_LVL": "HS10",
        "time": f"from {start} to {end}",
        "key": key,
    }

    session = _get_session()
    try:
        resp = session.get(url, params=params, timeout=180)
    except requests.RequestException as exc:
        logger.warning("Census request failed for %s %s: %s", flow, commodity, exc)
        return pd.DataFrame()

    if resp.status_code in (204, 400, 404):
        logger.debug("No %s data for %s (HTTP %d)", flow, commodity, resp.status_code)
        return pd.DataFrame()
    if resp.status_code != 200:
        logger.warning("Census HTTP %d for %s %s: %s",
                       resp.status_code, flow, commodity, resp.text[:150])
        return pd.DataFrame()
    if not resp.content or len(resp.content) < 5:
        logger.debug("Empty %s payload for %s", flow, commodity)
        return pd.DataFrame()

    try:
        data = resp.json()
    except ValueError:
        logger.debug("Non-JSON %s payload for %s", flow, commodity)
        return pd.DataFrame()

    if not isinstance(data, list) or len(data) < 2:
        return pd.DataFrame()

    df = pd.DataFrame(data[1:], columns=data[0])
    # The commodity column is echoed back as a query parameter, so it appears twice.
    df = df.loc[:, ~df.columns.duplicated()]
    df["flow"] = flow
    # With a "*" predicate one response carries many codes, so the code has to
    # come from the row rather than from the request.
    df["hs10_code"] = df[comm_param].astype(str).str.strip()
    df = df[df["hs10_code"].str.fullmatch(r"\d{10}")].copy()
    return df


def _split_domestic_and_reexports(df: pd.DataFrame) -> pd.DataFrame:
    """Turn the DF column into the flow label, dropping the combined total rows.

    DF "1" is domestic (US-origin) export, "2" is a foreign export — a re-export
    of goods that merely passed through the US. "-" is the sum of the two and is
    discarded so a later groupby cannot double count.
    """
    if "DF" not in df.columns:
        logger.warning("Exports response has no DF column — treating rows as total exports")
        return df

    df = df.copy()
    df["DF"] = df["DF"].astype(str).str.strip()
    split = df[df["DF"].isin(DF_TO_FLOW)]

    if split.empty:
        # Never silently drop a whole panel: if Census only returned totals for
        # this code, keep them labelled "exports" and make the mixing visible.
        logger.warning(
            "Exports panel has no DF=1/2 rows (DF values: %s) — keeping %d total "
            "rows as domestic exports; these may include re-exports",
            sorted(df["DF"].unique()), len(df),
        )
        return df.drop(columns=["DF"])

    split = split.copy()
    split["flow"] = split["DF"].map(DF_TO_FLOW)
    return split.drop(columns=["DF"])


def normalise_panel(df: pd.DataFrame, flow: str) -> pd.DataFrame:
    """Rename Census columns to the shared schema and drop partner aggregates."""
    if df.empty:
        return df

    if flow == "imports":
        rename = {
            "GEN_VAL_MO": "value_usd",
            "CON_VAL_MO": "consumption_value_usd",
            "GEN_CIF_MO": "cif_value_usd",
            "GEN_QY1_MO": "quantity",
        }
    else:
        rename = {
            "ALL_VAL_MO": "value_usd",
            "QTY_1_MO": "quantity",
        }
    rename.update({"UNIT_QY1": "quantity_unit", "CTY_CODE": "country_code", "CTY_NAME": "country_name"})
    df = df.rename(columns=rename)

    for col in ("consumption_value_usd", "cif_value_usd"):
        if col not in df.columns:
            df[col] = pd.NA

    if flow == "exports":
        df = _split_domestic_and_reexports(df)
        if df.empty:
            return df

    df["country_code"] = df["country_code"].astype(str).str.strip()
    df = df[df["country_code"].str.match(COUNTRY_CODE_RE)].copy()
    if df.empty:
        return df

    df["country_name"] = df["country_name"].astype(str).str.strip()
    df["quantity_unit"] = df["quantity_unit"].astype(str).str.strip().str.upper()
    for col in ("value_usd", "consumption_value_usd", "cif_value_usd", "quantity"):
        df[col] = pd.to_numeric(df[col], errors="coerce")

    df["date"] = pd.to_datetime(df["time"] + "-01", errors="coerce")
    df = df.dropna(subset=["date"])
    df["year"] = df["date"].dt.year
    df["month"] = df["date"].dt.month

    df["quantity_mt"] = pd.NA
    df.loc[df["quantity_unit"] == "T", "quantity_mt"] = df["quantity"]
    df.loc[df["quantity_unit"] == "KG", "quantity_mt"] = df["quantity"] / 1000.0
    df["quantity_mt"] = pd.to_numeric(df["quantity_mt"], errors="coerce")

    # Census emits a structural zero row for every country x month a code has ever
    # been traded under, even when nothing moved. These carry no information and
    # would roughly double the file, so drop rows that are zero on every measure.
    measures = df[["value_usd", "consumption_value_usd", "cif_value_usd", "quantity"]].fillna(0)
    df = df[measures.abs().sum(axis=1) > 0].copy()

    return df


def _prefix_tasks() -> List[Tuple[str, str]]:
    """(HS prefix, product group) for every prefix in PRODUCT_GROUPS."""
    return [(prefix, group)
            for group, prefixes in PRODUCT_GROUPS.items()
            for prefix in prefixes]


def fetch_all(catalog: pd.DataFrame, start: str, end: str, census_key: str,
              prefixes: Optional[List[Tuple[str, str]]] = None) -> pd.DataFrame:
    """Fan out one request per (HS prefix, flow) and assemble the detail panel.

    Census accepts a trailing "*" on the commodity predicate, so "0203*" with
    COMM_LVL=HS10 returns every HS10 code beneath that heading in one response.
    Asking for the ~430 catalog codes one at a time cost ~5s each even for the
    many codes retired by an HS resplit, which answer 204 with an empty body:
    864 requests over 12 workers ran right up against the workflow's wall clock
    and got slower every month as the window grew. The prefix form covers the
    same codes (verified identical row-for-row) in 70 requests.

    The catalog still supplies the USDA commodity names; codes Census returns
    that GATS does not list simply carry an empty name rather than being dropped.
    """
    catalog_by_code = catalog.set_index("hs10_code").to_dict("index")
    prefixes = prefixes if prefixes is not None else _prefix_tasks()
    group_by_prefix = dict(prefixes)
    tasks = [(prefix, flow) for prefix, _ in prefixes for flow in ("imports", "exports")]
    logger.info("Requesting %d Census panels (%d HS prefixes x 2 flows), %s to %s",
                len(tasks), len(prefixes), start, end)

    frames: List[pd.DataFrame] = []
    empty_prefixes: List[Tuple[str, str]] = []

    def worker(task: Tuple[str, str]) -> Tuple[str, str, pd.DataFrame]:
        prefix, flow = task
        raw = fetch_census_panel(f"{prefix}*", flow, start, end, census_key)
        return prefix, flow, normalise_panel(raw, flow)

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = [pool.submit(worker, t) for t in tasks]
        done = 0
        for future in as_completed(futures):
            done += 1
            try:
                prefix, flow, df = future.result()
            except Exception as exc:
                logger.warning("Worker failed: %s", exc)
                continue
            if df.empty:
                empty_prefixes.append((prefix, flow))
            else:
                df["product_group"] = group_by_prefix[prefix]
                df["gats_commodity_name"] = [
                    commodity_name(catalog_by_code.get(code, {}), flow)
                    for code in df["hs10_code"]
                ]
                frames.append(df)
            if done % 10 == 0:
                logger.info("  %d/%d panels fetched", done, len(futures))

    if empty_prefixes:
        logger.info("%d of %d (prefix, flow) pairs returned no data in the window",
                    len(empty_prefixes), len(tasks))

    if not frames:
        raise SystemExit("Census returned no rows for any HS10 code — nothing to write.")

    detail = pd.concat(frames, ignore_index=True)
    unnamed = sorted(detail.loc[detail["gats_commodity_name"] == "", "hs10_code"].unique())
    if unnamed:
        logger.info("%d HS10 codes traded but absent from the GATS dictionary: %s",
                    len(unnamed), ", ".join(unnamed[:20]))
    detail["hs6_code"] = detail["hs10_code"].str[:6]
    detail["hs4_code"] = detail["hs10_code"].str[:4]

    columns = [
        "date", "year", "month", "flow", "product_group",
        "hs10_code", "hs6_code", "hs4_code", "gats_commodity_name",
        "country_code", "country_name",
        "value_usd", "consumption_value_usd", "cif_value_usd",
        "quantity", "quantity_unit", "quantity_mt",
    ]
    detail = detail[columns].sort_values(
        ["date", "flow", "product_group", "hs10_code", "country_code"], kind="stable"
    ).reset_index(drop=True)
    detail["date"] = detail["date"].dt.date
    return detail


def aggregate_by_group(detail: pd.DataFrame) -> pd.DataFrame:
    """Roll HS10 detail up to (month, flow, product group, partner country)."""
    df = detail.copy()
    df["volume_heads"] = df["quantity"].where(df["quantity_unit"] == "NO")
    grouped = (
        df.groupby(["date", "flow", "product_group", "country_code", "country_name"],
                   dropna=False, as_index=False)
        .agg(
            value_usd=("value_usd", "sum"),
            # min_count keeps groups with nothing to sum as NaN rather than a
            # zero that reads like a real measurement (live cattle have no
            # tonnage, meat has no head count).
            volume_mt=("quantity_mt", lambda s: s.sum(min_count=1)),
            volume_heads=("volume_heads", lambda s: s.sum(min_count=1)),
        )
        .sort_values(["date", "flow", "product_group", "country_code"], kind="stable")
        .reset_index(drop=True)
    )
    return grouped


# --------------------------------------------------------------------------- #
# Offline
# --------------------------------------------------------------------------- #

def push_to_offline(grouped: pd.DataFrame, stats: dict) -> None:
    """Compatibility conversion the aggregated level only — HS10 detail would be millions of rows."""
    try:
        base = grouped.copy()
        base["date"] = pd.to_datetime(base["date"]).dt.date

        def dims(row, metric):
            return {
                "flow": str(row["flow"]),
                "group": str(row["product_group"]),
                "country_code": str(row["country_code"]),
                "country": str(row["country_name"]),
                "metric": metric,
            }

        parts = []
        for column, metric in (
            ("value_usd", "value_usd"),
            ("volume_mt", "volume_mt"),
            ("volume_heads", "volume_heads"),
        ):
            part = base[["date", "flow", "product_group", "country_code",
                         "country_name", column]].copy()
            part["value"] = pd.to_numeric(part[column], errors="coerce")
            part["dims"] = part.apply(lambda r, m=metric: dims(r, m), axis=1)
            parts.append(part[["date", "value", "dims"]])

        long = pd.concat(parts, ignore_index=True).dropna(subset=["value"])
        long = long[long["value"] != 0]
        if long.empty:
            return
        result = record_series(long, series_id=SERIES_ID, run_id=stats["run_id"])
        stats["rows_written"] += result.rows_written
        stats["rows_added"] += result.rows_added
        stats["rows_revised"] += result.rows_revised
    except Exception as exc:
        logger.warning("Offline compatibility hook failed for %s (non-fatal): %s", SERIES_ID, exc)


# --------------------------------------------------------------------------- #
# Entry point
# --------------------------------------------------------------------------- #

def _check_coverage(detail: pd.DataFrame) -> None:
    months = detail["date"].nunique()
    groups = detail["product_group"].nunique()
    if months < MIN_MONTHS or groups < MIN_GROUPS:
        raise SystemExit(
            f"Coverage check failed: {months} distinct months (need >= {MIN_MONTHS}) "
            f"and {groups} product groups (need >= {MIN_GROUPS}). "
            "Refusing to overwrite the published CSVs with a truncated extract — "
            "this usually means the Census API was throttling or the date window "
            "was misconfigured."
        )


def run(smoke: bool = False) -> pd.DataFrame:
    with track_run("us_gats_trade_monthly") as stats:
        gats_key = _require_gats_key()
        census_key = _require_census_key()
        start, end = _resolve_window("2024-01" if smoke else None)

        reference = fetch_gats_reference(gats_key)
        catalog = build_code_catalog(reference["commodities"], start)
        if catalog.empty:
            raise SystemExit("No HS10 codes matched the configured product groups.")
        logger.info("Catalog: %d HS10 codes across %d product groups",
                    len(catalog), catalog["product_group"].nunique())

        prefixes = _prefix_tasks()
        if smoke:
            # One HS prefix per product group is enough to exercise both flows.
            seen: Dict[str, int] = {}
            trimmed = []
            for prefix, group in prefixes:
                if seen.get(group, 0) >= 1:
                    continue
                seen[group] = seen.get(group, 0) + 1
                trimmed.append((prefix, group))
            prefixes = trimmed
            logger.info("SMOKE MODE: limited to %d HS prefixes, window %s..%s",
                        len(prefixes), start, end)

        t0 = time.time()
        detail = fetch_all(catalog, start, end, census_key, prefixes=prefixes)
        logger.info("Fetched %d detail rows in %.1f min", len(detail), (time.time() - t0) / 60)

        grouped = aggregate_by_group(detail)

        if not smoke:
            _check_coverage(detail)

        suffix = "_SMOKE" if smoke else ""
        detail_path = save_dataset(detail, OUTPUT_DETAIL.replace(".csv", f"{suffix}.csv"), index=False)
        group_path = save_dataset(grouped, OUTPUT_BY_GROUP.replace(".csv", f"{suffix}.csv"), index=False)
        logger.info("Wrote %d detail rows -> %s", len(detail), detail_path)
        logger.info("Wrote %d aggregated rows -> %s", len(grouped), group_path)

        if not smoke:
            push_to_offline(grouped, stats)

        return detail


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--smoke",
        action="store_true",
        help="Limited run: 1 HS prefix per group from 2024-01, no coverage check, no Offline write.",
    )
    args = parser.parse_args()
    run(smoke=args.smoke)
