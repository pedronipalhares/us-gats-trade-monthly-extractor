# US · GATS trade monthly

Analyze US agricultural trade by product and partner. Retain the commodity-code vintage when comparing long histories.

**Trade and logistics** · Python 3.11 · [Portfolio index](https://github.com/pedronipalhares/br-slaughter-ibge-extractor/tree/portfolio)

> **Download verified** · The live run produced 2 local file(s) and passed the runner’s output checks. This confirms retrieval at test time. It does not establish that every historical period is complete.

## Data and method

**Source** — `api.census.gov`, `api.fas.usda.gov`

1. [us_gats_trade_monthly](extractors/us_gats_trade_monthly.py) → `US_GATS_TRADE_MONTHLY.csv`, `US_GATS_TRADE_MONTHLY_BY_GROUP.csv`.

**Implementation guide** — [`_read_gats_cache()`](extractors/us_gats_trade_monthly.py#L245) · [`fetch_gats_reference()`](extractors/us_gats_trade_monthly.py#L266) · [`build_code_catalog()`](extractors/us_gats_trade_monthly.py#L317) · [`fetch_census_panel()`](extractors/us_gats_trade_monthly.py#L392) · [`fetch_all()`](extractors/us_gats_trade_monthly.py#L547) · [`aggregate_by_group()`](extractors/us_gats_trade_monthly.py#L628) · [`run()`](extractors/us_gats_trade_monthly.py#L709)

## Installation

Use an isolated environment. The commands below use macOS or Linux.

```sh
git clone https://github.com/pedronipalhares/us-gats-trade-monthly-extractor.git
cd us-gats-trade-monthly-extractor
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

## Access and configuration

Use your own authorized account or API key. You can export environment variables directly or create a local file with blank fields.

```sh
cp -n .env.example .env
chmod 600 .env
```

Open `.env` in a text editor. Existing environment variables take precedence. Never share the file, request headers or unredacted tracebacks.

- `USDA_API_KEY` — Alternate provider key where supported by the FAS endpoint.
- `USDA_GATS_API_KEY` — USDA Foreign Agricultural Service access for trade or export sales.
- `US_CENSUS_API_KEY` — US Census data API access.

## Run and verify

```sh
python -m unittest -v
python run.py --check
python run.py
```

The tests load the source modules with outbound connections disabled and check local file writes, empty results, path containment and log redaction. The second command prints the [execution plan](source.json) without downloading data. The final command runs the pipeline.

## Outputs

Look under `datasets/`. The runner checks for populated files and reports how many were written during this run. A prior file can remain available when the source has no update. Check observation dates before using it.

| File or pattern | Fields and units |
| --- | --- |
| `US_GATS_TRADE_MONTHLY.csv` | `date`, `year`, `month`, `flow`, `product_group`, `hs10_code`, `hs6_code`, `hs4_code`, `gats_commodity_name`, `country_code`, `country_name`, `value_usd`, `consumption_value_usd`, `cif_value_usd` and 3 more |
| `US_GATS_TRADE_MONTHLY_BY_GROUP.csv` | `date`, `flow`, `product_group`, `country_code`, `country_name`, `value_usd`, `volume_mt`, `volume_heads` |

## Inspect a result

Run this from the repository root after a successful refresh.

```python
from pathlib import Path

import pandas as pd

files = sorted(Path("datasets").glob("US_GATS_TRADE_MONTHLY.csv"))
if not files:
    raise FileNotFoundError("Check the download summary and available products.")
frame = pd.read_csv(files[0], low_memory=False)
print(files[0].name, frame.shape)
print(frame.columns.tolist())
print(frame.tail(5).to_string(index=False))
```

## Troubleshooting and reproducibility

- **Access error** — Check the provider’s availability and your access rights. For HTTP 429, wait before retrying. Keep certificate verification enabled.
- **Empty or changed output** — Compare the source release with the expected fields above. Review the parser before filling gaps or treating missing values as zero.
- **Revision history** — Archive dated copies outside Git and record the retrieval date and source release. Re-running the same query can revise prior periods.

The repository tracks code and declared reference files. Credentials, local inputs, downloaded data, logs and virtual environments stay out of Git. Review the original provider’s terms before sharing derived data.
