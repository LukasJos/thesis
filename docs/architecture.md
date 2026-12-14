# Architektura platformy

Analytická platforma pro predikční trhy sbírá, normalizuje a vyhodnocuje časové řady z predikčních trhů (**Polymarket**, **Kalshi**) a referenčních finančních i makroekonomických zdrojů (**Dukascopy**, **FRED**).

## Přehled vrstev

1. **Sběr dat (`collector` + `connectors`)**
   - Čisté asynchronní REST konektory bez vazby na orchestrační vrstvu.
   - Nepřetržitý asynchronní poller (výchozí interval 30 s) stahuje top-of-book kotace a objemy a periodicky je zapisuje do vrstvy Bronze.
2. **Úložiště (`storage`)**
   - Časové řady jsou ukládány v **Apache Parquet** se ZSTD kompresí v členění Bronze → Silver → Gold a v neměnných experimentálních snapshotech (`data/snapshots/`).
   - Veškeré zápisy probíhají atomicky přes dočasný soubor a `os.replace()`.
   - **PostgreSQL 16** uchovává operační metadata, stav běhů Dagsteru a relační registry trhů.
3. **Orchestrace (`pipeline`)**
   - **Dagster** (webserver + daemon) řídí dávkový ingestion referenčních zdrojů, backfilly, denní compaction malých Parquet souborů ve vrstvě Bronze (`bronze_prediction_compaction`) a transformace Bronze → Silver → Gold.
4. **Analytika a API (`analytics` + `api`)**
   - Transformace a výpočty v **Polars** (`LazyFrame` API), statistické testy a detekce změnových bodů (`ruptures`, `scipy`, `statsmodels`).
   - **FastAPI** poskytuje read-only přístup k analytickým výstupům a healthcheck endpointům.

## Časová konvence

Veškeré časové údaje v databázi, Parquet souborech i konfiguračních definicích jsou uchovávány výhradně v **UTC** (`Datetime("ms", "UTC")` / ISO-8601).
