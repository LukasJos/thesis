# Prediction Markets Analytical Platform

Analytická platforma pro sběr, normalizaci a kvantitativní analýzu dat z predikčních trhů (**Polymarket**, **Kalshi**) a referenčních finančních i makroekonomických zdrojů (**Dukascopy**, **FRED**).

## Technologický stack

- **Python 3.12+** spravovaný přes `uv`
- **Datová vrstva:** Polars (`LazyFrame`), Apache Parquet (ZSTD), PostgreSQL 16 + Alembic
- **Orchestrace & sběr:** Asynchronní REST poller (`httpx`) + Dagster (`dagster-postgres`, `dagster-webserver`)
- **API:** FastAPI + Uvicorn
- **Analytika:** `ruptures`, `scipy`, `statsmodels`
- **Kontejnerizace:** Docker Compose (lokální vývoj i 24/7 Linux produkce)

## Struktura projektu

- `config/` – konfigurace kanonického mapování trhů (`canonical_markets.yaml`)
- `deploy/` – `Dockerfile.python`, Compose soubory (`base`, `override`, `prod`), Dagster konfigurace a `backup.sh`
- `docs/` – architektura, nasazení, metodika a záznamy architektonických rozhodnutí (`docs/adr/`)
- `src/pm_platform/` – zdrojový kód (`config`, `storage`, `connectors`, `collector`, `pipeline`, `analytics`, `api`)
- `tests/` – unit a integrační testy (`pytest`)

## Rychlý start

```powershell
uv sync
uv run ruff check .
uv run ruff format --check .
uv run pyright
uv run pytest -q
```

Podrobný popis nasazení v Dockeru viz [docs/deployment.md](docs/deployment.md).
