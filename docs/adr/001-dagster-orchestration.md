# ADR 001: Orchestrace pomocí Dagsteru

## Kontext

Platforma kombinuje průběžný sběr dat, dávkové stahování referenčních makroekonomických řad (FRED, Dukascopy), pravidelnou kompakci malých Parquet souborů a vícestupňové transformace Bronze → Silver → Gold. Potřebujeme orchestrační nástroj s podporou datových aktiv, denních i instrumentových partitií, backfillů a přehledného monitoringu.

## Rozhodnutí

Pro orchestraci dávkových pipeline, backfillů a transformací volíme **Dagster** (Software-Defined Assets) s perzistencí metadat běhů v **PostgreSQL** (`dagster-postgres`). Samotné konektory v `src/pm_platform/connectors/` zůstávají čisté a na Dagsteru nezávislé.

## Důsledky

- **Pozitivní:** Nativní podpora partitií, závislostního grafu aktiv, znovuspouštění selhaných běhů a oddělení UI (`dagster-webserver`) od plánovače (`dagster-daemon`).
- **Negativní:** Vyšší paměťové nároky oproti jednoduchému cronu; v produkčním nasazení je nutné řídit limity paměti obou Dagster služeb.
