# ADR 003: Hybridní architektura 24/7 asynchronního REST sběru

## Kontext

Spouštění samostatného orchestračního běhu každých 15–30 sekund by vytvářelo nepřijatelnou režii v Dagsteru i PostgreSQL a zároveň by hrozilo zahlcením souborového systému tisíci drobných Parquet souborů. Naopak dlouhý dávkový interval by znehodnotil analýzu krátkodobé arbitráže a lead-lag dynamiky.

## Rozhodnutí

Zavádíme hybridní architekturu:
1. Lehký nepřetržitý **asynchronní REST poller** (`pm_platform.collector`) stahuje top-of-book kotace a objemy každých 15–30 sekund pomocí paralelního `httpx`, bufferuje je v paměti a atomicky je zapisuje do vrstvy Bronze zhruba každých 5 minut.
2. **Dagster** zajišťuje následnou denní kompakci Bronze souborů, dávkové stahování referenčních zdrojů a transformace do vrstev Silver a Gold.

## Důsledky

- **Pozitivní:** Minimální režie sběru, respektování rate limitů burz na jednom místě a výrazně menší počet souborů na disku.
- **Negativní:** Při náhlém pádu kolektoru hrozí ztráta posledního neuloženého paměťového bufferu (max. do délky `FLUSH_INTERVAL_SEC`), což je pro potřeby analytické platformy přijatelný kompromis.
