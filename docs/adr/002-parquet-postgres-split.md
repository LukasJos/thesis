# ADR 002: Rozdělení úložiště mezi Apache Parquet a PostgreSQL

## Kontext

Časové řady kotací a orderbook snapshotů rychle narůstají na miliony řádků vhodných pro sloupcové analytické dotazy v Polars. Současně však platforma potřebuje transakční úložiště pro metadata běhů Dagsteru, evidenci stavů sběru a relační definice kanonických trhů.

## Rozhodnutí

Analytická data (vrstvy Bronze, Silver, Gold a zmražené experimentální snapshoty) ukládáme výhradně do komprimovaných souborů **Apache Parquet (ZSTD)** pomocí atomického zápisu (`*.tmp` → `os.replace()`). **PostgreSQL 16** slouží výhradně pro operační metadata, stav orchestrace a relační konfigurace.

## Důsledky

- **Pozitivní:** Rychlé vektorizované čtení přes `polars.scan_parquet()`, snadná archivace a replikace snapshotů pro reprodukovatelné experimenty a nízká zátěž databázového serveru.
- **Negativní:** Nutnost řešit atomičnost zápisu na úrovni souborového systému a pravidelnou kompakci malých souborů ve vrstvě Bronze.
