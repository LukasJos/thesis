# Metodika analýzy

Tento dokument popisuje základní metodické principy zpracování a vyhodnocení dat z predikčních trhů.

## 1. Kanonické mapování trhů

Trhy napříč platformami (Polymarket, Kalshi) se liší nejen formátem identifikátorů a krokem ceny (`tick_size`), ale také přesnými rezolučními pravidly a strukturou poplatků. Každý sledovaný instrument je proto definován v `config/canonical_markets.yaml` pod jednotným `canonical_id` (podrobný katalog všech vybraných trhů a jejich rezolučních rozdílů viz [docs/markets.md](markets.md)) včetně:
- odkazu na autoritativní zdroj vypořádání a rezoluční kritérium,
- času expirace v UTC,
- poplatkového modelu (`maker_bps`, `taker_bps`, `settlement_bps`),
- vazby na referenční finanční nebo makroekonomické řady (Dukascopy, FRED).

## 2. Normalizace datových vrstev

- **Bronze:** Surová data v UTC bez destruktivních úprav, ukládaná v komprimovaných Parquet souborech.
- **Silver:** Sjednocená schémata, převod cen na implikované pravděpodobnosti v intervalu $[0, 1]$, výpočet mid-price, bid-ask spreadu a filtrace nekonzistentních kotací.
- **Gold:** Zarovnané časové řady pro párové a eventové analýzy.

## 3. Analytické směry

1. **Cenové rozdíly a realizovatelná arbitráž:** Vyhodnocení rozdílu protistranových kotací po započtení bid-ask spreadu, poplatků a hloubky nejlepší úrovně knihy objednávek.
2. **Lead-lag dynamika:** Křížová korelace, Grangerova kauzalita a informační příspěvek mezi predikčními trhy a referenčními finančními instrumenty.
3. **Detekce změn trendu:** Identifikace strukturálních zlomů v pravděpodobnostních řadách pomocí knihovny `ruptures` kolem makroekonomických událostí.
