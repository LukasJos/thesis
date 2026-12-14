# Katalog kanonických trhů a referenčních řad

Tento dokument slouží jako podrobná technická a metodická reference všech 16 aktivních kanonických trhů definovaných v [`config/canonical_markets.yaml`](../config/canonical_markets.yaml). Popisuje kritéria jejich výběru, přesné identifikátory na burzách **Polymarket** a **Kalshi**, rozdíly v pravidlech vypořádání (*resolution rules*) a napojení na referenční časové řady z **Dukascopy** a **FRED**.

---

## 1. Účel a kritéria výběru trhů

Cílem platformy není vysokofrekvenční arbitráž ani L2 rekonstrukce knihy objednávek, nýbrž spolehlivý dlouhodobý sběr dat pro studium:
- **cenových rozdílů** a realizovatelnosti meziburzovní arbitráže po započtení spreadu a poplatků,
- **reakcí na makroekonomické a politické události** (*event studies*),
- **lead-lag dynamiky** mezi predikčními trhy a tradičními finančními aktivy,
- **strukturálních změn trendu** v pravděpodobnostních řadách.

### Kritéria výběru (ověřeno ke dni 2026-12-04)

Každý zařazený pár splňuje následující podmínky:
1. **Simultánní existence:** Událost se obchoduje současně na Polymarketu i Kalshi s jasně definovaným protějškem.
2. **Likvidita:** Celkový zobchodovaný objem minimálně **\$50 000** na každé z obou burz a aktivní oboustranný orderbook (*bid* i *ask*).
3. **Časový horizont:** Expirace nejméně **3 měsíce** od zařazení (všechny trhy expirují od března 2027 do listopadu 2028), bez krátkodobých sportovních událostí.
4. **Transparentní rozdíly v rezoluci:** Drobné odchylky v pravidlech vypořádání mezi burzami jsou povoleny a explicitně popsány v poli `resolution.divergence_notes`, aby bylo možné oddělit skutečnou neefektivitu trhu od tzv. *basis risku*.
5. **Vazba na referenční řady:** Každý trh je spárován s relevantním finančním instrumentem (Dukascopy) a/nebo makroekonomickou řadou (FRED).

---

## 2. Souhrnný přehled 16 kanonických trhů

Následující tabulka zachycuje stav trhů (objemy a nejlepší kotace *YES* kontraktu) v době zařazení dne **2026-12-04**:

| `canonical_id` | Kategorie | Expirace (UTC) | Polymarket objem / Bid–Ask | Kalshi ticker | Kalshi objem (OI) / Bid–Ask | Referenční řady | Shoda rezoluce |
|---|---|---|---|---|---|---|---|
| `fed_2027_03_hike_25bps` | `monetary_policy` | `2027-03-17T18:05Z` | \$263k (`0.56 / 0.57`) | `KXFEDDECISION-27MAR-H25` | \$70k (`47k`) / `0.56 / 0.61` | `EURUSD`, `DFEDTARU` | Vysoká (drobný rozdíl v cutoff) |
| `fed_2027_04_hike_25bps` | `monetary_policy` | `2027-04-28T18:05Z` | \$87k (`0.19 / 0.20`) | `KXFEDDECISION-27APR-H25` | \$141k (`121k`) / `0.21 / 0.22` | `EURUSD`, `DFEDTARU` | Vysoká (drobný rozdíl v cutoff) |
| `us_recession_2027` | `macro` | `2027-12-31T23:59Z` | \$53k (`0.34 / 0.35`) | `KXRECSSNBER-27` | \$1.20M (`473k`) / `0.30 / 0.31` | `USA500IDXUSD`, `GDPC1` | **Střední (rozdílné okno HDP/NBER)** |
| `us_pres_2028_party_dem` | `geopolitics_elections` | `2028-11-08T04:59Z` | \$1.68M (`0.65 / 0.66`) | `KXPRESPARTY-2028-D` | \$588k (`326k`) / `0.67 / 0.68` | `USA500IDXUSD`, `DGS10` | Vysoká (média vs. inaugurace) |
| `us_pres_2028_party_rep` | `geopolitics_elections` | `2028-11-08T04:59Z` | \$1.37M (`0.33 / 0.34`) | `KXPRESPARTY-2028-R` | \$452k (`240k`) / `0.33 / 0.34` | `USA500IDXUSD`, `DGS10` | Vysoká (média vs. inaugurace) |
| `us_pres_2028_winner_ossoff` | `geopolitics_elections` | `2028-11-08T04:59Z` | \$7.26M (`0.155 / 0.156`) | `KXPRESPERSON-28-JOSS` | \$7.11M (`3.71M`) / `0.150 / 0.160` | `USA500IDXUSD`, `DGS10` | Vysoká (média vs. inaugurace) |
| `us_pres_2028_winner_rubio` | `geopolitics_elections` | `2028-11-08T04:59Z` | \$14.06M (`0.096 / 0.097`) | `KXPRESPERSON-28-MRUB` | \$6.83M (`3.13M`) / `0.096 / 0.098` | `USA500IDXUSD`, `DGS10` | Vysoká (média vs. inaugurace) |
| `us_pres_2028_winner_vance` | `geopolitics_elections` | `2028-11-08T04:59Z` | \$19.97M (`0.100 / 0.101`) | `KXPRESPERSON-28-JVAN` | \$6.29M (`2.86M`) / `0.096 / 0.097` | `USA500IDXUSD`, `DGS10` | Vysoká (média vs. inaugurace) |
| `us_pres_2028_winner_newsom` | `geopolitics_elections` | `2028-11-08T04:59Z` | \$19.44M (`0.072 / 0.073`) | `KXPRESPERSON-28-GNEWS` | \$5.66M (`3.13M`) / `0.087 / 0.088` | `USA500IDXUSD`, `DGS10` | Vysoká (média vs. inaugurace) |
| `us_dem_nominee_2028_ossoff` | `geopolitics_elections` | `2028-11-08T04:59Z` | \$15.44M (`0.210 / 0.211`) | `KXPRESNOMD-28-JOSS` | \$13.32M (`6.07M`) / `0.210 / 0.220` | `USA500IDXUSD`, `DGS10` | **Střední (pravidlo odstoupení)** |
| `us_dem_nominee_2028_newsom` | `geopolitics_elections` | `2028-11-08T04:59Z` | \$29.29M (`0.087 / 0.088`) | `KXPRESNOMD-28-GN` | \$13.47M (`6.27M`) / `0.110 / 0.120` | `USA500IDXUSD`, `DGS10` | **Střední (pravidlo odstoupení)** |
| `us_rep_nominee_2028_rubio` | `geopolitics_elections` | `2028-11-08T04:59Z` | \$12.48M (`0.212 / 0.213`) | `KXPRESNOMR-28-MR` | \$8.03M (`3.75M`) / `0.190 / 0.200` | `USA500IDXUSD`, `DGS10` | **Střední (pravidlo odstoupení)** |
| `us_rep_nominee_2028_vance` | `geopolitics_elections` | `2028-11-08T04:59Z` | \$17.75M (`0.318 / 0.319`) | `KXPRESNOMR-28-JDV` | \$7.73M (`3.70M`) / `0.310 / 0.320` | `USA500IDXUSD`, `DGS10` | **Střední (pravidlo odstoupení)** |
| `fr_pres_2027_le_pen` | `geopolitics_elections` | `2027-05-31T14:00Z` | \$7.03M (`0.476 / 0.477`) | `KXFRENCHPRES-27-MLEP` | \$802k (`537k`) / `0.480 / 0.490` | `EURUSD` | Vysoká (datum 1. vs. 2. kola) |
| `fr_pres_2027_lisnard` | `geopolitics_elections` | `2027-05-31T14:00Z` | \$10.16M (`0.256 / 0.258`) | `KXFRENCHPRES-27-DLIS` | \$648k (`385k`) / `0.280 / 0.290` | `EURUSD` | Vysoká (datum 1. vs. 2. kola) |
| `fr_pres_2027_melenchon` | `geopolitics_elections` | `2027-05-31T14:00Z` | \$4.87M (`0.140 / 0.150`) | `KXFRENCHPRES-27-JMEL` | \$421k (`334k`) / `0.110 / 0.120` | `EURUSD` | Vysoká (datum 1. vs. 2. kola) |

---

## 3. Podrobný katalog trhů podle kategorií

### 3.1 Měnová politika (`monetary_policy`)

#### `fed_2027_03_hike_25bps` — Zvýšení sazeb Fedu o 25 bps na březnovém zasedání 2027
- **Autoritativní zdroj:** Oficiální prohlášení FOMC Federálního rezervního systému (`federalreserve.gov`).
- **Polymarket:** `condition_id` `0xb1a8312921fde446e0a20c3c0a4f84add9b481e9ea720a638205fe3ebc94f581`, `tick_size = 0.01`, objem \$263 122.
- **Kalshi:** `KXFEDDECISION-27MAR` / `KXFEDDECISION-27MAR-H25`, `tick_size = 0.01`, objem \$69 708, open interest 46 665.
- **Analýza rezoluce a odchylek:** Obě burzy sledují změnu horní hranice cílového pásma federálních fondů (*upper bound*) o přesně +25 bps oproti úrovni před březnovým zasedáním (zvýšení o 50+ bps vyhodnotí kontrakt `+25 bps` jako `No`). Kalshi uzavírá bezprostředně po oznámení FOMC dne `2027-03-17T18:05:00Z` a v případě zrušení zasedání vypořádává jako `Fed maintains rate` (`No` pro hike). Polymarket má technický `endDate` `2027-03-18T03:59:00Z`.
- **Referenční řady:** `EURUSD` (Dukascopy, tick) pro okamžitou FX reakci na úrokový diferenciál USD/EUR a `DFEDTARU` (FRED, denní) pro historický stav horní hranice sazby.

#### `fed_2027_04_hike_25bps` — Zvýšení sazeb Fedu o 25 bps na dubnovém zasedání 2027
- **Autoritativní zdroj:** Oficiální prohlášení FOMC.
- **Polymarket:** `condition_id` `0x69032c7492764e828a8ed90122aacb1a768ff155811e1c34a056e07d4a58dbcd`, `tick_size = 0.01`, objem \$87 046.
- **Kalshi:** `KXFEDDECISION-27APR` / `KXFEDDECISION-27APR-H25`, `tick_size = 0.01`, objem \$141 210, open interest 120 710.
- **Analýza rezoluce a odchylek:** Stejná logika jako u březnového zasedání. Kalshi expiruje `2027-04-28T18:05:00Z` ihned po prohlášení FOMC a při zrušení schůzky vyhodnocuje `No`, zatímco Polymarket uvádí `endDate` `2027-04-28T23:59:00Z`.
- **Referenční řady:** `EURUSD` (Dukascopy, tick) a `DFEDTARU` (FRED, denní).

---

### 3.2 Makroekonomika (`macro`)

#### `us_recession_2027` — Recese v USA do konce roku 2027
- **Autoritativní zdroj:** Bureau of Economic Analysis (BEA) a National Bureau of Economic Research (NBER).
- **Polymarket:** `condition_id` `0x3407f91ec33975dff75a9ef4054d40d1bf73a64fbb09a4b40026639f46f8a577`, `tick_size = 0.01`, objem \$53 242.
- **Kalshi:** `KXRECSSNBER-27` / `KXRECSSNBER-27`, `tick_size = 0.01`, objem \$1 204 697, open interest 473 169.
- **Analýza rezoluce a odchylek (klíčový příklad *basis risku*):**
  - **Polymarket** vyhodnotí `Yes`, pokud nastanou dvě po sobě jdoucí čtvrtletí záporného anualizovaného růstu reálného HDP kdykoli mezi **Q2 2025 a Q4 2027**, **nebo** pokud NBER veřejně vyhlásí recesi před `2027-12-31`.
  - **Kalshi** (`KXRECSSNBER-27`) kontroluje dvě po sobě jdoucí záporná čtvrtletí reálného HDP podle **Advance Estimate** BEA v okně **Q4 2026 až Q4 2027** (uzávěrka `2028-01-31T13:25:00Z` po zveřejnění prvního odhadu za Q4 2027).
  - Tato širší definice na Polymarketu (včetně samostatné větve pro prohlášení NBER a delšího historického okna) vysvětluje pozorovaný ~4centový cenový rozdíl v době výběru (`0.34–0.35` na Polymarketu oproti `0.30–0.31` na Kalshi). Pro analýzu cenových rozdílů jde o modelový případ, kdy hrubý spread nelze interpretovat jako čistou arbitráž bez zohlednění rozdílné definice události.
- **Referenční řady:** `USA500IDXUSD` (Dukascopy, tick — akciový index S&P 500 jako předstihový indikátor rizika recese) a `GDPC1` (FRED, čtvrtletní reálné HDP).

---

### 3.3 Prezidentské volby v USA 2028 (`geopolitics_elections`)

Tento blok tvoří 10 vysoce likvidních trhů rozdělených do tří skupin: vítězná strana, celkový vítěz voleb a stranické nominace. Všechny sdílejí referenční řady `USA500IDXUSD` (Dukascopy, tick) a `DGS10` (FRED, denní výnos 10letého amerického státního dluhopisu reagující na fiskální a politická očekávání).

#### A) Vítězná strana prezidentských voleb 2028
- **`us_pres_2028_party_dem`** — Polymarket `0xb106a3c9...` (\$1.68M, `tick_size = 0.01`) ↔ Kalshi `KXPRESPARTY-2028-D` (\$588k, OI 326k).
- **`us_pres_2028_party_rep`** — Polymarket `0x0a994792...` (\$1.37M, `tick_size = 0.01`) ↔ Kalshi `KXPRESPARTY-2028-R` (\$452k, OI 240k).
- **Odchylky v rezoluci:** Polymarket vypořádává na základě shody tří médií (Associated Press, Fox News, NBC) bezprostředně po volební noci (`2028-11-08T04:59:00Z`). Kalshi primárně definuje vypořádání podle inaugurace dne 20. 1. 2029, ale umožňuje zrychlené vypořádání na základě mediálního konsenzu.

#### B) Celkový vítěz prezidentských voleb 2028
- **`us_pres_2028_winner_ossoff`** (Jon Ossoff) — Polymarket `0x61600d48...` (\$7.26M, `tick_size = 0.001`) ↔ Kalshi `KXPRESPERSON-28-JOSS` (\$7.11M).
- **`us_pres_2028_winner_rubio`** (Marco Rubio) — Polymarket `0x2053d851...` (\$14.06M, `tick_size = 0.001`) ↔ Kalshi `KXPRESPERSON-28-MRUB` (\$6.83M).
- **`us_pres_2028_winner_vance`** (JD Vance) — Polymarket `0x7ad403c3...` (\$19.97M, `tick_size = 0.001`) ↔ Kalshi `KXPRESPERSON-28-JVAN` (\$6.29M).
- **`us_pres_2028_winner_newsom`** (Gavin Newsom) — Polymarket `0x4567b275...` (\$19.44M, `tick_size = 0.001`) ↔ Kalshi `KXPRESPERSON-28-GNEWS` (\$5.66M).
- **Odchylky v rezoluci:** Stejné jako u stranických kontraktů (AP/Fox/NBC vs. inaugurace se zrychleným mediálním konsenzem). Polymarket zde navíc nabízí desetinásobně jemnější cenový krok (`0.001` oproti `0.01` na Kalshi), což umožňuje přesně měřit mikrostrukturu cenotvorby a lead-lag vztah při postupných změnách pravděpodobnosti pod 1 cent.

#### C) Stranické nominace (primárky) 2028
- **`us_dem_nominee_2028_ossoff`** (Dem., Jon Ossoff) — Polymarket `0x74dba1ce...` (\$15.44M, `tick_size = 0.001`) ↔ Kalshi `KXPRESNOMD-28-JOSS` (\$13.32M).
- **`us_dem_nominee_2028_newsom`** (Dem., Gavin Newsom) — Polymarket `0x0f49db97...` (\$29.29M, `tick_size = 0.001`) ↔ Kalshi `KXPRESNOMD-28-GN` (\$13.47M).
- **`us_rep_nominee_2028_rubio`** (Rep., Marco Rubio) — Polymarket `0x21ad31a4...` (\$12.48M, `tick_size = 0.001`) ↔ Kalshi `KXPRESNOMR-28-MR` (\$8.03M).
- **`us_rep_nominee_2028_vance`** (Rep., JD Vance) — Polymarket `0x18b1c135...` (\$17.75M, `tick_size = 0.001`) ↔ Kalshi `KXPRESNOMR-28-JDV` (\$7.73M).
- **Zásadní odchylka v rezoluci:** Na Kalshi (`rules_secondary`) se trh okamžitě vyhodnotí jako `No`, pokud kandidát veřejně oznámí ukončení, pozastavení nebo stažení své kampaně před získáním nominace — a to **i v případě, že by do závodu později znovu vstoupil**. Polymarket naproti tomu vyhodnocuje výhradně to, kdo nominaci nakonec získá a přijme na nominačním sjezdu. Tato asymetrie může u okrajových nebo váhajících kandidátů vytvářet trvalou cenovou prémii na Polymarketu.

---

### 3.4 Prezidentské volby ve Francii 2027 (`geopolitics_elections`)

- **`fr_pres_2027_le_pen`** (Marine Le Pen) — Polymarket `0x8126317d...` (\$7.03M, `tick_size = 0.001`) ↔ Kalshi `KXFRENCHPRES-27-MLEP` (\$802k, OI 537k).
- **`fr_pres_2027_lisnard`** (David Lisnard) — Polymarket `0xce610556...` (\$10.16M, `tick_size = 0.001`) ↔ Kalshi `KXFRENCHPRES-27-DLIS` (\$648k, OI 385k).
- **`fr_pres_2027_melenchon`** (Jean-Luc Mélenchon) — Polymarket `0x174ea87d...` (\$4.87M, `tick_size = 0.01`) ↔ Kalshi `KXFRENCHPRES-27-JMEL` (\$421k, OI 334k).
- **Autoritativní zdroj:** Francouzské ministerstvo vnitra (`interieur.gouv.fr`).
- **Analýza rezoluce a odchylek:** Obě burzy vypořádávají podle celkového vítěze příštích francouzských prezidentských voleb (dvoukolový systém; očekáváno v dubnu/květnu 2027). Polymarket má v `endDate` orientační datum 1. kola (`2027-04-19T03:59:00Z`), které se při konání 2. kola posouvá; Kalshi uvádí `expected_expiration_time = 2027-05-31T14:00:00Z` (s technickým `close_time` bufferem až do roku 2028 pro případ odkladu voleb).
- **Referenční řada:** `EURUSD` (Dukascopy, tick) — politické riziko ve Francii a výnosové spready OAT-Bund se bezprostředně propisují do kurzu eura vůči dolaru.

---

## 4. Referenční finanční a makroekonomické řady

Referenční data jsou stahována dávkově prostřednictvím **Dagster** pipeline a ukládána v UTC do vrstev Bronze/Silver:

| Zdroj | Identifikátor | Frekvence / Granularita | Ekonomický význam a využití v analýze |
|---|---|---|---|
| **Dukascopy** | `EURUSD` | Ticková data (`.bi5`, dělitel `100 000`) | Hlavní měnový pár pro studium okamžitého přenosu informací kolem zasedání FOMC a francouzských voleb. |
| **Dukascopy** | `USA500IDXUSD` | Ticková data (`.bi5`, dělitel `1 000`) | CFD na index S&P 500; zachycuje reakci akciového trhu na pravděpodobnost recese a volební očekávání v USA. |
| **FRED** | `DFEDTARU` | Denní (`YYYY-MM-DD`) | Horní hranice cílového pásma sazby Fedu; referenční řada pro vyhodnocení skutečného rozhodnutí FOMC vůči predikčním trhům. |
| **FRED** | `GDPC1` | Čtvrtletní | Reálné HDP USA (řetězené dolary); podkladová makroekonomická řada pro trh `us_recession_2027`. |
| **FRED** | `DGS10` | Denní | Výnos 10letého amerického státního dluhopisu; zachycuje dlouhodobá inflační a fiskální očekávání při změnách volebních preferencí. |

---

## 5. Mikrostruktura, poplatky a metodická doporučení

### 5.1 Krok ceny (`tick_size`) a poplatková struktura
- **Polymarket:** U likvidních politických trhů využívá `tick_size = 0.001` (0,1 centu), u novějších nebo méně likvidních makro trhů `0.01` (1 cent). Standardní obchodování na CLOB má nulové poplatky (`maker_bps = 0`, `taker_bps = 0`).
- **Kalshi:** Používá jednotný `tick_size = 0.01` (`linear_cent`). Zatímco maker příkazy jsou zpravidla bez poplatku (`maker_bps = 0`), taker příkazy podléhají poplatku škálovanému podle $p \cdot (1 - p)$ (v konfiguraci konzervativně modelováno baseline hodnotou `taker_bps = 70`, tj. 0,70 %, `settlement_bps = 0`).
- **Dopad na analýzu:** Při výpočtu realizovatelného arbitrážního rozpětí je nutné porovnávat protistranové kotace (*Polymarket ask* vs. *Kalshi bid* a naopak) po odečtení poplatků. Vzhledem k nulovým poplatkům a jemnějšímu `tick_size` na Polymarketu lze v lead-lag analýze očekávat, že na nové zprávy bude v řadě případů rychleji reagovat Polymarket, zatímco Kalshi může vykazovat zpoždění dané vyšším transakčním nákladem.

### 5.2 Časové zóny a expirace
- Všechny časové údaje v datové vrstvě jsou normalizovány do **UTC** (`pl.Datetime("ms", "UTC")`).
- Původní lokální zóna události (`America/New_York` pro USA, `Europe/Paris` pro Francii) je v YAML uložena pouze jako informační metadata (`settlement_tz`) pro správnou interpretaci makroekonomických a volebních uzávěrek.

### 5.3 Správa konfigurace a validace
- Jakákoli úprava [`config/canonical_markets.yaml`](../config/canonical_markets.yaml) (přidání nového trhu, pozastavení či archivace po expiraci) musí zachovat unikátnost `canonical_id`, `condition_id`, `clob_token_ids` i `market_ticker`.
- Konzistence souboru je po každé změně automaticky ověřována deterministickým testem [`tests/test_canonical_markets.py`](../tests/test_canonical_markets.py) v rámci `pytest`.
