# FX Analytics Warehouse

Pipeline danych z kursami walut NBP: API → Data Lake (JSON/Parquet) → PySpark → BigQuery (schemat gwiazdy) → Power BI.

## Status
- [x] Klient API NBP (dzielenie zakresu dat, ponawianie, obsługa 404)
- [x] Backfill do warstwy raw (idempotentny, zapis atomowy)
- [ ] Walidacja i spłaszczenie w PySpark
- [ ] Model gwiazdy w BigQuery (SCD2 dla waluty)
- [ ] Dashboard w Power BI
- [ ] CI (GitHub Actions)

## Uruchomienie
```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python -m pytest                                      # testy (bez sieci)
python -m ingest.backfill --tables A C                # pełny backfill od 2002-01-02
python -m ingest.backfill --tables A --start 2024-01-01 --end 2024-12-31
```

Dane trafiają do `data/raw/table=<A|C>/year=<rok>/<od>_<do>.json`. Ponowne uruchomienie pomija kompletne kawałki
i pobiera tylko te, które sięgają dziś (są niekompletne).

## Decyzje projektowe
- **Limit zapytania:** API ogranicza zakres dat, więc zakres jest dzielony na kawałki (domyślnie do 93 dni, bez przekraczania granicy roku).
- **404 = brak danych:** NBP nie publikuje tabel w weekendy i święta, więc 404 nie jest błędem.
- **Idempotencja:** istniejące, kompletne pliki są pomijane; zapis idzie przez plik tymczasowy, żeby przerwanie nie zostawiło uszkodzonego pliku.
