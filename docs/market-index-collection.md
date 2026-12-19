# Vietnamese equity index collection

## Canonical model

The index universe is defined in `configs/reference/market-index-universe.yaml`. It is deliberately separate from the security roster: an index is a market series, not a security. Each catalog item has a canonical code, exchange/family, price or total-return type, scope, and collection status.

Daily facts are stored in Node 2 `finsights_market_data`:

- `market_indices` stores the canonical catalog and collection status.
- `market_index_provider_codes` maps each provider's spelling/code to the canonical series.
- `market_index_prices_daily` stores typed OHLC, close, change, volume/value, optional breadth/foreign/put-through fields, source URL, raw source row, and finality/data-quality flags.
- `market_index_metrics_daily` stores one numeric metric per series/provider/date/code, including metrics added by future feeds without a table migration.
- `market_index_snapshots` remains the intraday/current snapshot table.

The canonical close and change fields use index points; volume uses shares; value fields use VND. The HNX source marks its volume and value as round-lot order matching only. Missing metrics stay `NULL`; the collector does not estimate breadth or foreign activity.

## Sources and scheduling

- `hnx_index_statistics_job` reads dated official HNX PDF reports for 15 series spanning HOSE, HNX and UPCoM. Its date window is inclusive. It preserves the original report URL, PDF SHA-256, and source row. Weekday dates with no published report are recorded as gaps rather than fabricated values.
- `cophieu68_index_history_job` supplements VN-Index and HNX30 with public daily OHLC/volume history. Change and previous close are derived from adjacent published closes and marked as derived metrics. It does not infer turnover from unrelated foreign-value columns.
- Existing `vietstock_market_job` remains the live board source; its public board is not treated as a historical source. A licensed history feed needs its configured credentials and mapping before it can backfill.

The CoPhieu68 index job runs at 17:45 Vietnam time, the HNX report job at 18:30, and the canonical-to-read-model projection at 19:30 on weekdays. Dagster manual backfills accept inclusive `start_date` and `end_date` values.

## Coverage boundary

`history_available` means the repository has a concrete public historical source configured. `catalog_only` means the index is named in the catalog but no historical rows are claimed yet. The HNX report has 15 rows per available report date; other HOSE sector/strategy series remain catalog-only until an authenticated historical data feed is configured. SSI FastConnect and DNSE OpenAPI document richer breadth and transaction metrics, but require account-issued credentials and signatures/API keys.
