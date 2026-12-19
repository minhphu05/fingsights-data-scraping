from __future__ import annotations

import json
import os
import uuid
from decimal import Decimal, InvalidOperation
from datetime import timezone
from zoneinfo import ZoneInfo

from sqlalchemy import text
from sqlalchemy.engine import Engine

from ..domain.models import MarketRecord
from .mysql_engine import create_tls_mysql_engine


QUOTE_COLUMNS = {
    "reference_price_vnd", "ceiling_price_vnd", "floor_price_vnd",
    "bid_price_1_vnd", "bid_volume_1", "bid_price_2_vnd", "bid_volume_2",
    "bid_price_3_vnd", "bid_volume_3", "last_price_vnd", "matched_volume",
    "change_vnd", "change_percent", "ask_price_1_vnd", "ask_volume_1",
    "ask_price_2_vnd", "ask_volume_2", "ask_price_3_vnd", "ask_volume_3",
    "total_volume", "high_price_vnd", "low_price_vnd", "average_price_vnd",
    "foreign_buy_volume", "foreign_sell_volume", "total_turnover_vnd", "market_state", "is_delayed",
}
INDEX_COLUMNS = {"index_value", "change_points", "change_percent", "total_volume", "turnover_vnd"}
INDEX_SNAPSHOT_NUMERIC_FIELDS = INDEX_COLUMNS | {
    "advances_count", "unchanged_count", "declines_count", "ceiling_count", "floor_count",
    "total_constituents", "total_trade_count", "matched_volume", "matched_value_vnd",
    "put_through_volume", "put_through_value_vnd", "foreign_buy_volume", "foreign_sell_volume",
    "foreign_buy_value_vnd", "foreign_sell_value_vnd",
}
NUMERIC_COLUMNS = QUOTE_COLUMNS - {"market_state", "is_delayed"}
DAILY_QUOTE_NUMERIC_FIELDS = {
    "open_price_vnd", "high_price_vnd", "low_price_vnd", "adjusted_close_vnd",
    "reference_price_vnd", "ceiling_price_vnd", "floor_price_vnd", "change_percent",
    "matched_volume", "total_turnover_vnd", "foreign_buy_volume", "foreign_sell_volume",
}
DAILY_INDEX_NUMERIC_FIELDS = {
    "open_points", "high_points", "low_points", "change_points", "change_percent",
    "total_volume", "turnover_vnd", "previous_close_points", "advances_count",
    "unchanged_count", "declines_count", "ceiling_count", "floor_count",
    "total_constituents", "total_trade_count", "matched_volume", "matched_value_vnd",
    "put_through_volume", "put_through_value_vnd", "foreign_buy_volume",
    "foreign_sell_volume", "foreign_buy_value_vnd", "foreign_sell_value_vnd",
}


def _decimal_or_raw(value):
    if value is None or isinstance(value, (int, float, Decimal)):
        return value
    raw = str(value).strip()
    if not raw:
        return None
    try:
        return Decimal(raw)
    except InvalidOperation as exc:
        raise ValueError(f"Vietstock numeric value is not an unambiguous decimal: {raw!r}") from exc


class Node2MarketWriter:
    def __init__(self, engine: Engine | None = None):
        url = os.getenv("MARKET_DATABASE_URL", "").strip()
        if engine is None:
            if not url:
                raise RuntimeError("MARKET_DATABASE_URL is required for Node 2 canonical market persistence")
            engine = create_tls_mysql_engine(
                url,
                os.getenv("MYSQL_NODE_2_TLS_CA_FILE", ""),
                password_env="MYSQL_SCRAPING_APP_PASSWORD",
            )
        self.engine = engine
        self._provider_ids: dict[str, int] = {}
        self._index_ids: dict[str, int] = {}
        self._provider_index_mappings: set[tuple[int, str]] = set()

    def persist_records(self, records: list[MarketRecord]) -> int:
        if not records:
            return 0
        latest_quotes: dict[tuple[int, object], tuple[MarketRecord, int]] = {}
        latest_indices: dict[tuple[int, object], tuple[MarketRecord, int]] = {}
        daily_indices: list[tuple[MarketRecord, int, int]] = []
        with self.engine.begin() as connection:
            for record in sorted(records, key=lambda item: (item.trade_date, item.observed_at)):
                daily_only = bool(record.fields.get("daily_only"))
                if record.kind == "quote":
                    security_id, provider_id = self._persist_quote(
                        connection, record, persist_snapshot=not daily_only
                    )
                    if daily_only:
                        self._persist_daily_quote(connection, record, security_id, provider_id)
                    else:
                        latest_quotes[(security_id, record.trade_date)] = (record, provider_id)
                elif record.kind == "index":
                    index_id, provider_id = self._persist_index(
                        connection, record, persist_snapshot=not daily_only
                    )
                    if daily_only:
                        daily_indices.append((record, index_id, provider_id))
                    else:
                        latest_indices[(index_id, record.trade_date)] = (record, provider_id)
                else:
                    raise ValueError(f"Unsupported Vietstock record kind: {record.kind}")
            for (security_id, _trade_date), (record, provider_id) in latest_quotes.items():
                self._persist_daily_quote(connection, record, security_id, provider_id)
            for (index_id, _trade_date), (record, provider_id) in latest_indices.items():
                daily_indices.append((record, index_id, provider_id))
            self._persist_daily_index_batch(connection, daily_indices)
        return len(records)

    def list_active_securities(self) -> list[dict[str, str]]:
        """Return the canonical active ticker roster from the Node 2 market catalog."""
        with self.engine.connect() as connection:
            rows = connection.execute(text("""
                SELECT s.symbol, s.name, e.code AS exchange_code
                FROM market_securities s
                JOIN market_exchanges e ON e.id=s.exchange_id
                WHERE s.trading_status <> 'delisted'
                ORDER BY s.symbol
            """)).mappings().all()
        return [dict(row) for row in rows]

    def persist_market_catalog(
        self,
        securities: list[dict[str, str]],
        indices: list[dict[str, str]],
    ) -> dict[str, int]:
        """Upsert the public exchange roster and benchmark definitions without prices."""
        with self.engine.begin() as connection:
            for security in securities:
                exchange_id = self._ensure_exchange(connection, security["exchange_code"].upper())
                symbol = security["symbol"].strip().upper()
                if not symbol:
                    continue
                connection.execute(text("""
                    INSERT INTO market_securities
                        (security_uid, exchange_id, symbol, name, security_type, currency,
                         trading_status, metadata_json)
                    VALUES (:uid, :exchange_id, :symbol, :name, 'stock', 'VND', 'listed', :metadata)
                    ON DUPLICATE KEY UPDATE
                        name=COALESCE(NULLIF(VALUES(name), ''), market_securities.name),
                        trading_status='listed',
                        metadata_json=COALESCE(market_securities.metadata_json, VALUES(metadata_json)),
                        updated_at=CURRENT_TIMESTAMP
                """), {
                    "uid": str(uuid.uuid4()),
                    "exchange_id": exchange_id,
                    "symbol": symbol,
                    "name": security.get("name") or symbol,
                    "metadata": json.dumps({"catalog_source": "vietstock_public_board"}),
                })

            for index in indices:
                exchange_id = self._ensure_exchange(connection, index["exchange_code"].upper())
                connection.execute(text("""
                    INSERT INTO market_indices (code, name, exchange_id, currency, is_active)
                    VALUES (:code, :name, :exchange_id, 'VND', 1)
                    ON DUPLICATE KEY UPDATE name=VALUES(name), exchange_id=VALUES(exchange_id), is_active=1
                """), {
                    "code": index["code"].strip().upper(),
                    "name": index["name"],
                    "exchange_id": exchange_id,
                })
        return {"securities": len(securities), "indices": len(indices)}

    def persist_index_catalog(self, indices: list[dict]) -> int:
        """Upsert canonical stock-index definitions from the checked-in YAML catalog."""
        with self.engine.begin() as connection:
            for index in indices:
                exchange_code = str(index.get("exchange_code") or "").upper()
                exchange_id = self._ensure_exchange(connection, exchange_code) if exchange_code else None
                values = {
                    "code": str(index["code"]).strip().upper(),
                    "name": str(index["name"]).strip(),
                    "exchange_id": exchange_id,
                    "family_code": index.get("family_code"),
                    "index_kind": index.get("index_kind") or "price",
                    "market_scope": index.get("market_scope"),
                    "methodology": index.get("methodology"),
                    "methodology_url": index.get("methodology_url"),
                    "is_total_return": str(index.get("index_kind", "price")).casefold() == "total_return",
                    "collection_status": index.get("collection_status") or "catalog_only",
                }
                connection.execute(text("""
                    INSERT INTO market_indices
                        (code, name, exchange_id, currency, is_active, family_code, index_kind,
                         market_scope, methodology, methodology_url, is_total_return, collection_status)
                    VALUES
                        (:code, :name, :exchange_id, 'VND', 1, :family_code, :index_kind,
                         :market_scope, :methodology, :methodology_url, :is_total_return, :collection_status)
                    ON DUPLICATE KEY UPDATE
                        name=VALUES(name), exchange_id=VALUES(exchange_id), is_active=1,
                        family_code=VALUES(family_code), index_kind=VALUES(index_kind),
                        market_scope=VALUES(market_scope), methodology=COALESCE(VALUES(methodology), methodology),
                        methodology_url=COALESCE(VALUES(methodology_url), methodology_url),
                        is_total_return=VALUES(is_total_return), collection_status=VALUES(collection_status)
                """), values)
        return len(indices)

    def persist_daily_history(self, records: list[MarketRecord]) -> int:
        """Bulk-persist historical daily rows and source snapshots with two executemany calls."""
        if not records:
            return 0
        if any(record.kind != "quote" for record in records):
            raise ValueError("CoPhieu68 daily history accepts quote records only")
        symbols = sorted({record.symbol_or_index for record in records})
        symbol_params = {f"symbol_{index}": symbol for index, symbol in enumerate(symbols)}
        placeholders = ", ".join(f":{key}" for key in symbol_params)
        with self.engine.begin() as connection:
            provider_id = self._provider_id(connection, records[0].provider_code)
            securities = connection.execute(text(f"""
                SELECT s.id, s.symbol, e.code AS exchange_code
                FROM market_securities s
                JOIN market_exchanges e ON e.id=s.exchange_id
                WHERE s.symbol IN ({placeholders}) AND s.trading_status <> 'delisted'
            """), symbol_params).mappings().all()
            security_ids = {
                (str(row["symbol"]).upper(), str(row["exchange_code"]).upper()): int(row["id"])
                for row in securities
            }
            daily_rows = []
            snapshot_rows = []
            for record in records:
                exchange = str(record.fields.get("exchange_code") or "").upper()
                security_id = security_ids.get((record.symbol_or_index.upper(), exchange))
                if security_id is None:
                    raise RuntimeError(
                        f"Node 2 market catalog has no active {record.symbol_or_index}/{exchange} security"
                    )
                fields = record.fields
                close = _decimal_or_raw(fields.get("last_price_vnd"))
                if close is None:
                    raise ValueError(f"{record.symbol_or_index} on {record.trade_date} has no closing price")
                daily_rows.append({
                    "security_id": security_id, "trading_date": record.trade_date,
                    "open_vnd": _decimal_or_raw(fields.get("open_price_vnd")),
                    "high_vnd": _decimal_or_raw(fields.get("high_price_vnd")),
                    "low_vnd": _decimal_or_raw(fields.get("low_price_vnd")),
                    "close_vnd": close, "matched_volume": fields.get("matched_volume"),
                    "foreign_buy_volume": fields.get("foreign_buy_volume"),
                    "foreign_sell_volume": fields.get("foreign_sell_volume"),
                    "is_final": 1, "provider_id": provider_id,
                })
                snapshot_rows.append({
                    "security_id": security_id, "provider_id": provider_id,
                    "quoted_at": record.observed_at.astimezone(timezone.utc).replace(tzinfo=None),
                    "last_price_vnd": close, "matched_volume": fields.get("matched_volume"),
                    "high_price_vnd": _decimal_or_raw(fields.get("high_price_vnd")),
                    "low_price_vnd": _decimal_or_raw(fields.get("low_price_vnd")),
                    "foreign_buy_volume": fields.get("foreign_buy_volume"),
                    "foreign_sell_volume": fields.get("foreign_sell_volume"),
                    "raw_fields_json": json.dumps(record.raw_payload, ensure_ascii=False, default=str),
                })
            connection.execute(text("""
                INSERT INTO market_prices_daily
                    (security_id, trading_date, open_vnd, high_vnd, low_vnd, close_vnd,
                     matched_volume, foreign_buy_volume, foreign_sell_volume, is_final, provider_id)
                VALUES
                    (:security_id, :trading_date, :open_vnd, :high_vnd, :low_vnd, :close_vnd,
                     :matched_volume, :foreign_buy_volume, :foreign_sell_volume, :is_final, :provider_id)
                ON DUPLICATE KEY UPDATE
                    open_vnd=IF(market_prices_daily.provider_id=VALUES(provider_id), VALUES(open_vnd), market_prices_daily.open_vnd),
                    high_vnd=IF(market_prices_daily.provider_id=VALUES(provider_id), VALUES(high_vnd), market_prices_daily.high_vnd),
                    low_vnd=IF(market_prices_daily.provider_id=VALUES(provider_id), VALUES(low_vnd), market_prices_daily.low_vnd),
                    close_vnd=IF(market_prices_daily.provider_id=VALUES(provider_id), VALUES(close_vnd), market_prices_daily.close_vnd),
                    matched_volume=IF(market_prices_daily.provider_id=VALUES(provider_id), VALUES(matched_volume), market_prices_daily.matched_volume),
                    foreign_buy_volume=IF(market_prices_daily.provider_id=VALUES(provider_id), VALUES(foreign_buy_volume), market_prices_daily.foreign_buy_volume),
                    foreign_sell_volume=IF(market_prices_daily.provider_id=VALUES(provider_id), VALUES(foreign_sell_volume), market_prices_daily.foreign_sell_volume),
                    is_final=IF(market_prices_daily.provider_id=VALUES(provider_id), 1, market_prices_daily.is_final),
                    updated_at=CURRENT_TIMESTAMP
            """), daily_rows)
            connection.execute(text("""
                INSERT INTO market_quote_snapshots
                    (security_id, provider_id, quoted_at, last_price_vnd, matched_volume,
                     high_price_vnd, low_price_vnd, foreign_buy_volume, foreign_sell_volume, raw_fields_json)
                VALUES
                    (:security_id, :provider_id, :quoted_at, :last_price_vnd, :matched_volume,
                     :high_price_vnd, :low_price_vnd, :foreign_buy_volume, :foreign_sell_volume, :raw_fields_json)
                ON DUPLICATE KEY UPDATE last_price_vnd=VALUES(last_price_vnd),
                    matched_volume=VALUES(matched_volume), high_price_vnd=VALUES(high_price_vnd),
                    low_price_vnd=VALUES(low_price_vnd), foreign_buy_volume=VALUES(foreign_buy_volume),
                    foreign_sell_volume=VALUES(foreign_sell_volume), raw_fields_json=VALUES(raw_fields_json)
            """), snapshot_rows)
        return len(records)

    def _provider_id(self, connection, provider_code: str) -> int:
        cached = self._provider_ids.get(provider_code)
        if cached is not None:
            return cached
        known_providers = {
            "vietstock_datafeed": ("Vietstock DataFeed", "https://api.vietstock.vn/", "licensed", "Vietstock DataFeed"),
            "vietstock": ("Vietstock Public Board", "https://banggia.vietstock.vn/", "public_board", "Vietstock"),
            "vietstock_market": ("Vietstock", "https://banggia.vietstock.vn/", "public_board", "Vietstock"),
            "cophieu68": ("CoPhieu68", "https://cophieu68.vn/", "public_site", "CoPhieu68"),
            "hnx_statistics": ("Hanoi Stock Exchange index reports", "https://hnx.vn/en-gb/co-phieu-etfs/thong-ke-giao-dich.html", "public_report", "Hanoi Stock Exchange"),
        }
        if provider_code in known_providers:
            name, url, license_type, attr = known_providers[provider_code]
            connection.execute(text("""
                INSERT INTO market_providers (code, name, homepage_url, data_license, attribution_text, is_active)
                VALUES (:code, :name, :url, :data_license, :attr, 1)
                ON DUPLICATE KEY UPDATE name=VALUES(name), homepage_url=VALUES(homepage_url),
                    data_license=VALUES(data_license), attribution_text=VALUES(attribution_text), is_active=1
            """), {"code": provider_code, "name": name, "url": url, "data_license": license_type, "attr": attr})
        value = connection.execute(
            text("SELECT id FROM market_providers WHERE code=:code AND is_active=1"), {"code": provider_code}
        ).scalar_one_or_none()
        if value is None:
            connection.execute(text("""
                INSERT INTO market_providers (code, name, homepage_url, data_license, attribution_text, is_active)
                VALUES (:code, :name, 'https://vietstock.vn/', 'public_board', :name, 1)
                ON DUPLICATE KEY UPDATE is_active=1
            """), {"code": provider_code, "name": provider_code.title()})
            value = connection.execute(
                text("SELECT id FROM market_providers WHERE code=:code AND is_active=1"), {"code": provider_code}
            ).scalar_one()
        provider_id = int(value)
        self._provider_ids[provider_code] = provider_id
        return provider_id


    def _persist_quote(
        self, connection, record: MarketRecord, *, persist_snapshot: bool = True
    ) -> tuple[int, int]:
        provider_id = self._provider_id(connection, record.provider_code)
        exchange_code = str(record.fields.get("exchange_code") or "").strip().upper()
        if exchange_code:
            exchange_id = self._ensure_exchange(connection, exchange_code)
            security_id = connection.execute(text(
                "SELECT id FROM market_securities WHERE exchange_id=:exchange_id AND symbol=:symbol"
            ), {"exchange_id": exchange_id, "symbol": record.symbol_or_index}).scalar_one_or_none()
            if security_id is None:
                result = connection.execute(text("""
                    INSERT INTO market_securities
                        (security_uid, exchange_id, symbol, name, security_type, currency, trading_status, metadata_json)
                    VALUES (:uid, :exchange_id, :symbol, :name, :security_type, 'VND', 'listed', :metadata)
                    ON DUPLICATE KEY UPDATE name=COALESCE(VALUES(name), name), metadata_json=VALUES(metadata_json)
                """), {"uid": str(uuid.uuid4()), "exchange_id": exchange_id,
                      "symbol": record.symbol_or_index,
                      "name": record.fields.get("security_name") or record.fields.get("name"),
                      "security_type": record.fields.get("security_type") or "stock",
                      "metadata": json.dumps({"catalog_source": record.provider_code}, ensure_ascii=False)})
                security_id = result.lastrowid
                if not security_id:
                    security_id = connection.execute(text(
                        "SELECT id FROM market_securities WHERE exchange_id=:exchange_id AND symbol=:symbol"
                    ), {"exchange_id": exchange_id, "symbol": record.symbol_or_index}).scalar_one()
        else:
            candidates = connection.execute(text(
                "SELECT id FROM market_securities WHERE symbol=:symbol AND trading_status <> 'delisted'"
            ), {"symbol": record.symbol_or_index}).scalars().all()
            if len(candidates) != 1:
                raise RuntimeError(f"Vietstock row {record.symbol_or_index!r} needs exchange_code to resolve its canonical security")
            security_id = candidates[0]
        if not persist_snapshot:
            return int(security_id), provider_id
        fields = {}
        for key, value in record.fields.items():
            if key not in QUOTE_COLUMNS:
                continue
            if key in NUMERIC_COLUMNS:
                value = _decimal_or_raw(value)
            elif key == "is_delayed" and value is not None and not isinstance(value, bool):
                value = str(value).strip().casefold() in {"1", "true", "yes", "delayed"}
            fields[key] = value
        params = {"security_id": int(security_id), "provider_id": provider_id,
                  "quoted_at": record.observed_at.astimezone(timezone.utc).replace(tzinfo=None),
                  "raw_fields_json": json.dumps(record.raw_payload, ensure_ascii=False, default=str)}
        params.update(fields)
        columns = ["security_id", "provider_id", "quoted_at", *fields, "raw_fields_json"]
        values = [f":{column}" for column in columns]
        updates = ", ".join(f"{column}=VALUES({column})" for column in [*fields, "raw_fields_json"])
        connection.execute(text(
            f"INSERT INTO market_quote_snapshots ({', '.join(columns)}) VALUES ({', '.join(values)}) "
            f"ON DUPLICATE KEY UPDATE {updates}"
        ), params)
        self._persist_latest_quote(connection, int(security_id), provider_id, record, fields)
        return int(security_id), provider_id

    @staticmethod
    def _persist_latest_quote(connection, security_id: int, provider_id: int,
                              record: MarketRecord, fields: dict) -> None:
        quote_at = record.observed_at.astimezone(timezone.utc).replace(tzinfo=None)
        values = {
            "last_price_vnd": fields.get("last_price_vnd"),
            "reference_price_vnd": fields.get("reference_price_vnd"),
            "ceiling_price_vnd": fields.get("ceiling_price_vnd"),
            "floor_price_vnd": fields.get("floor_price_vnd"),
            "change_vnd": fields.get("change_vnd"),
            "change_percent": fields.get("change_percent"),
            "total_volume": fields.get("total_volume"),
            "total_turnover_vnd": fields.get("total_turnover_vnd"),
            "best_bid_price_vnd": fields.get("bid_price_1_vnd"),
            "best_bid_volume": fields.get("bid_volume_1"),
            "best_ask_price_vnd": fields.get("ask_price_1_vnd"),
            "best_ask_volume": fields.get("ask_volume_1"),
            "market_state": fields.get("market_state"),
            "is_delayed": fields.get("is_delayed") if fields.get("is_delayed") is not None else False,
        }
        columns = ["security_id", "quote_at", "provider_id", *values]
        params = {"security_id": security_id, "quote_at": quote_at, "provider_id": provider_id, **values}
        assignments = [
            f"{column}=IF(VALUES(quote_at)>=market_quotes_latest.quote_at, "
            f"VALUES({column}), market_quotes_latest.{column})"
            for column in values
        ]
        # Set quote_at last so each conditional compares against the existing timestamp.
        assignments.append("quote_at=GREATEST(market_quotes_latest.quote_at, VALUES(quote_at))")
        assignments.append("provider_id=IF(VALUES(quote_at)>=market_quotes_latest.quote_at, "
                           "VALUES(provider_id), market_quotes_latest.provider_id)")
        connection.execute(text(
            f"INSERT INTO market_quotes_latest ({', '.join(columns)}) "
            f"VALUES ({', '.join(':' + column for column in columns)}) "
            f"ON DUPLICATE KEY UPDATE {', '.join(assignments)}, updated_at=CURRENT_TIMESTAMP"
        ), params)

    def _persist_index(
        self, connection, record: MarketRecord, *, persist_snapshot: bool = True
    ) -> tuple[int, int]:
        provider_id = self._provider_id(connection, record.provider_code)
        fields = record.fields
        cached_index_id = self._index_ids.get(record.symbol_or_index)
        if cached_index_id is not None:
            index_id = cached_index_id
        else:
            exchange_code = str(fields.get("exchange_code") or "").upper()
            exchange_id = self._ensure_exchange(connection, exchange_code) if exchange_code else None
            index_name = str(fields.get("index_name") or record.symbol_or_index)
            collection_status = str(fields.get("collection_status") or "history_available")
            connection.execute(text("""
                INSERT INTO market_indices
                    (code, name, exchange_id, currency, is_active, family_code, index_kind, market_scope,
                     is_total_return, collection_status)
                VALUES (:code, :name, :exchange_id, 'VND', 1, :family_code, :index_kind, :market_scope,
                        :is_total_return, :collection_status)
                ON DUPLICATE KEY UPDATE name=VALUES(name), exchange_id=COALESCE(VALUES(exchange_id), exchange_id),
                    family_code=COALESCE(VALUES(family_code), family_code), index_kind=VALUES(index_kind),
                    market_scope=COALESCE(VALUES(market_scope), market_scope),
                    is_total_return=VALUES(is_total_return), collection_status=VALUES(collection_status),
                    is_active=1
            """), {
                "code": record.symbol_or_index, "name": index_name, "exchange_id": exchange_id,
                "family_code": fields.get("family_code"), "index_kind": fields.get("index_kind") or "price",
                "market_scope": fields.get("market_scope"),
                "is_total_return": str(fields.get("index_kind", "price")).casefold() == "total_return",
                "collection_status": collection_status,
            })
            index_id = connection.execute(text(
                "SELECT id FROM market_indices WHERE code=:code"
            ), {"code": record.symbol_or_index}).scalar_one()
            self._index_ids[record.symbol_or_index] = int(index_id)
        provider_index_code = str(fields.get("provider_index_code") or record.symbol_or_index)
        mapping_key = (provider_id, provider_index_code)
        if mapping_key not in self._provider_index_mappings:
            connection.execute(text("""
                INSERT INTO market_index_provider_codes
                    (provider_id, provider_index_code, index_id, provider_index_name, is_active, metadata_json)
                VALUES (:provider_id, :provider_index_code, :index_id, :provider_index_name, 1, :metadata)
                ON DUPLICATE KEY UPDATE index_id=VALUES(index_id),
                    provider_index_name=COALESCE(VALUES(provider_index_name), provider_index_name),
                    is_active=1, metadata_json=COALESCE(VALUES(metadata_json), metadata_json)
            """), {
                "provider_id": provider_id, "provider_index_code": provider_index_code,
                "index_id": int(index_id), "provider_index_name": fields.get("provider_index_name"),
                "metadata": json.dumps({"source_code": record.provider_code}, ensure_ascii=False),
            })
            self._provider_index_mappings.add(mapping_key)
        if not persist_snapshot:
            return int(index_id), provider_id
        fields = {
            key: _decimal_or_raw(value)
            for key, value in record.fields.items()
            if key in INDEX_SNAPSHOT_NUMERIC_FIELDS
        }
        params = {"index_id": int(index_id), "provider_id": provider_id,
                  "observed_at": record.observed_at.astimezone(timezone.utc).replace(tzinfo=None),
                  "raw_fields_json": json.dumps(record.raw_payload, ensure_ascii=False, default=str)}
        params.update(fields)
        columns = ["index_id", "provider_id", "observed_at", *fields, "raw_fields_json"]
        values = [f":{column}" for column in columns]
        updates = ", ".join(f"{column}=VALUES({column})" for column in [*fields, "raw_fields_json"])
        connection.execute(text(
            f"INSERT INTO market_index_snapshots ({', '.join(columns)}) VALUES ({', '.join(values)}) "
            f"ON DUPLICATE KEY UPDATE {updates}"
        ), params)
        return int(index_id), provider_id

    @staticmethod
    def _is_final(record: MarketRecord) -> bool:
        value = record.fields.get("is_final")
        if value is not None:
            return value is True or str(value).strip().casefold() in {"1", "true", "yes", "final"}
        local_time = record.observed_at.astimezone(ZoneInfo("Asia/Ho_Chi_Minh")).time()
        # The configured job is EOD-only; switch this only when a separate
        # intraday job and its provider finality field are introduced.
        return True

    def _persist_daily_quote(self, connection, record: MarketRecord, security_id: int, provider_id: int) -> None:
        if not self._is_final(record):
            return
        close = record.fields.get("last_price_vnd")
        if close is None:
            return
        values = {key: _decimal_or_raw(value) for key, value in record.fields.items()
                  if key in DAILY_QUOTE_NUMERIC_FIELDS}
        values.update({
            "security_id": security_id, "trading_date": record.trade_date,
            "close_vnd": _decimal_or_raw(close), "is_final": self._is_final(record), "provider_id": provider_id,
        })
        mapping = {
            "open_vnd": "open_price_vnd", "high_vnd": "high_price_vnd", "low_vnd": "low_price_vnd",
            "adjusted_close_vnd": "adjusted_close_vnd", "reference_vnd": "reference_price_vnd",
            "ceiling_vnd": "ceiling_price_vnd", "floor_vnd": "floor_price_vnd",
            "change_percent": "change_percent", "matched_volume": "matched_volume",
            "turnover_vnd": "total_turnover_vnd", "foreign_buy_volume": "foreign_buy_volume",
            "foreign_sell_volume": "foreign_sell_volume",
        }
        columns = ["security_id", "trading_date", "close_vnd", "is_final", "provider_id"]
        params = {key: values[key] for key in columns}
        for column, source in mapping.items():
            columns.append(column)
            params[column] = values.get(source)
        update_columns = [column for column in columns if column not in {"security_id", "trading_date"}]
        updates = ", ".join(
            f"{column}=IF(market_prices_daily.is_final=1, market_prices_daily.{column}, VALUES({column}))"
            for column in update_columns if column != "is_final"
        )
        updates += ", is_final=GREATEST(market_prices_daily.is_final, VALUES(is_final))"
        connection.execute(text(
            f"INSERT INTO market_prices_daily ({', '.join(columns)}) "
            f"VALUES ({', '.join(':' + column for column in columns)}) "
            f"ON DUPLICATE KEY UPDATE {updates}, updated_at=CURRENT_TIMESTAMP"
        ), params)

    def _persist_daily_index(self, connection, record: MarketRecord, index_id: int, provider_id: int) -> None:
        self._persist_daily_index_batch(connection, [(record, index_id, provider_id)])

    def _persist_daily_index_batch(
        self, connection, items: list[tuple[MarketRecord, int, int]]
    ) -> None:
        daily_rows = []
        metric_rows = []
        numeric_columns = sorted(DAILY_INDEX_NUMERIC_FIELDS)
        columns = ["index_id", "trading_date", "close_points", *numeric_columns, "provider_id",
                   "source_url", "raw_fields_json", "data_quality", "is_final"]
        for record, index_id, provider_id in items:
            if not self._is_final(record) or record.fields.get("index_value") is None:
                continue
            row = {
                "index_id": index_id,
                "trading_date": record.trade_date,
                "close_points": _decimal_or_raw(record.fields.get("index_value")),
                "provider_id": provider_id,
                "source_url": record.fields.get("source_url") or record.raw_payload.get("source_url"),
                "raw_fields_json": json.dumps(record.raw_payload, ensure_ascii=False, default=str),
                "data_quality": record.fields.get("data_quality") or "source_reported",
                "is_final": 1,
            }
            row.update({key: _decimal_or_raw(record.fields.get(key)) for key in numeric_columns})
            daily_rows.append(row)
            for metric_code, metric in (record.fields.get("metrics") or {}).items():
                if isinstance(metric, dict):
                    metric_value = metric.get("value")
                    metric_unit = metric.get("unit")
                    metric_label = metric.get("label")
                    metric_origin = metric.get("origin") or "source"
                    metadata = metric.get("metadata")
                else:
                    metric_value, metric_unit, metric_label, metric_origin, metadata = metric, None, None, "source", None
                metric_rows.append({
                    "index_id": index_id, "provider_id": provider_id, "trading_date": record.trade_date,
                    "metric_code": str(metric_code), "metric_value": _decimal_or_raw(metric_value),
                    "metric_unit": metric_unit, "metric_origin": metric_origin,
                    "metric_label": metric_label, "metadata_json": json.dumps(metadata, ensure_ascii=False, default=str)
                    if metadata is not None else None,
                })

        if daily_rows:
            update_columns = [column for column in columns if column not in {
                "index_id", "trading_date", "provider_id", "is_final", "data_quality",
            }]
            updates = ", ".join(
                f"{column}=COALESCE(VALUES({column}), market_index_prices_daily.{column})"
                for column in update_columns
            )
            updates += ", data_quality=VALUES(data_quality), is_final=GREATEST(market_index_prices_daily.is_final, VALUES(is_final))"
            statement = text(
                f"INSERT INTO market_index_prices_daily ({', '.join(columns)}) "
                f"VALUES ({', '.join(':' + column for column in columns)}) "
                f"ON DUPLICATE KEY UPDATE {updates}, updated_at=CURRENT_TIMESTAMP"
            )
            for offset in range(0, len(daily_rows), 500):
                connection.execute(statement, daily_rows[offset:offset + 500])
        if metric_rows:
            statement = text("""
                INSERT INTO market_index_metrics_daily
                    (index_id, provider_id, trading_date, metric_code, metric_value, metric_unit,
                     metric_origin, metric_label, metadata_json)
                VALUES (:index_id, :provider_id, :trading_date, :metric_code, :metric_value, :metric_unit,
                        :metric_origin, :metric_label, :metadata_json)
                ON DUPLICATE KEY UPDATE metric_value=VALUES(metric_value), metric_unit=VALUES(metric_unit),
                    metric_origin=VALUES(metric_origin), metric_label=VALUES(metric_label),
                    metadata_json=VALUES(metadata_json), updated_at=CURRENT_TIMESTAMP
            """)
            for offset in range(0, len(metric_rows), 500):
                connection.execute(statement, metric_rows[offset:offset + 500])

    @staticmethod
    def _ensure_exchange(connection, code: str) -> int:
        names = {
            "HOSE": ("Ho Chi Minh Stock Exchange", "https://www.hsx.vn/"),
            "HNX": ("Hanoi Stock Exchange", "https://www.hnx.vn/"),
            "UPCOM": ("Unlisted Public Company Market", "https://www.hnx.vn/"),
        }
        if code not in names:
            raise RuntimeError(f"Unknown Vietstock exchange code: {code!r}")
        value = connection.execute(text("SELECT id FROM market_exchanges WHERE code=:code"), {"code": code}).scalar_one_or_none()
        if value is None:
            name, website = names[code]
            result = connection.execute(text("""
                INSERT INTO market_exchanges (code, name, timezone, currency, website_url, is_active)
                VALUES (:code, :name, 'Asia/Ho_Chi_Minh', 'VND', :website, 1)
                ON DUPLICATE KEY UPDATE name=VALUES(name), website_url=VALUES(website_url), is_active=1
            """), {"code": code, "name": name, "website": website})
            value = result.lastrowid or connection.execute(
                text("SELECT id FROM market_exchanges WHERE code=:code"), {"code": code}
            ).scalar_one()
        return int(value)


# Backwards-compatible import for deployed definitions that have not reloaded yet.
Node1MarketWriter = Node2MarketWriter

