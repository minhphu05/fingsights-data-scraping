from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
import time as time_module
from typing import Any
from zoneinfo import ZoneInfo

import httpx

from ...domain.models import MarketRecord
from ...domain.windows import DateWindow


class VietstockIndexHistoryError(RuntimeError):
    pass


class VietstockIndexHistoryClient:
    """Public Vietstock DataFeed history adapter for configured index symbols."""

    TIMEZONE = ZoneInfo("Asia/Ho_Chi_Minh")

    def __init__(self, config: dict[str, Any], index_universe: list[dict[str, Any]]):
        self.config = config
        universe = {str(item["code"]).upper(): item for item in index_universe}
        self.indices = []
        for item in config.get("indexes", []):
            canonical = universe.get(str(item.get("code", "")).upper())
            if canonical is None:
                raise ValueError(f"Index {item.get('code')!r} is missing from the canonical index universe")
            self.indices.append({**canonical, **item})
        self.fetch_attempts: list[dict[str, Any]] = []
        self.request_interval_seconds = float(config.get("request_interval_seconds", 0.5))
        self.timeout_seconds = float(config.get("timeout_seconds", 30))
        self.prior_window_days = int(config.get("prior_window_days", 7))
        self._last_request_at = 0.0

    def collect(self, window: DateWindow) -> list[MarketRecord]:
        if not self.indices:
            raise ValueError("No Vietstock historical index codes are configured")
        records: list[MarketRecord] = []
        with httpx.Client(
            timeout=httpx.Timeout(self.timeout_seconds), follow_redirects=True,
            headers={"User-Agent": "FinsightsDataCollector/1.0", "Accept": "application/json"},
        ) as client:
            for definition in self.indices:
                records.extend(self._collect_index(client, window, definition))
        if not records:
            raise VietstockIndexHistoryError(
                f"Vietstock returned no index rows in {window.start_date}..{window.end_date}"
            )
        return records

    def _collect_index(self, client: httpx.Client, window: DateWindow, definition: dict[str, Any]) -> list[MarketRecord]:
        symbol = str(definition["provider_index_code"])
        request_start = window.start_date - timedelta(days=self.prior_window_days)
        request_end = window.end_date + timedelta(days=1)
        params = {
            "symbol": symbol,
            "resolution": str(self.config.get("resolution", "D")),
            "from": int(datetime.combine(request_start, time.min, timezone.utc).timestamp()),
            "to": int(datetime.combine(request_end, time.min, timezone.utc).timestamp()),
        }
        elapsed = time_module.monotonic() - self._last_request_at
        if self._last_request_at and elapsed < self.request_interval_seconds:
            time_module.sleep(self.request_interval_seconds - elapsed)
        requested_at = datetime.now(self.TIMEZONE).replace(tzinfo=None)
        started = time_module.monotonic()
        try:
            response = client.get(str(self.config["endpoint"]), params=params)
            self._last_request_at = time_module.monotonic()
            response.raise_for_status()
            payload = response.json()
            if not isinstance(payload, dict) or payload.get("s") != "ok":
                raise VietstockIndexHistoryError(f"{symbol}: provider response status is not ok")
            timestamps = payload.get("t") or []
            columns = {key: payload.get(source_key) or [] for key, source_key in {
                "open": "o", "high": "h", "low": "l", "close": "c", "volume": "v",
            }.items()}
            if any(len(values) != len(timestamps) for values in columns.values()):
                raise VietstockIndexHistoryError(f"{symbol}: provider returned arrays with inconsistent lengths")
            rows = []
            for offset, timestamp in enumerate(timestamps):
                day = datetime.fromtimestamp(int(timestamp), timezone.utc).date()
                rows.append({
                    "date": day,
                    **{key: _decimal_or_none(values[offset]) for key, values in columns.items()},
                })
            rows.sort(key=lambda item: item["date"])
            previous_by_date = {
                row["date"]: rows[index - 1]["close"]
                for index, row in enumerate(rows) if index > 0
            }
            records = [
                self._to_record(row, previous_by_date.get(row["date"]), definition, str(response.url))
                for row in rows if window.start_date <= row["date"] <= window.end_date and row["close"] is not None
            ]
            self.fetch_attempts.append({
                "url": str(response.url), "resource_kind": "daily_index_history",
                "requested_at": requested_at, "completed_at": datetime.now(self.TIMEZONE).replace(tzinfo=None),
                "http_status": response.status_code, "content_type": response.headers.get("content-type"),
                "size_bytes": len(response.content), "duration_ms": round((time_module.monotonic() - started) * 1000),
                "outcome": "SUCCESS", "records_returned": len(records),
            })
            if not records:
                raise VietstockIndexHistoryError(f"{symbol}: no rows in requested date window")
            return records
        except Exception as exc:
            self.fetch_attempts.append({
                "url": str(response.url) if "response" in locals() else str(self.config["endpoint"]),
                "resource_kind": "daily_index_history", "requested_at": requested_at,
                "completed_at": datetime.now(self.TIMEZONE).replace(tzinfo=None),
                "http_status": getattr(locals().get("response"), "status_code", None),
                "duration_ms": round((time_module.monotonic() - started) * 1000),
                "outcome": "FAILED", "error_type": type(exc).__name__, "error_message": str(exc)[:2000],
            })
            raise

    def _to_record(
        self, row: dict[str, Any], previous_close: Decimal | None,
        definition: dict[str, Any], source_url: str,
    ) -> MarketRecord:
        trade_date = row["date"]
        close = row["close"]
        change = close - previous_close if previous_close is not None else None
        change_percent = change * Decimal(100) / previous_close if change is not None and previous_close else None
        values = {
            "open_points": row["open"], "high_points": row["high"], "low_points": row["low"],
            "previous_close_points": previous_close, "close_points": close,
            "change_points": change, "change_percent": change_percent,
            "total_volume": int(row["volume"]) if row["volume"] is not None else None,
        }
        metrics = {
            code: {
                "value": value,
                "unit": "shares" if code == "total_volume" else ("percent" if code == "change_percent" else "points"),
                "label": code.replace("_", " ").title(),
                "origin": "derived" if code in {"previous_close_points", "change_points", "change_percent"} else "source",
            }
            for code, value in values.items() if value is not None
        }
        fields = {
            "daily_only": True, "is_final": True,
            "data_quality": "source_partial_ohlc" if any(row[field] is None for field in ("open", "high", "low")) else "source_reported",
            "index_name": definition.get("name") or definition["code"],
            "exchange_code": definition.get("exchange_code"),
            "family_code": definition.get("family_code"),
            "index_kind": definition.get("index_kind", "price"),
            "market_scope": definition.get("market_scope"),
            "collection_status": definition.get("collection_status", "history_available"),
            "provider_index_code": definition["provider_index_code"],
            "provider_index_name": definition.get("provider_index_name") or definition["provider_index_code"],
            "index_value": close, **values, "metrics": metrics, "source_url": source_url,
        }
        return MarketRecord(
            kind="index", provider_code="vietstock_index_history", trade_date=trade_date,
            symbol_or_index=str(definition["code"]).upper(),
            observed_at=datetime.combine(trade_date, time(16, 0), self.TIMEZONE), fields=fields,
            raw_payload={"source_url": source_url, "provider_index_code": definition["provider_index_code"], **row},
        )


def _decimal_or_none(value: Any) -> Decimal | None:
    if value is None or value == "":
        return None
    try:
        number = Decimal(str(value))
        return number if number.is_finite() else None
    except Exception:
        return None
