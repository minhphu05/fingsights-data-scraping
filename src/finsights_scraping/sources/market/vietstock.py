from __future__ import annotations

import os
import asyncio
import json
from urllib.parse import quote, urljoin, urlparse
from datetime import date, datetime, time
from typing import Any
from zoneinfo import ZoneInfo

import httpx

from ...domain.models import MarketRecord
from ...domain.windows import DateWindow


class ProviderContractError(RuntimeError):
    pass


def _json_path(value: Any, path: str) -> Any:
    current = value
    for token in path.split(".") if path else []:
        if isinstance(current, list):
            current = current[int(token)]
        else:
            current = current[token]
    return current


def _field_value(row: dict[str, Any], path: str) -> Any:
    return _json_path(row, path)


class VietstockHistoryClient:
    """Client for a documented/licensed DataFeed endpoint; never invents history."""

    def __init__(self, config: dict[str, Any], mapping: dict[str, Any]):
        self.config = config
        self.mapping = mapping
        self.timezone_name = str(config.get("timezone", "Asia/Ho_Chi_Minh"))
        self.fetch_attempts: list[dict[str, Any]] = []

    async def collect(self, window: DateWindow) -> list[MarketRecord]:
        provider = self.config.get("providers", {}).get("licensed_history", {})
        if not provider.get("enabled", False):
            raise ProviderContractError("Vietstock licensed history is disabled in configs/sources/market/vietstock.yaml")
        endpoint_base = os.getenv(provider.get("endpoint_env", "VIETSTOCK_HISTORY_ENDPOINT"), "").strip()
        token = os.getenv(provider.get("token_env", "VIETSTOCK_API_TOKEN"), "").strip()
        request = self.mapping.get("request", {})
        response_mapping = self.mapping.get("response", {})
        request_endpoint = str(request.get("endpoint") or "").strip()
        endpoint = request_endpoint if urlparse(request_endpoint).scheme in {"http", "https"} else (
            urljoin(endpoint_base.rstrip("/") + "/", request_endpoint.lstrip("/")) if endpoint_base and request_endpoint else ""
        )
        if not endpoint or urlparse(endpoint).scheme != "https" or not token:
            raise ProviderContractError(
                "Vietstock history requires an HTTPS licensed DataFeed endpoint and credentials, "
                "and exact request/response mapping are supplied. The public board is current-state "
                "only and cannot satisfy arbitrary start_date/end_date backfills."
            )
        has_auth_placement = bool(request.get("api_key_header") or request.get("api_key_parameter"))
        if not request.get("start_date_parameter") or not request.get("end_date_parameter") or not has_auth_placement:
            raise ProviderContractError("Vietstock request mapping is incomplete")
        if not response_mapping.get("records_json_path") or not response_mapping.get("record_trade_date_field"):
            raise ProviderContractError("Vietstock response mapping must identify records and each record's trade date")

        params = {
            request["start_date_parameter"]: window.start_date.isoformat(),
            request["end_date_parameter"]: window.end_date.isoformat(),
        }
        headers = {request["api_key_header"]: token} if request.get("api_key_header") else {}
        if request.get("api_key_parameter"):
            params[request["api_key_parameter"]] = token
        requested_at = datetime.now(ZoneInfo(self.timezone_name)).replace(tzinfo=None)
        async with httpx.AsyncClient(timeout=45.0, follow_redirects=True) as client:
            try:
                response = await client.get(endpoint, params=params, headers=headers)
                response.raise_for_status()
                payload = response.json()
                self.fetch_attempts.append({"url": str(response.url), "resource_kind": "history_api",
                    "requested_at": requested_at, "completed_at": datetime.now(ZoneInfo(self.timezone_name)).replace(tzinfo=None),
                    "http_status": response.status_code, "content_type": response.headers.get("content-type"),
                    "size_bytes": len(response.content), "outcome": "SUCCESS"})
            except Exception as exc:
                self.fetch_attempts.append({"url": endpoint, "resource_kind": "history_api",
                    "requested_at": requested_at, "completed_at": datetime.now(ZoneInfo(self.timezone_name)).replace(tzinfo=None),
                    "http_status": getattr(getattr(exc, "response", None), "status_code", None),
                    "outcome": "FAILED", "error_type": type(exc).__name__, "error_message": str(exc)[:2000]})
                raise

        try:
            rows = _json_path(payload, response_mapping["records_json_path"])
        except (KeyError, IndexError, TypeError, ValueError) as exc:
            raise ProviderContractError("Vietstock response did not match configured JSON path") from exc
        if not isinstance(rows, list):
            raise ProviderContractError("Configured Vietstock records path must resolve to a list")

        field_map = response_mapping.get("stock_quote_fields", {})
        index_map = response_mapping.get("market_index_fields", {})
        coverage_mapping = self.mapping.get("coverage", {})
        index_aliases = {
            str(key).strip().upper(): str(value).strip().upper()
            for key, value in coverage_mapping.get("market_index_aliases", {}).items()
        }
        exchange_aliases = {
            str(key).strip().upper(): str(value).strip().upper()
            for key, value in coverage_mapping.get("exchange_aliases", {}).items()
        }
        if field_map.get("symbol") and (not field_map.get("exchange_code") or not field_map.get("observed_at")):
            raise ProviderContractError("Quote mapping must include exchange_code and observed_at")
        if index_map.get("code") and not index_map.get("observed_at"):
            raise ProviderContractError("Index mapping must include observed_at")
        results: list[MarketRecord] = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            trade_value = _field_value(row, response_mapping["record_trade_date_field"])
            trade_date = self._parse_date(trade_value)
            if trade_date is None:
                raise ProviderContractError("Vietstock record is missing a parseable provider trade date")
            if not (window.start_date <= trade_date <= window.end_date):
                continue
            for kind, mapping in (("quote", field_map), ("index", index_map)):
                identifier_field = mapping.get("symbol") if kind == "quote" else mapping.get("code")
                identifier = _field_value(row, identifier_field) if identifier_field else None
                if not identifier:
                    continue
                identifier = str(identifier).strip().upper()
                if kind == "index":
                    identifier = index_aliases.get(identifier, identifier)
                observed_field = mapping.get("observed_at")
                observed = self._parse_datetime(_field_value(row, observed_field), trade_date)
                if observed.date() != trade_date:
                    raise ProviderContractError("Vietstock observed_at does not belong to its declared trade_date")
                normalized = {_target: _field_value(row, source) for _target, source in mapping.items()
                              if _target not in {"symbol", "code", "observed_at"}}
                if kind == "quote" and normalized.get("exchange_code"):
                    provider_exchange = str(normalized["exchange_code"]).strip().upper()
                    normalized["exchange_code"] = exchange_aliases.get(provider_exchange, provider_exchange)
                results.append(MarketRecord(
                    kind=kind,
                    provider_code="vietstock_datafeed",
                    trade_date=trade_date,
                    symbol_or_index=identifier,
                    observed_at=observed,
                    fields=normalized,
                    raw_payload=row,
                ))
        if results and self.config.get("coverage", {}).get("validate_each_returned_trade_date", False):
            expected_exchanges = set(self.config["coverage"]["securities"]["exchanges"])
            expected_indices = set(self.config["coverage"]["indices"]["required_codes"])
            for trade_date in {record.trade_date for record in results}:
                dated_records = [record for record in results if record.trade_date == trade_date]
                actual_exchanges = {
                    str(record.fields.get("exchange_code", "")).strip().upper()
                    for record in dated_records if record.kind == "quote"
                }
                actual_indices = {
                    record.symbol_or_index for record in dated_records if record.kind == "index"
                }
                missing_exchanges = expected_exchanges - actual_exchanges
                missing_indices = expected_indices - actual_indices
                if missing_exchanges or missing_indices:
                    raise ProviderContractError(
                        f"Vietstock returned partial coverage for {trade_date}: "
                        f"missing quote exchanges={sorted(missing_exchanges)}, "
                        f"missing indices={sorted(missing_indices)}"
                    )
        return results

    @staticmethod
    def _parse_date(value: Any) -> date | None:
        if isinstance(value, date) and not isinstance(value, datetime):
            return value
        if isinstance(value, datetime):
            return value.date()
        if not value:
            return None
        text = str(value).strip()
        try:
            return date.fromisoformat(text[:10])
        except ValueError:
            for fmt in ("%d/%m/%Y", "%d-%m-%Y", "%Y%m%d"):
                try:
                    return datetime.strptime(text, fmt).date()
                except ValueError:
                    continue
        return None

    def _parse_datetime(self, value: Any, trade_date: date) -> datetime:
        zone = ZoneInfo(self.timezone_name)
        if isinstance(value, datetime):
            parsed = value
        elif value:
            raw = str(value).strip()
            if ":" not in raw and "T" not in raw:
                raise ProviderContractError("Provider observation timestamp must include a time, not date alone")
            try:
                parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            except ValueError:
                parsed = None
                for fmt in ("%H:%M:%S", "%H:%M"):
                    try:
                        parsed = datetime.combine(trade_date, datetime.strptime(raw, fmt).time())
                        break
                    except ValueError:
                        continue
                if parsed is None:
                    raise ProviderContractError(f"Cannot parse provider observation time: {raw}")
        else:
            raise ProviderContractError("Provider must supply observed_at; do not substitute current time")
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=zone)
        return parsed.astimezone(zone)


class VietstockPublicBoardClient:
    """Reads the anonymous market-board feed used by Vietstock's public UI.

    This feed is current-session only. It is intentionally not used to answer
    historical date-range requests; those require a licensed DataFeed contract.
    """

    def __init__(self, config: dict[str, Any] | None = None):
        self.config = config or {}
        self.board_url = self.config.get("providers", {}).get("live_board", {}).get(
            "url", "https://banggia.vietstock.vn"
        )
        self.timezone_name = str(self.config.get("timezone", "Asia/Ho_Chi_Minh"))
        live_board = self.config.get("providers", {}).get("live_board", {})
        self.hub_path = str(live_board.get("signalr_hub_path", "/stockMarketRealtime"))
        self.exchange_categories = {
            int(key): str(value).strip().upper()
            for key, value in live_board.get("exchange_categories", {
                "1": "HOSE", "2": "HNX", "3": "UPCOM",
            }).items()
        }
        self.index_keys = {
            str(code).strip().upper(): str(key)
            for code, key in live_board.get("index_keys", {
                "VN-INDEX": "vniTotalIndex",
                "HNX-INDEX": "hnxTotalIndex",
                "UPCOM-INDEX": "upcomTotalIndex",
                "VN30-INDEX": "vn30TotalIndex",
                "HNX30-INDEX": "hnx30TotalIndex",
            }).items()
        }
        self.index_chart_keys = {
            "VN-INDEX": "vnIndex",
            "HNX-INDEX": "hnxIndex",
            "UPCOM-INDEX": "upcomIndex",
            "VN30-INDEX": "vn30Index",
            "HNX30-INDEX": "hnx30Index",
        }
        self.required_exchanges = {
            str(value).strip().upper()
            for value in self.config.get("coverage", {}).get("securities", {}).get(
                "exchanges", ["HOSE", "HNX", "UPCOM"]
            )
        }
        self.required_indices = {
            str(value).strip().upper()
            for value in self.config.get("coverage", {}).get("indices", {}).get(
                "required_codes", list(self.index_keys)
            )
        }
        self.security_catalog: list[dict[str, str]] = []
        self.index_catalog = [
            {"code": "VN-INDEX", "name": "VN-Index", "exchange_code": "HOSE"},
            {"code": "VN30-INDEX", "name": "VN30", "exchange_code": "HOSE"},
            {"code": "HNX-INDEX", "name": "HNX-Index", "exchange_code": "HNX"},
            {"code": "HNX30-INDEX", "name": "HNX30", "exchange_code": "HNX"},
            {"code": "UPCOM-INDEX", "name": "UPCoM-Index", "exchange_code": "UPCOM"},
        ]
        self.fetch_attempts: list[dict[str, Any]] = []

    async def collect(self, window: DateWindow) -> list[MarketRecord]:
        zone = ZoneInfo(self.timezone_name)
        now = datetime.now(zone)
        local_today = now.date()
        if window.start_date != local_today or window.end_date != local_today:
            raise ProviderContractError(
                "Vietstock public board is current-session only; arbitrary historical "
                "start_date/end_date requires an enabled licensed DataFeed provider"
            )
        headers = {
            "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Accept-Language": "vi-VN,vi;q=0.9,en;q=0.7",
            "Referer": self.board_url,
        }
        requested_at = now.replace(tzinfo=None)
        async with httpx.AsyncClient(timeout=30.0, follow_redirects=True, headers=headers) as client:
            try:
                response = await client.get(self.board_url)
                response.raise_for_status()
                self.fetch_attempts.append({
                    "url": self.board_url,
                    "resource_kind": "public_price_board",
                    "requested_at": requested_at,
                    "completed_at": datetime.now(zone).replace(tzinfo=None),
                    "http_status": response.status_code,
                    "content_type": response.headers.get("content-type"),
                    "size_bytes": len(response.content),
                    "outcome": "SUCCESS",
                })
                hub_url = urljoin(self.board_url.rstrip("/") + "/", self.hub_path.lstrip("/"))
                negotiation = await client.post(
                    urljoin(hub_url.rstrip("/") + "/", "negotiate"),
                    params={"negotiateVersion": "1"},
                    headers={"Origin": f"{urlparse(self.board_url).scheme}://{urlparse(self.board_url).netloc}"},
                )
                negotiation.raise_for_status()
                negotiate_payload = negotiation.json()
                connection_token = negotiate_payload.get("connectionToken") or negotiate_payload.get("connectionId")
                if not connection_token:
                    raise ProviderContractError("Vietstock board negotiation did not return a SignalR connection token")
                try:
                    import websockets
                except ImportError as exc:
                    raise ProviderContractError(
                        "The Vietstock public board collector requires the websockets package"
                    ) from exc

                parsed = urlparse(hub_url)
                websocket_url = f"wss://{parsed.netloc}{parsed.path}?id={quote(str(connection_token), safe='')}"
                socket_headers = {
                    "Origin": f"{parsed.scheme}://{parsed.netloc}",
                    "Referer": self.board_url,
                    "User-Agent": headers["User-Agent"],
                }
                cookie = client.cookies.get(".AspNetCore.Cookies")
                if cookie:
                    socket_headers["Cookie"] = f".AspNetCore.Cookies={cookie}"

                async with websockets.connect(
                    websocket_url,
                    additional_headers=socket_headers,
                    open_timeout=20,
                    close_timeout=5,
                    max_size=16 * 1024 * 1024,
                ) as socket:
                    await socket.send(json.dumps({"protocol": "json", "version": 1}) + "\x1e")
                    handshake = await asyncio.wait_for(socket.recv(), timeout=15)
                    handshake_text = handshake.decode() if isinstance(handshake, bytes) else str(handshake)
                    handshake_messages = [item for item in handshake_text.split("\x1e") if item]
                    if not handshake_messages:
                        raise ProviderContractError("Vietstock SignalR returned an empty handshake")
                    handshake_result = json.loads(handshake_messages[0])
                    if handshake_result.get("error"):
                        raise ProviderContractError("Vietstock SignalR handshake failed")

                    stock_lists: dict[str, list[dict[str, Any]]] = {}
                    for category_id, exchange_code in sorted(self.exchange_categories.items()):
                        result = await self._invoke(socket, "GetStockPriceByStockExchange", [category_id])
                        if not isinstance(result, list):
                            raise ProviderContractError(
                                f"Vietstock board returned a non-list security result for {exchange_code}"
                            )
                        stock_lists[exchange_code] = [row for row in result if isinstance(row, dict)]
                    index_summary = await self._invoke(socket, "GetTotalMarketIndex", [])
                    index_chart = await self._invoke(socket, "GetMarketIndexChart", [])
                self.fetch_attempts.append({
                    "url": hub_url,
                    "resource_kind": "public_board_signalr",
                    "requested_at": requested_at,
                    "completed_at": datetime.now(zone).replace(tzinfo=None),
                    "http_status": negotiation.status_code,
                    "content_type": negotiation.headers.get("content-type"),
                    "size_bytes": len(response.content) + len(negotiation.content),
                    "outcome": "SUCCESS",
                    "exchange_row_counts": {key: len(value) for key, value in stock_lists.items()},
                    "index_keys": sorted(index_summary) if isinstance(index_summary, dict) else [],
                })
            except Exception as exc:
                self.fetch_attempts.append({
                    "url": self.board_url,
                    "resource_kind": "public_board_signalr",
                    "requested_at": requested_at,
                    "completed_at": datetime.now(zone).replace(tzinfo=None),
                    "http_status": getattr(getattr(exc, "response", None), "status_code", None),
                    "outcome": "FAILED",
                    "error_type": type(exc).__name__,
                    "error_message": str(exc)[:2000],
                })
                raise

        # Keep the authoritative exchange roster even when the board is closed.
        # Prices below remain trade-date gated, so a weekend run cannot invent a
        # quote timestamp or relabel the last session as today's data.
        catalog: dict[tuple[str, str], dict[str, str]] = {}
        for exchange_code, rows in stock_lists.items():
            for row in rows:
                symbol = str(row.get("stockCode") or "").strip().upper()
                if not symbol:
                    continue
                catalog[(exchange_code, symbol)] = {
                    "symbol": symbol,
                    "name": str(row.get("stockName") or "").strip() or symbol,
                    "exchange_code": exchange_code,
                }
        self.security_catalog = list(catalog.values())
        self._validate_board_coverage(stock_lists, index_summary, index_chart)

        records: list[MarketRecord] = []
        chart_rows = index_chart if isinstance(index_chart, dict) else {}
        observed_at = datetime.now(zone)
        reported_dates: list[date] = []
        latest_chart_by_code: dict[str, dict[str, Any]] = {}
        for code, chart_key in self.index_chart_keys.items():
            values = chart_rows.get(chart_key) or []
            if not isinstance(values, list) or not values:
                continue
            latest = next((item for item in reversed(values) if isinstance(item, dict)), None)
            if not latest:
                continue
            latest_chart_by_code[code] = latest
            provider_date = self._parse_date(latest.get("tradingDate"))
            if provider_date:
                reported_dates.append(provider_date)

        if not reported_dates:
            summary_dates = []
            if isinstance(index_summary, dict):
                for item in index_summary.values():
                    if isinstance(item, dict):
                        parsed = self._parse_date(item.get("tradingDate") or item.get("tradeDate"))
                        if parsed:
                            summary_dates.append(parsed)
            reported_dates = summary_dates
        if not reported_dates:
            raise ProviderContractError(
                "Vietstock live board response did not include a provider trading date; refusing to stamp records with the local date"
            )
        trade_date = max(reported_dates)
        if trade_date > window.end_date:
            raise ProviderContractError(
                f"Vietstock returned future trade date {trade_date} for requested session {window.end_date}"
            )

        for exchange_code, rows in stock_lists.items():
            for row in rows:
                symbol = str(row.get("stockCode") or "").strip().upper()
                if not symbol:
                    continue
                row_date = self._parse_date(row.get("tradingDate") or row.get("tradeDate"))
                record_date = row_date or trade_date
                if record_date > window.end_date:
                    raise ProviderContractError(
                        f"Vietstock quote {symbol} has future trade date {record_date}"
                    )
                fields = self._quote_fields(row, exchange_code, observed_at, zone)
                daily_only = record_date < window.end_date
                fields["daily_only"] = daily_only
                if daily_only:
                    fields["is_final"] = True
                records.append(MarketRecord(
                    kind="quote", provider_code="vietstock", trade_date=record_date,
                    symbol_or_index=symbol, observed_at=observed_at, fields=fields,
                    raw_payload={**row, "source": "banggia.vietstock.vn", "unit_policy": {
                        "price": "SignalR price fields are raw VND; UI displays price divided by 1,000",
                        "volume": "SignalR volume fields are raw shares; UI displays volume divided by 10",
                    }},
                ))

        index_meta = {
            "VN-INDEX": ("VN-Index", "HOSE"),
            "VN30-INDEX": ("VN30", "HOSE"),
            "HNX-INDEX": ("HNX-Index", "HNX"),
            "HNX30-INDEX": ("HNX30", "HNX"),
            "UPCOM-INDEX": ("UPCoM-Index", "UPCOM"),
        }
        for code, summary_key in self.index_keys.items():
            data = index_summary.get(summary_key) if isinstance(index_summary, dict) else None
            if not isinstance(data, dict):
                raise ProviderContractError(f"Vietstock board omitted required index snapshot {code}")
            chart = latest_chart_by_code.get(code, {})
            chart_date = self._parse_date(chart.get("tradingDate"))
            summary_date = self._parse_date(data.get("tradingDate") or data.get("tradeDate"))
            index_date = chart_date or summary_date or trade_date
            if index_date > window.end_date:
                raise ProviderContractError(
                    f"Vietstock index {code} has future trade date {index_date}"
                )
            summary_matches_date = summary_date is None or summary_date == index_date
            close = self._first_number(data, "closeIndex", "indexValue", "lastIndex") if summary_matches_date else None
            if close is None:
                close = self._first_number(chart, "lastIndex")
            prior = self._first_number(data, "priorIndex", "priorCloseIndex", "referenceIndex") if summary_matches_date else None
            change = self._first_number(data, "change") if summary_matches_date else None
            if close is None:
                raise ProviderContractError(f"Vietstock board index {code} has no parseable close value")
            change_points = close - prior if prior is not None else change
            pct_change = self._first_number(data, "perChange", "changePercent", "perchange") if summary_matches_date else None
            if pct_change is None and prior:
                pct_change = (change_points / prior) * 100 if change_points is not None else None
            total_vol = self._first_number(data, "totalVol", "totalVolume") if summary_matches_date else None
            total_val = self._first_number(data, "totalVal", "totalValue") if summary_matches_date else None
            name, exchange = index_meta.get(code, (code, ""))
            fields = {
                "index_value": close,
                "change_points": change_points,
                "change_percent": pct_change,
                "total_volume": int(total_vol) if total_vol is not None else None,
                "turnover_vnd": int(total_val * 1_000_000_000) if total_val is not None else None,
                "exchange_code": exchange,
                "open_points": self._first_number(chart, "openIndex", "openingIndex", "open"),
                "high_points": self._first_number(chart, "highestIndex", "highIndex", "high"),
                "low_points": self._first_number(chart, "lowestIndex", "lowIndex", "low"),
                "daily_only": index_date < window.end_date,
                "is_final": index_date < window.end_date or observed_at.time() >= time(15, 30),
            }
            raw_payload = {
                "index_code": code,
                "index_name": name,
                "summary": data,
                "latest_chart_point": chart,
                "source": "banggia.vietstock.vn",
                "turnover_source_unit": "billion VND as displayed on the public board",
            }
            records.append(MarketRecord(
                kind="index", provider_code="vietstock", trade_date=index_date,
                symbol_or_index=code, observed_at=observed_at, fields=fields,
                raw_payload=raw_payload,
            ))

        return records

    def _validate_board_coverage(
        self,
        stock_lists: dict[str, list[dict[str, Any]]],
        index_summary: Any,
        index_chart: Any,
    ) -> None:
        if not self.config.get("coverage", {}).get("validate_each_returned_trade_date", False):
            return
        symbols_by_exchange = {
            exchange: {
                str(row.get("stockCode") or "").strip().upper()
                for row in rows
                if str(row.get("stockCode") or "").strip()
            }
            for exchange, rows in stock_lists.items()
        }
        actual_exchanges = {code for code, symbols in symbols_by_exchange.items() if symbols}
        chart_rows = index_chart if isinstance(index_chart, dict) else {}
        actual_indices: set[str] = set()
        for code, summary_key in self.index_keys.items():
            summary = index_summary.get(summary_key) if isinstance(index_summary, dict) else None
            summary_has_value = (
                isinstance(summary, dict)
                and self._first_number(summary, "closeIndex", "indexValue", "lastIndex") is not None
            )
            chart_values = chart_rows.get(self.index_chart_keys.get(code, "")) or []
            chart_last = next(
                (item for item in reversed(chart_values) if isinstance(item, dict)),
                None,
            ) if isinstance(chart_values, list) else None
            chart_has_value = (
                isinstance(chart_last, dict)
                and self._first_number(chart_last, "lastIndex", "indexValue", "closeIndex") is not None
                and self._parse_date(chart_last.get("tradingDate")) is not None
            )
            if summary_has_value or chart_has_value:
                actual_indices.add(code)
        missing_exchanges = self.required_exchanges - actual_exchanges
        missing_indices = self.required_indices - actual_indices
        minimum_counts = {
            str(exchange).strip().upper(): int(count)
            for exchange, count in self.config.get("coverage", {}).get("securities", {}).get(
                "minimum_symbols_per_exchange", {}
            ).items()
        }
        undersized_exchanges = {
            exchange: len(symbols_by_exchange.get(exchange, set()))
            for exchange, minimum in minimum_counts.items()
            if len(symbols_by_exchange.get(exchange, set())) < minimum
        }
        if missing_exchanges or missing_indices or undersized_exchanges:
            raise ProviderContractError(
                "Vietstock public board partial coverage: "
                f"missing quote exchanges={sorted(missing_exchanges)}, missing indices={sorted(missing_indices)}, "
                f"undersized exchange symbol lists={undersized_exchanges}"
            )

    @staticmethod
    async def _invoke(socket, method: str, arguments: list[Any]) -> Any:
        invocation_id = f"finsights-{method}-{asyncio.get_running_loop().time():.6f}"
        await socket.send(json.dumps({
            "type": 1,
            "invocationId": invocation_id,
            "target": method,
            "arguments": arguments,
        }, separators=(",", ":")) + "\x1e")
        deadline = asyncio.get_running_loop().time() + 35
        while True:
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                raise ProviderContractError(f"Vietstock SignalR method {method} timed out")
            frame = await asyncio.wait_for(socket.recv(), timeout=remaining)
            if isinstance(frame, bytes):
                frame = frame.decode("utf-8", errors="replace")
            for raw in str(frame).split("\x1e"):
                if not raw:
                    continue
                message = json.loads(raw)
                if message.get("type") == 3 and message.get("invocationId") == invocation_id:
                    if message.get("error"):
                        raise ProviderContractError(f"Vietstock SignalR method {method} failed")
                    return message.get("result")

    @staticmethod
    def _parse_date(value: Any) -> date | None:
        return VietstockHistoryClient._parse_date(value)

    def _quote_fields(self, row: dict[str, Any], exchange_code: str,
                      observed_at: datetime, zone: ZoneInfo) -> dict[str, Any]:
        source_price_unit = float(self.config.get("providers", {}).get("live_board", {}).get(
            "price_multiplier_to_vnd", 1
        ))
        source_volume_unit = float(self.config.get("providers", {}).get("live_board", {}).get(
            "volume_multiplier_to_shares", 1
        ))
        turnover_multiplier = self.config.get("providers", {}).get("live_board", {}).get(
            "turnover_multiplier_to_vnd", 1
        )
        # SignalR returns raw VND and raw shares; the public UI scales these for display.
        def price(*keys: str):
            value = self._first_number(row, *keys)
            return value * source_price_unit if value is not None else None

        def volume(*keys: str):
            value = self._first_number(row, *keys)
            return int(value * source_volume_unit) if value is not None else None

        status = str(row.get("marketState") or row.get("state") or "").strip() or None
        return {
            "exchange_code": exchange_code,
            "security_name": str(row.get("stockName") or "").strip() or None,
            "reference_price_vnd": price("basicPrice"),
            "ceiling_price_vnd": price("ceilingPrice"),
            "floor_price_vnd": price("floorPrice"),
            "last_price_vnd": price("lastPrice", "price"),
            "change_vnd": price("change"),
            "change_percent": self._first_number(row, "perChange", "perchange"),
            "matched_volume": volume("totalVol"),
            "total_volume": volume("totalVol"),
            "total_turnover_vnd": (
                int(value * float(turnover_multiplier))
                if turnover_multiplier is not None
                and (value := self._first_number(row, "totalVal", "totalValue")) is not None
                else None
            ),
            "open_price_vnd": price("openPrice"),
            "high_price_vnd": price("highestPrice", "highPrice"),
            "low_price_vnd": price("lowestPrice", "lowPrice"),
            "average_price_vnd": price("avrPrice", "averagePrice"),
            "foreign_buy_volume": volume("foreignTotalBuyVol"),
            "foreign_sell_volume": volume("foreignTotalSellVol"),
            "bid_price_1_vnd": price("best1Bid"),
            "bid_volume_1": volume("best1BidVol"),
            "bid_price_2_vnd": price("best2Bid"),
            "bid_volume_2": volume("best2BidVol"),
            "bid_price_3_vnd": price("best3Bid"),
            "bid_volume_3": volume("best3BidVol"),
            "ask_price_1_vnd": price("best1Offer"),
            "ask_volume_1": volume("best1OfferVol"),
            "ask_price_2_vnd": price("best2Offer"),
            "ask_volume_2": volume("best2OfferVol"),
            "ask_price_3_vnd": price("best3Offer"),
            "ask_volume_3": volume("best3OfferVol"),
            "market_state": status,
            "is_delayed": False,
            "is_final": observed_at.astimezone(zone).time() >= time(15, 30),
        }

    @staticmethod
    def _first_number(row: dict[str, Any], *keys: str) -> float | None:
        for key in keys:
            value = row.get(key)
            if value is None or value == "":
                continue
            try:
                return float(value)
            except (TypeError, ValueError):
                continue
        return None

