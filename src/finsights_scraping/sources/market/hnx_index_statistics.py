from __future__ import annotations

from datetime import date, datetime, time
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from io import BytesIO
import re
import time as time_module
from typing import Any
from zoneinfo import ZoneInfo

import httpx
import pdfplumber

from ...domain.models import MarketRecord
from ...domain.windows import DateWindow


class HnxIndexReportError(RuntimeError):
    pass


class HnxIndexStatisticsClient:
    """Downloads official HNX daily index-statistics PDFs for an inclusive date range."""

    TIMEZONE = ZoneInfo("Asia/Ho_Chi_Minh")
    COLUMNS = (
        "open_points", "high_points", "low_points", "close_points",
        "change_points", "change_percent", "total_volume", "turnover_vnd",
    )

    def __init__(self, config: dict[str, Any], index_universe: list[dict[str, Any]]):
        self.config = config
        self.index_universe = [item for item in index_universe if item.get("hnx_report_name")]
        self.aliases: dict[str, dict[str, Any]] = {}
        for item in self.index_universe:
            names = [item["hnx_report_name"], *item.get("hnx_report_aliases", [])]
            for name in names:
                self.aliases[_normalize_name(str(name))] = item
        self.request_interval_seconds = float(config.get("request_interval_seconds", 0.2))
        self.timeout_seconds = float(config.get("timeout_seconds", 30))
        self.fetch_attempts: list[dict[str, Any]] = []
        self.no_report_dates: list[str] = []
        self.unparsed_report_dates: list[dict[str, str]] = []
        self._last_request_at = 0.0

    def collect(self, window: DateWindow) -> list[MarketRecord]:
        records: list[MarketRecord] = []
        headers = {"User-Agent": "FinsightsDataCollector/1.0 (+https://github.com/minhphu05/finsights-data-scraping)",
                   "Accept": "application/pdf,application/octet-stream;q=0.9,*/*;q=0.8"}
        with httpx.Client(timeout=httpx.Timeout(self.timeout_seconds), follow_redirects=True, headers=headers) as client:
            current = window.start_date
            while current <= window.end_date:
                # Reports are published only for exchange trading days.
                if current.weekday() < 5:
                    records.extend(self._collect_day(client, current))
                current = date.fromordinal(current.toordinal() + 1)
        if not records and window.start_date != window.end_date:
            raise HnxIndexReportError(
                f"HNX returned no index rows in {window.start_date}..{window.end_date}"
            )
        return records

    def _collect_day(self, client: httpx.Client, trading_date: date) -> list[MarketRecord]:
        yyyymmdd = trading_date.strftime("%Y%m%d")
        url = str(self.config["report_url_template"]).format(yyyymmdd=yyyymmdd)
        elapsed = time_module.monotonic() - self._last_request_at
        if self._last_request_at and elapsed < self.request_interval_seconds:
            time_module.sleep(self.request_interval_seconds - elapsed)
        requested_at = datetime.now(self.TIMEZONE).replace(tzinfo=None)
        started = time_module.monotonic()
        try:
            response = client.get(url)
            self._last_request_at = time_module.monotonic()
            if response.status_code in {403, 404}:
                self.no_report_dates.append(trading_date.isoformat())
                self.fetch_attempts.append({
                    "url": str(response.url), "resource_kind": "daily_index_pdf",
                    "requested_at": requested_at, "completed_at": datetime.now(self.TIMEZONE).replace(tzinfo=None),
                    "http_status": response.status_code, "content_type": response.headers.get("content-type"),
                    "size_bytes": len(response.content), "duration_ms": round((time_module.monotonic() - started) * 1000),
                    "outcome": "NO_REPORT", "error_message": "No HNX report published for this calendar date",
                })
                return []
            response.raise_for_status()
            body = response.content
            if not body.startswith(b"%PDF"):
                raise HnxIndexReportError(f"HNX returned a non-PDF response for {trading_date}: {response.headers.get('content-type')}")
            try:
                rows = self._parse_pdf(body, trading_date, str(response.url))
            except HnxIndexReportError as exc:
                # Preserve the rest of the date range when one published PDF
                # changes layout. The exact failure is recorded in run audit.
                self.unparsed_report_dates.append({
                    "date": trading_date.isoformat(), "error": str(exc)[:1200],
                })
                self.fetch_attempts.append({
                    "url": str(response.url), "resource_kind": "daily_index_pdf",
                    "requested_at": requested_at, "completed_at": datetime.now(self.TIMEZONE).replace(tzinfo=None),
                    "http_status": response.status_code, "content_type": response.headers.get("content-type"),
                    "size_bytes": len(body), "response_sha256": sha256(body).hexdigest(),
                    "duration_ms": round((time_module.monotonic() - started) * 1000),
                    "outcome": "UNPARSED_REPORT", "error_type": type(exc).__name__,
                    "error_message": str(exc)[:2000],
                })
                return []
            self.fetch_attempts.append({
                "url": str(response.url), "resource_kind": "daily_index_pdf",
                "requested_at": requested_at, "completed_at": datetime.now(self.TIMEZONE).replace(tzinfo=None),
                "http_status": response.status_code, "content_type": response.headers.get("content-type"),
                "size_bytes": len(body), "response_sha256": sha256(body).hexdigest(),
                "duration_ms": round((time_module.monotonic() - started) * 1000), "outcome": "SUCCESS",
            })
            return rows
        except Exception as exc:
            self.fetch_attempts.append({
                "url": url, "resource_kind": "daily_index_pdf",
                "requested_at": requested_at, "completed_at": datetime.now(self.TIMEZONE).replace(tzinfo=None),
                "http_status": getattr(getattr(exc, "response", None), "status_code", None),
                "duration_ms": round((time_module.monotonic() - started) * 1000), "outcome": "FAILED",
                "error_type": type(exc).__name__, "error_message": str(exc)[:2000],
            })
            raise

    def _parse_pdf(self, body: bytes, trading_date: date, source_url: str) -> list[MarketRecord]:
        records: list[MarketRecord] = []
        try:
            pdf = pdfplumber.open(BytesIO(body))
        except Exception as exc:
            raise HnxIndexReportError(f"Could not open HNX PDF for {trading_date}: {exc}") from exc
        with pdf:
            all_text = "\n".join(page.extract_text() or "" for page in pdf.pages)
            report_dates = _report_dates(all_text)
            if report_dates and trading_date not in report_dates:
                raise HnxIndexReportError(
                    f"HNX PDF date {report_dates[0]} does not match requested date {trading_date}"
                )
            for page in pdf.pages:
                for table in page.extract_tables() or []:
                    for row in table:
                        record = self._row_to_record(row, trading_date, source_url, sha256(body).hexdigest())
                        if record is not None:
                            records.append(record)
        if not records:
            raise HnxIndexReportError(f"HNX PDF for {trading_date} contained no recognized index rows")
        # A PDF can expose the same row through more than one extracted table region.
        return list({record.symbol_or_index: record for record in records}.values())

    def _row_to_record(self, row: list[Any], trading_date: date, source_url: str, pdf_hash: str) -> MarketRecord | None:
        cells = [re.sub(r"\s+", " ", str(cell or "")).strip() for cell in row]
        if not cells:
            return None
        label_index = None
        definition = None
        for index, cell in enumerate(cells):
            candidate = self.aliases.get(_normalize_name(cell))
            if candidate:
                label_index, definition = index, candidate
                break
        if definition is None or label_index is None:
            return None
        # Keep empty cells in place: some official PDFs publish only Close,
        # Change, %, volume and value, with Open/High/Low blank. Filtering
        # blanks shifts the columns and makes an otherwise useful row invalid.
        numeric_cells = cells[label_index + 1:]
        if len(numeric_cells) < 8:
            return None
        numeric_values = [
            _parse_source_number(cell, integer=(offset >= 6))
            for offset, cell in enumerate(numeric_cells[:8])
        ]
        values = dict(zip(self.COLUMNS, numeric_values))
        close = values.get("close_points")
        if close is None:
            return None
        previous_close = (
            close - values["change_points"]
            if values.get("change_points") is not None else None
        )
        raw_metrics = {
            "open_points": (values["open_points"], "points"),
            "high_points": (values["high_points"], "points"),
            "low_points": (values["low_points"], "points"),
            "close_points": (close, "points"),
            "change_points": (values["change_points"], "points"),
            "previous_close_points": (previous_close, "points"),
            "change_percent": (values["change_percent"], "percent"),
            "total_volume": (values["total_volume"], "shares"),
            "turnover_vnd": (values["turnover_vnd"], "VND"),
        }
        metrics = {
            code: {
                "value": value, "unit": unit,
                "label": code.replace("_", " ").title(),
                "origin": "derived" if code == "previous_close_points" else "source",
            }
            for code, (value, unit) in raw_metrics.items() if value is not None
        }
        fields = {
            "daily_only": True,
            "is_final": True,
            "data_quality": (
                "source_partial_ohlc"
                if any(values.get(field) is None for field in ("open_points", "high_points", "low_points"))
                else "source_reported"
            ),
            "index_name": definition["name"],
            "exchange_code": definition["exchange_code"],
            "family_code": definition.get("family_code"),
            "index_kind": definition.get("index_kind", "price"),
            "market_scope": definition.get("market_scope"),
            "collection_status": "history_available",
            "provider_index_code": cells[label_index],
            "provider_index_name": cells[label_index],
            "index_value": close,
            "open_points": values.get("open_points"),
            "high_points": values.get("high_points"),
            "low_points": values.get("low_points"),
            "change_points": values.get("change_points"),
            "previous_close_points": previous_close,
            "change_percent": values.get("change_percent"),
            "total_volume": values.get("total_volume"),
            "turnover_vnd": values.get("turnover_vnd"),
            "metrics": metrics,
            "source_url": source_url,
        }
        observed_at = datetime.combine(trading_date, time(16, 0), self.TIMEZONE)
        return MarketRecord(
            kind="index", provider_code="hnx_statistics", trade_date=trading_date,
            symbol_or_index=str(definition["code"]), observed_at=observed_at,
            fields=fields,
            raw_payload={
                "source_url": source_url,
                "pdf_sha256": pdf_hash,
                "report_date": trading_date.isoformat(),
                "provider_index_name": cells[label_index],
                "source_row": cells,
                "source_units": {"volume": "shares", "value": "VND", "round_lot_only": True},
                "partial_ohlc": any(values.get(field) is None for field in ("open_points", "high_points", "low_points")),
            },
        )


def _normalize_name(value: str) -> str:
    return re.sub(r"\s+", " ", value.replace("\n", " ").strip()).casefold()


def _parse_source_number(value: str, *, integer: bool = False) -> Decimal | int | None:
    raw = str(value or "").strip().replace("\xa0", " ")
    if not raw or raw in {"-", "—", "–", "N/A"}:
        return None
    raw = raw.replace(",", "").replace(" ", "").replace("%", "")
    if not re.fullmatch(r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)", raw):
        return None
    try:
        number = Decimal(raw)
        return int(number) if integer else number
    except (InvalidOperation, ValueError):
        return None


def _report_dates(text: str) -> list[date]:
    dates = []
    for match in re.finditer(r"\b(\d{1,2})[/-](\d{1,2})[/-](20\d{2})\b", text):
        try:
            dates.append(date(int(match.group(3)), int(match.group(2)), int(match.group(1))))
        except ValueError:
            continue
    return dates
