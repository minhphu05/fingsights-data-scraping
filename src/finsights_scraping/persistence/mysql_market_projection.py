from __future__ import annotations

import hashlib
import json
import os
import re
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Engine

from .mysql_engine import create_tls_mysql_engine


PAGE_SIZE = 500
PROJECTION_NAME = "canonical_market_news_v1"


class MarketReadModelPublisher:
    """Idempotently projects Node 2 canonical market/news data to finsights_market."""

    def __init__(self):
        ca_file = os.getenv("MYSQL_NODE_2_TLS_CA_FILE", "")
        self.market_engine = self._engine("MARKET_DATABASE_URL", ca_file, "MYSQL_SCRAPING_APP_PASSWORD")
        self.news_engine = self._engine("NEWS_DATABASE_URL", ca_file, "MYSQL_NEWS_APP_PASSWORD")
        self.target_engine = self._engine(
            "MARKET_READ_MODEL_DATABASE_URL", ca_file, "MYSQL_MARKET_APP_PASSWORD"
        )

    @staticmethod
    def _engine(url_env: str, ca_file: str, password_env: str) -> Engine:
        url = os.getenv(url_env, "").strip()
        if not url:
            raise RuntimeError(f"{url_env} is required for the market read-model projection")
        return create_tls_mysql_engine(url, ca_file, password_env=password_env)

    def close(self) -> None:
        self.market_engine.dispose()
        self.news_engine.dispose()
        self.target_engine.dispose()

    def run(self) -> dict[str, int]:
        instruments = self._sync_instruments()
        quotes = self._sync_quotes()
        candles = self._sync_stock_candles()
        indices = self._sync_indices()
        index_candles = self._sync_index_candles()
        news_count = self._sync_news()
        return {
            "instruments": instruments,
            "quotes": quotes,
            "stock_candles": candles,
            "indices": indices,
            "index_candles": index_candles,
            "news_articles": news_count,
        }

    def _sync_instruments(self) -> int:
        with self.market_engine.connect() as source:
            rows = source.execute(text("""
                SELECT s.symbol, s.security_uid,
                       COALESCE(NULLIF(c.legal_name, ''), NULLIF(s.name, ''), s.symbol) AS name,
                       COALESCE(NULLIF(c.short_name, ''), NULLIF(s.name, ''), s.symbol) AS short_name,
                       industry.name_vi AS sector, e.code AS exchange,
                       (SELECT v.market_cap_vnd FROM market_valuations_daily v
                        WHERE v.security_id=s.id ORDER BY v.trading_date DESC, v.updated_at DESC, v.id DESC LIMIT 1) AS market_cap
                FROM market_securities s
                JOIN market_exchanges e ON e.id=s.exchange_id
                LEFT JOIN market_companies c ON c.id=s.company_id
                LEFT JOIN market_industries industry ON industry.id=c.industry_id
                WHERE s.trading_status <> 'delisted'
                ORDER BY s.symbol
            """)).mappings().all()
        rows = [dict(row) for row in rows]
        symbols = {str(row["symbol"]).upper() for row in rows}
        with self.target_engine.begin() as target:
            existing = {str(row[0]).upper() for row in target.execute(text("SELECT symbol FROM instruments"))}
            stale = sorted(existing - symbols)
            for offset in range(0, len(stale), PAGE_SIZE):
                batch = stale[offset:offset + PAGE_SIZE]
                params = {f"s{i}": value for i, value in enumerate(batch)}
                marks = ",".join(f":{key}" for key in params)
                target.execute(text(f"DELETE FROM news_article_symbols WHERE symbol IN ({marks})"), params)
                target.execute(text(f"DELETE FROM stock_quotes WHERE symbol IN ({marks})"), params)
                target.execute(text(f"DELETE FROM stock_candles WHERE symbol IN ({marks})"), params)
                target.execute(text(f"DELETE FROM instruments WHERE symbol IN ({marks})"), params)
            if rows:
                target.execute(text("""
                    INSERT INTO instruments (symbol, security_uid, name, short_name, sector, exchange, market_cap)
                    VALUES (:symbol, :security_uid, :name, :short_name, :sector, :exchange, :market_cap)
                    ON DUPLICATE KEY UPDATE security_uid=VALUES(security_uid), name=VALUES(name),
                        short_name=VALUES(short_name), sector=VALUES(sector), exchange=VALUES(exchange),
                        market_cap=VALUES(market_cap)
                """), rows)
        return len(rows)

    def _sync_quotes(self) -> int:
        with self.market_engine.connect() as source:
            rows = source.execute(text("""
                SELECT s.symbol,
                       CASE WHEN q.quote_at >= TIMESTAMP(p.trading_date) OR p.id IS NULL
                            THEN q.last_price_vnd ELSE p.close_vnd END AS price,
                       CASE WHEN q.quote_at >= TIMESTAMP(p.trading_date) OR p.id IS NULL
                            THEN q.change_percent ELSE p.change_percent END AS change_percent,
                       CASE WHEN q.quote_at >= TIMESTAMP(p.trading_date) OR p.id IS NULL
                            THEN q.total_volume ELSE p.matched_volume END AS volume,
                       CASE WHEN q.quote_at >= TIMESTAMP(p.trading_date) OR p.id IS NULL
                            THEN q.quote_at ELSE TIMESTAMP(p.trading_date) END AS quoted_at
                FROM market_securities s
                LEFT JOIN market_quotes_latest q ON q.security_id=s.id
                LEFT JOIN market_prices_daily p ON p.id=(
                    SELECT p2.id FROM market_prices_daily p2
                    WHERE p2.security_id=s.id AND p2.is_final=1
                    ORDER BY p2.trading_date DESC, p2.updated_at DESC, p2.id DESC LIMIT 1
                )
                WHERE s.trading_status <> 'delisted' AND (q.security_id IS NOT NULL OR p.id IS NOT NULL)
            """)).mappings().all()
        values = [dict(row) for row in rows]
        with self.target_engine.begin() as target:
            target.execute(text("DELETE FROM stock_quotes"))
            if values:
                target.execute(text("""
                    INSERT INTO stock_quotes (symbol, price, change_percent, volume, quoted_at)
                    VALUES (:symbol, :price, :change_percent, :volume, :quoted_at)
                    ON DUPLICATE KEY UPDATE price=VALUES(price), change_percent=VALUES(change_percent),
                        volume=VALUES(volume)
                """), values)
        return len(values)

    def _sync_stock_candles(self) -> int:
        with self.market_engine.connect() as source:
            rows = source.execute(text("""
                SELECT symbol, trading_date, open_vnd, high_vnd, low_vnd, close_vnd, matched_volume
                FROM (
                    SELECT s.symbol, p.trading_date, p.open_vnd, p.high_vnd, p.low_vnd,
                           p.close_vnd, p.matched_volume,
                           ROW_NUMBER() OVER (PARTITION BY p.security_id, p.trading_date
                             ORDER BY CASE provider.code WHEN 'cophieu68' THEN 0 ELSE 1 END,
                                      p.updated_at DESC, p.id DESC) AS rn
                    FROM market_prices_daily p
                    JOIN market_securities s ON s.id=p.security_id
                    JOIN market_providers provider ON provider.id=p.provider_id
                    WHERE p.is_final=1 AND s.trading_status <> 'delisted'
                ) ranked
                WHERE rn=1
            """)).mappings().all()
        values = [dict(row) for row in rows]
        with self.target_engine.begin() as target:
            if values:
                target.execute(text("""
                    INSERT INTO stock_candles
                        (symbol, candle_at, open_price, high_price, low_price, close_price, volume)
                    VALUES (:symbol, :trading_date, :open_vnd, :high_vnd, :low_vnd, :close_vnd, :matched_volume)
                    ON DUPLICATE KEY UPDATE open_price=VALUES(open_price), high_price=VALUES(high_price),
                        low_price=VALUES(low_price), close_price=VALUES(close_price), volume=VALUES(volume)
                """), values)
        return len(values)

    def _sync_indices(self) -> int:
        with self.market_engine.connect() as source:
            rows = source.execute(text("""
                SELECT idx.code AS symbol, idx.name,
                    COALESCE((SELECT snap.index_value FROM market_index_snapshots snap
                              WHERE snap.index_id=idx.id ORDER BY snap.observed_at DESC, snap.captured_at DESC LIMIT 1),
                             (SELECT daily.close_points FROM market_index_prices_daily daily
                              WHERE daily.index_id=idx.id ORDER BY daily.trading_date DESC, daily.updated_at DESC, daily.id DESC LIMIT 1)) AS value,
                    COALESCE((SELECT snap.change_points FROM market_index_snapshots snap
                              WHERE snap.index_id=idx.id ORDER BY snap.observed_at DESC, snap.captured_at DESC LIMIT 1),
                             (SELECT daily.change_points FROM market_index_prices_daily daily
                              WHERE daily.index_id=idx.id ORDER BY daily.trading_date DESC, daily.updated_at DESC, daily.id DESC LIMIT 1)) AS change_value,
                    COALESCE((SELECT snap.change_percent FROM market_index_snapshots snap
                              WHERE snap.index_id=idx.id ORDER BY snap.observed_at DESC, snap.captured_at DESC LIMIT 1),
                             (SELECT daily.change_percent FROM market_index_prices_daily daily
                              WHERE daily.index_id=idx.id ORDER BY daily.trading_date DESC, daily.updated_at DESC, daily.id DESC LIMIT 1)) AS change_percent,
                    exchange.code AS exchange,
                    COALESCE((SELECT snap.total_volume FROM market_index_snapshots snap
                              WHERE snap.index_id=idx.id ORDER BY snap.observed_at DESC, snap.captured_at DESC LIMIT 1),
                             (SELECT daily.total_volume FROM market_index_prices_daily daily
                              WHERE daily.index_id=idx.id ORDER BY daily.trading_date DESC, daily.updated_at DESC, daily.id DESC LIMIT 1)) AS volume,
                    COALESCE((SELECT snap.observed_at FROM market_index_snapshots snap
                              WHERE snap.index_id=idx.id ORDER BY snap.observed_at DESC, snap.captured_at DESC LIMIT 1),
                             (SELECT TIMESTAMP(daily.trading_date) FROM market_index_prices_daily daily
                              WHERE daily.index_id=idx.id ORDER BY daily.trading_date DESC, daily.updated_at DESC, daily.id DESC LIMIT 1)) AS quoted_at,
                    idx.family_code, idx.index_kind, idx.market_scope, idx.collection_status
                FROM market_indices idx
                LEFT JOIN market_exchanges exchange ON exchange.id=idx.exchange_id
                WHERE idx.is_active=1
            """)).mappings().all()
        values = [dict(row) for row in rows]
        with self.target_engine.begin() as target:
            desired_symbols = {str(row["symbol"]) for row in values}
            existing_symbols = {str(row[0]) for row in target.execute(text("SELECT symbol FROM market_indices"))}
            stale = sorted(existing_symbols - desired_symbols)
            for offset in range(0, len(stale), PAGE_SIZE):
                batch = stale[offset:offset + PAGE_SIZE]
                params = {f"s{i}": value for i, value in enumerate(batch)}
                marks = ",".join(f":{key}" for key in params)
                target.execute(text(f"DELETE FROM market_index_candles WHERE symbol IN ({marks})"), params)
                target.execute(text(f"DELETE FROM market_indices WHERE symbol IN ({marks})"), params)
            if values:
                target.execute(text("""
                    INSERT INTO market_indices
                        (symbol, name, value, change_value, change_percent, exchange, volume, quoted_at,
                         family_code, index_kind, market_scope, collection_status)
                    VALUES (:symbol, :name, :value, :change_value, :change_percent, :exchange, :volume, :quoted_at,
                            :family_code, :index_kind, :market_scope, :collection_status)
                    ON DUPLICATE KEY UPDATE name=VALUES(name), value=VALUES(value),
                        change_value=VALUES(change_value), change_percent=VALUES(change_percent),
                        exchange=VALUES(exchange), volume=VALUES(volume), quoted_at=VALUES(quoted_at),
                        family_code=VALUES(family_code), index_kind=VALUES(index_kind),
                        market_scope=VALUES(market_scope), collection_status=VALUES(collection_status)
                """), values)
        return len(values)

    def _sync_index_candles(self) -> int:
        with self.market_engine.connect() as source:
            rows = source.execute(text("""
                SELECT idx.code AS symbol, daily.trading_date,
                       COALESCE(MAX(CASE WHEN provider.code='hnx_statistics' THEN daily.open_points END),
                                MAX(CASE WHEN provider.code='vietstock_index_history' THEN daily.open_points END),
                                MAX(CASE WHEN provider.code='cophieu68' THEN daily.open_points END),
                                MAX(CASE WHEN provider.code='vietstock' THEN daily.open_points END),
                                MAX(daily.open_points)) AS open_points,
                       COALESCE(MAX(CASE WHEN provider.code='hnx_statistics' THEN daily.high_points END),
                                MAX(CASE WHEN provider.code='vietstock_index_history' THEN daily.high_points END),
                                MAX(CASE WHEN provider.code='cophieu68' THEN daily.high_points END),
                                MAX(CASE WHEN provider.code='vietstock' THEN daily.high_points END),
                                MAX(daily.high_points)) AS high_points,
                       COALESCE(MAX(CASE WHEN provider.code='hnx_statistics' THEN daily.low_points END),
                                MAX(CASE WHEN provider.code='vietstock_index_history' THEN daily.low_points END),
                                MAX(CASE WHEN provider.code='cophieu68' THEN daily.low_points END),
                                MAX(CASE WHEN provider.code='vietstock' THEN daily.low_points END),
                                MAX(daily.low_points)) AS low_points,
                       COALESCE(MAX(CASE WHEN provider.code='hnx_statistics' THEN daily.close_points END),
                                MAX(CASE WHEN provider.code='vietstock_index_history' THEN daily.close_points END),
                                MAX(CASE WHEN provider.code='cophieu68' THEN daily.close_points END),
                                MAX(CASE WHEN provider.code='vietstock' THEN daily.close_points END),
                                MAX(daily.close_points)) AS close_points,
                       COALESCE(MAX(CASE WHEN provider.code='hnx_statistics' THEN daily.change_points END),
                                MAX(CASE WHEN provider.code='vietstock_index_history' THEN daily.change_points END),
                                MAX(CASE WHEN provider.code='cophieu68' THEN daily.change_points END),
                                MAX(CASE WHEN provider.code='vietstock' THEN daily.change_points END),
                                MAX(daily.change_points)) AS change_points,
                       COALESCE(MAX(CASE WHEN provider.code='hnx_statistics' THEN daily.change_percent END),
                                MAX(CASE WHEN provider.code='vietstock_index_history' THEN daily.change_percent END),
                                MAX(CASE WHEN provider.code='cophieu68' THEN daily.change_percent END),
                                MAX(CASE WHEN provider.code='vietstock' THEN daily.change_percent END),
                                MAX(daily.change_percent)) AS change_percent,
                       COALESCE(MAX(CASE WHEN provider.code='vietstock_index_history' THEN daily.total_volume END),
                                MAX(CASE WHEN provider.code='hnx_statistics' THEN daily.total_volume END),
                                MAX(CASE WHEN provider.code='cophieu68' THEN daily.total_volume END),
                                MAX(CASE WHEN provider.code='vietstock' THEN daily.total_volume END),
                                MAX(daily.total_volume)) AS total_volume,
                       COALESCE(MAX(CASE WHEN provider.code='hnx_statistics' THEN daily.turnover_vnd END),
                                MAX(CASE WHEN provider.code='vietstock' THEN daily.turnover_vnd END),
                                MAX(daily.turnover_vnd)) AS turnover_vnd,
                       COALESCE(MAX(CASE WHEN provider.code='hnx_statistics' THEN daily.previous_close_points END),
                                MAX(CASE WHEN provider.code='vietstock_index_history' THEN daily.previous_close_points END),
                                MAX(CASE WHEN provider.code='cophieu68' THEN daily.previous_close_points END),
                                MAX(CASE WHEN provider.code='vietstock' THEN daily.previous_close_points END),
                                MAX(daily.previous_close_points)) AS previous_close_points,
                       MAX(daily.advances_count) AS advances_count,
                       MAX(daily.unchanged_count) AS unchanged_count,
                       MAX(daily.declines_count) AS declines_count,
                       MAX(daily.ceiling_count) AS ceiling_count,
                       MAX(daily.floor_count) AS floor_count,
                       MAX(daily.total_constituents) AS total_constituents,
                       MAX(daily.total_trade_count) AS total_trade_count,
                       MAX(daily.matched_volume) AS matched_volume,
                       MAX(daily.matched_value_vnd) AS matched_value_vnd,
                       MAX(daily.put_through_volume) AS put_through_volume,
                       MAX(daily.put_through_value_vnd) AS put_through_value_vnd,
                       MAX(daily.foreign_buy_volume) AS foreign_buy_volume,
                       MAX(daily.foreign_sell_volume) AS foreign_sell_volume,
                       MAX(daily.foreign_buy_value_vnd) AS foreign_buy_value_vnd,
                       MAX(daily.foreign_sell_value_vnd) AS foreign_sell_value_vnd,
                       COALESCE(MAX(CASE WHEN provider.code='hnx_statistics' THEN daily.source_url END),
                                MAX(CASE WHEN provider.code='vietstock_index_history' THEN daily.source_url END),
                                MAX(CASE WHEN provider.code='cophieu68' THEN daily.source_url END),
                                MAX(CASE WHEN provider.code='vietstock' THEN daily.source_url END),
                                MAX(daily.source_url)) AS source_url,
                       CASE WHEN COUNT(DISTINCT provider.code) > 1 THEN 'merged_sources'
                            ELSE MAX(daily.data_quality) END AS data_quality,
                       MAX(daily.is_final) AS is_final
                FROM market_index_prices_daily daily
                JOIN market_indices idx ON idx.id=daily.index_id
                JOIN market_providers provider ON provider.id=daily.provider_id
                WHERE idx.is_active=1
                GROUP BY idx.code, daily.trading_date
            """)).mappings().all()
        values = [dict(row) for row in rows]
        with self.target_engine.begin() as target:
            if values:
                target.execute(text("""
                    INSERT INTO market_index_candles
                        (symbol, candle_at, open_value, high_value, low_value, close_value,
                         change_value, change_percent, volume, turnover, previous_close_points,
                         advances_count, unchanged_count, declines_count, ceiling_count, floor_count,
                         total_constituents, total_trade_count, matched_volume, matched_value_vnd,
                         put_through_volume, put_through_value_vnd, foreign_buy_volume, foreign_sell_volume,
                         foreign_buy_value_vnd, foreign_sell_value_vnd, source_url, data_quality, is_final)
                    VALUES (:symbol, :trading_date, :open_points, :high_points, :low_points,
                            :close_points, :change_points, :change_percent, :total_volume, :turnover_vnd,
                            :previous_close_points, :advances_count, :unchanged_count, :declines_count,
                            :ceiling_count, :floor_count, :total_constituents, :total_trade_count,
                            :matched_volume, :matched_value_vnd, :put_through_volume, :put_through_value_vnd,
                            :foreign_buy_volume, :foreign_sell_volume, :foreign_buy_value_vnd,
                            :foreign_sell_value_vnd, :source_url, :data_quality, :is_final)
                    ON DUPLICATE KEY UPDATE open_value=VALUES(open_value), high_value=VALUES(high_value),
                        low_value=VALUES(low_value), close_value=VALUES(close_value),
                        change_value=VALUES(change_value), change_percent=VALUES(change_percent),
                        volume=VALUES(volume), turnover=VALUES(turnover),
                        previous_close_points=VALUES(previous_close_points), advances_count=VALUES(advances_count),
                        unchanged_count=VALUES(unchanged_count), declines_count=VALUES(declines_count),
                        ceiling_count=VALUES(ceiling_count), floor_count=VALUES(floor_count),
                        total_constituents=VALUES(total_constituents), total_trade_count=VALUES(total_trade_count),
                        matched_volume=VALUES(matched_volume), matched_value_vnd=VALUES(matched_value_vnd),
                        put_through_volume=VALUES(put_through_volume), put_through_value_vnd=VALUES(put_through_value_vnd),
                        foreign_buy_volume=VALUES(foreign_buy_volume), foreign_sell_volume=VALUES(foreign_sell_volume),
                        foreign_buy_value_vnd=VALUES(foreign_buy_value_vnd), foreign_sell_value_vnd=VALUES(foreign_sell_value_vnd),
                        source_url=VALUES(source_url), data_quality=VALUES(data_quality), is_final=VALUES(is_final)
                """), values)
        return len(values)

    def _sync_news(self) -> int:
        with self.target_engine.connect() as target:
            state = target.execute(text("""
                SELECT last_news_synced_at FROM market_projection_state WHERE projection_name=:name
            """), {"name": PROJECTION_NAME}).scalar_one_or_none()
        full_sync = state is None
        since = state
        run_started = datetime.now(timezone.utc).replace(tzinfo=None)
        last_id = 0
        processed = 0
        while True:
            conditions = "" if full_sync else """
                AND (a.updated_at >= :since OR q.updated_at >= :since OR content.updated_at >= :since
                     OR EXISTS (SELECT 1 FROM news_article_content_blocks changed_block
                                WHERE changed_block.article_id=a.id AND changed_block.created_at >= :since))
            """
            bind: dict[str, Any] = {"last_id": last_id, "limit": PAGE_SIZE}
            if not full_sync:
                bind["since"] = since
            with self.news_engine.connect() as source:
                article_ids = source.execute(text(f"""
                    SELECT a.id FROM news_articles a
                    LEFT JOIN news_article_quality q ON q.article_id=a.id
                    LEFT JOIN news_article_contents content ON content.article_id=a.id
                    WHERE a.id > :last_id {conditions}
                    ORDER BY a.id LIMIT :limit
                """), bind).scalars().all()
                if not article_ids:
                    break
                last_id = int(article_ids[-1])
                id_values = {f"id{i}": int(value) for i, value in enumerate(article_ids)}
                id_marks = ",".join(f":{key}" for key in id_values)
                article_rows = source.execute(text(f"""
                    SELECT a.id, a.article_uid, a.slug, a.title, a.summary, a.excerpt,
                           a.original_section, a.canonical_url, a.published_at,
                           a.cover_image_url, a.article_status, pub.code AS publisher_code,
                           pub.name AS publisher_name, pub.content_rights,
                           q.publication_decision, q.manual_label,
                           (SELECT cat.name FROM news_article_categories ac
                            JOIN news_categories cat ON cat.id=ac.category_id
                            WHERE ac.article_id=a.id AND ac.is_primary=1 LIMIT 1) AS category,
                           content.body_plaintext
                    FROM news_articles a
                    JOIN news_publishers pub ON pub.id=a.publisher_id
                    LEFT JOIN news_article_quality q ON q.article_id=a.id
                    LEFT JOIN news_article_contents content ON content.article_id=a.id
                    WHERE a.id IN ({id_marks}) ORDER BY a.id
                """), id_values).mappings().all()
                block_rows = source.execute(text(f"""
                    SELECT b.article_id, b.block_order, b.block_type, b.text_content,
                           b.table_payload_json, m.original_url AS media_url,
                           m.alt_text, m.caption
                    FROM news_article_content_blocks b
                    LEFT JOIN news_article_media m ON m.id=b.media_id
                    WHERE b.article_id IN ({id_marks}) ORDER BY b.article_id, b.block_order
                """), id_values).mappings().all()
                symbol_rows = source.execute(text(f"""
                    SELECT article_id, symbol_at_publication FROM news_article_securities
                    WHERE article_id IN ({id_marks}) AND review_status <> 'rejected'
                """), id_values).mappings().all()

            blocks_by_article: dict[int, list[dict[str, Any]]] = {}
            for row in block_rows:
                blocks_by_article.setdefault(int(row["article_id"]), []).append(dict(row))
            symbols_by_article: dict[int, set[str]] = {}
            for row in symbol_rows:
                symbol = str(row["symbol_at_publication"] or "").strip().upper()
                if symbol:
                    symbols_by_article.setdefault(int(row["article_id"]), set()).add(symbol)
            eligible: list[dict[str, Any]] = []
            delete_uids: list[str] = []
            for raw in article_rows:
                article = dict(raw)
                processed += 1
                allowed = (
                    str(article.get("article_status") or "").lower() == "published"
                    and (
                        str(article.get("publication_decision") or "").lower() == "publish"
                        or str(article.get("manual_label") or "").lower() == "financial"
                    )
                )
                if not allowed:
                    delete_uids.append(str(article["article_uid"]))
                    continue
                rights = str(article.get("content_rights") or "").lower()
                article["body_markdown"] = self._body_markdown(
                    blocks_by_article.get(int(article["id"]), []), article.get("body_plaintext")
                ) if rights == "licensed_full_text" else ""
                article["slug"] = self._stable_slug(
                    str(article.get("publisher_code") or "source"),
                    str(article.get("slug") or ""), str(article.get("canonical_url") or ""),
                    str(article.get("article_uid") or ""),
                )
                article["description"] = article.get("summary") or article.get("excerpt")
                article["category"] = article.get("category") or article.get("original_section") or "Tin tức"
                article["image_url"] = article.get("cover_image_url")
                article["source_name"] = article.get("publisher_name")
                article["source_url"] = article.get("canonical_url")
                article["symbols"] = symbols_by_article.get(int(article["id"]), set())
                eligible.append(article)

            with self.target_engine.begin() as target:
                for offset in range(0, len(delete_uids), PAGE_SIZE):
                    batch = delete_uids[offset:offset + PAGE_SIZE]
                    params = {f"u{i}": uid for i, uid in enumerate(batch)}
                    marks = ",".join(f":{key}" for key in params)
                    target.execute(text(f"""
                        DELETE symbol_rows FROM news_article_symbols symbol_rows
                        JOIN news_articles article ON article.id=symbol_rows.article_id
                        WHERE article.article_uid IN ({marks})
                    """), params)
                    target.execute(text(f"DELETE FROM news_articles WHERE article_uid IN ({marks})"), params)
                if eligible:
                    target.execute(text("""
                        INSERT INTO news_articles
                            (article_uid, slug, title, description, category, image_url,
                             source_name, source_url, published_at, body_markdown)
                        VALUES (:article_uid, :slug, :title, :description, :category, :image_url,
                                :source_name, :source_url, :published_at, :body_markdown)
                        ON DUPLICATE KEY UPDATE slug=VALUES(slug), title=VALUES(title),
                            description=VALUES(description), category=VALUES(category), image_url=VALUES(image_url),
                            source_name=VALUES(source_name), source_url=VALUES(source_url),
                            published_at=VALUES(published_at), body_markdown=VALUES(body_markdown)
                    """), eligible)
                    uids = [str(row["article_uid"]) for row in eligible]
                    uid_params = {f"u{i}": uid for i, uid in enumerate(uids)}
                    uid_marks = ",".join(f":{key}" for key in uid_params)
                    projected = target.execute(text(f"""
                        SELECT id, article_uid FROM news_articles WHERE article_uid IN ({uid_marks})
                    """), uid_params).mappings().all()
                    id_by_uid = {str(row["article_uid"]): int(row["id"]) for row in projected}
                    instrument_symbols = {
                        str(row[0]).upper()
                        for row in target.execute(text("SELECT symbol FROM instruments"))
                    }
                    target_rows = []
                    article_ids_to_replace = []
                    for article in eligible:
                        article_id = id_by_uid.get(str(article["article_uid"]))
                        if article_id is None:
                            continue
                        article_ids_to_replace.append(article_id)
                        for symbol in sorted(article["symbols"] & instrument_symbols):
                            target_rows.append({"article_id": article_id, "symbol": symbol})
                    for offset in range(0, len(article_ids_to_replace), PAGE_SIZE):
                        ids = article_ids_to_replace[offset:offset + PAGE_SIZE]
                        params = {f"a{i}": value for i, value in enumerate(ids)}
                        marks = ",".join(f":{key}" for key in params)
                        target.execute(text(f"DELETE FROM news_article_symbols WHERE article_id IN ({marks})"), params)
                    if target_rows:
                        target.execute(text("""
                            INSERT INTO news_article_symbols (article_id, symbol)
                            VALUES (:article_id, :symbol)
                            ON DUPLICATE KEY UPDATE symbol=VALUES(symbol)
                        """), target_rows)

        with self.target_engine.begin() as target:
            target.execute(text("""
                INSERT INTO market_projection_state (projection_name, last_news_synced_at, updated_at)
                VALUES (:name, :synced_at, CURRENT_TIMESTAMP(3))
                ON DUPLICATE KEY UPDATE last_news_synced_at=VALUES(last_news_synced_at),
                    updated_at=CURRENT_TIMESTAMP(3)
            """), {"name": PROJECTION_NAME, "synced_at": run_started})
        return processed

    @staticmethod
    def _stable_slug(publisher: str, source_slug: str, url: str, article_uid: str) -> str:
        base = re.sub(r"[^a-zA-Z0-9-]+", "-", source_slug.lower()).strip("-")
        if not base:
            base = hashlib.sha256(url.encode("utf-8")).hexdigest()[:24]
        suffix = hashlib.sha256(article_uid.encode("utf-8")).hexdigest()[:8]
        slug = f"{publisher.lower()}-{base}-{suffix}"
        return slug[:320]

    @classmethod
    def _body_markdown(cls, blocks: list[dict[str, Any]], fallback: Any) -> str:
        lines: list[str] = []
        for block in blocks:
            kind = str(block.get("block_type") or "paragraph").lower()
            content = str(block.get("text_content") or "").strip()
            if kind in {"image", "media"} or block.get("media_url"):
                url = str(block.get("media_url") or "").strip()
                alt = str(block.get("alt_text") or "image").replace("]", "")
                caption = str(block.get("caption") or "").strip()
                if url:
                    lines.append(f"![{alt}]({url})")
                if caption:
                    lines.append(caption)
            elif kind == "table":
                table = block.get("table_payload_json")
                if isinstance(table, str):
                    try:
                        table = json.loads(table)
                    except json.JSONDecodeError:
                        pass
                lines.append(cls._table_markdown(table, content))
            elif content:
                if kind in {"heading", "title", "subheading"}:
                    lines.append(f"### {content}")
                elif kind in {"list_item", "bullet"}:
                    lines.append(f"- {content}")
                else:
                    lines.append(content)
            if lines and lines[-1] != "":
                lines.append("")
        result = "\n".join(lines).strip()
        return result or str(fallback or "").strip()

    @staticmethod
    def _table_markdown(payload: Any, fallback: str) -> str:
        if isinstance(payload, dict):
            columns = payload.get("columns") or payload.get("headers")
            rows = payload.get("rows") or payload.get("data")
            if isinstance(columns, list) and isinstance(rows, list):
                clean = lambda cell: str(cell if cell is not None else "").replace("|", "\\|").replace("\n", " ")
                header = "| " + " | ".join(clean(value) for value in columns) + " |"
                rule = "| " + " | ".join("---" for _ in columns) + " |"
                body = []
                for row in rows:
                    values = row if isinstance(row, (list, tuple)) else [row.get(col, "") for col in columns] if isinstance(row, dict) else [row]
                    body.append("| " + " | ".join(clean(value) for value in values) + " |")
                return "\n".join([header, rule, *body])
            return "```json\n" + json.dumps(payload, ensure_ascii=False, default=str) + "\n```"
        if isinstance(payload, list):
            return "```json\n" + json.dumps(payload, ensure_ascii=False, default=str) + "\n```"
        return str(fallback or "").strip()
