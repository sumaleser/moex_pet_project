import requests
import json
import time
import os
import csv
import logging
from dotenv import load_dotenv
from datetime import datetime
from typing import List, Dict, Optional, Any

# Для Greenplum
import psycopg2
from psycopg2.extras import execute_values

# ========== LOGGING SETUP ==========
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class MOEXParser:
    def __init__(self, save_dir: Optional[str] = None, gp_config: Optional[Dict] = None):
        self.base_url = "https://iss.moex.com/iss"
        self.save_dir = save_dir or os.path.join(
            os.path.dirname(os.path.abspath(__file__)), "moex_data"
        )
        
        if not os.path.exists(self.save_dir):
            os.makedirs(self.save_dir)
            logger.info(f"Created directory: {self.save_dir}")
        logger.info(f"Data will be saved to: {self.save_dir}")
        
        # Greenplum connection
        self.gp_conn = None
        if gp_config:
            try:
                self.gp_conn = psycopg2.connect(**gp_config)
                self.gp_conn.autocommit = False
                logger.info("Connected to Greenplum")
            except Exception as e:
                logger.error(f"Failed to connect to Greenplum: {e}")
                self.gp_conn = None
        else:
            logger.info("No Greenplum config provided, skipping DB load")

    def _fetch_with_retry(
        self, url: str, params: Optional[Dict] = None, retries: int = 3, delay: float = 1.0
    ) -> Optional[Dict]:
        for attempt in range(retries):
            try:
                resp = requests.get(url, params=params, timeout=10)
                resp.raise_for_status()
                return resp.json()
            except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as e:
                logger.warning(f"Request failed (attempt {attempt+1}/{retries}): {e}")
                if attempt == retries - 1:
                    logger.error("Max retries exceeded")
                    raise
                time.sleep(delay * (attempt + 1))
        return None

    def get_all_stocks(self) -> List[Dict]:
        url = f"{self.base_url}/engines/stock/markets/shares/securities.json"
        params = {"iss.meta": "off"}
        data = self._fetch_with_retry(url, params)
        if not data:
            return []
        columns = data['securities']['columns']
        securities = data['securities']['data']
        result = []
        for sec in securities:
            row = {col: val for col, val in zip(columns, sec)}
            result.append(row)
        return result

    def get_candles(
        self, ticker: str, interval: str = "day", limit: int = 100
    ) -> Optional[List[Dict]]:
        url = f"{self.base_url}/engines/stock/markets/shares/securities/{ticker}/candles.json"
        params = {"interval": interval, "limit": limit}
        
        try:
            data = self._fetch_with_retry(url, params)
            if not data or 'candles' not in data or 'data' not in data['candles']:
                logger.warning(f"No candle data for {ticker}")
                return None
            candles = data['candles']['data']
            columns = data['candles']['columns']
            result = []
            for c in candles:
                row = dict(zip(columns, c))
                result.append(row)
            return result
        except Exception as e:
            logger.error(f"Failed to get candles for {ticker}: {e}")
            return None

    def save_to_json(self, data: Any, filename: str) -> None:
        filepath = os.path.join(self.save_dir, filename)
        with open(filepath, 'w', encoding='utf-8') as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        logger.info(f"Saved JSON: {filepath}")

    def save_candles_to_csv(self, candles: List[Dict], ticker: str) -> None:
        if not candles:
            return
        filepath = os.path.join(self.save_dir, f"{ticker}_candles.csv")
        with open(filepath, 'w', encoding='utf-8', newline='') as f:
            writer = csv.writer(f)
            writer.writerow(['Date', 'Open', 'High', 'Low', 'Close', 'Volume', 'ChangePercent'])
            for row in candles:
                dt = row['begin'][:10]
                open_p = float(row['open'])
                high = float(row['high'])
                low = float(row['low'])
                close = float(row['close'])
                volume = row.get('volume', 0)
                change = ((close - open_p) / open_p) * 100 if open_p != 0 else 0
                writer.writerow([dt, open_p, high, low, close, volume, f"{change:.2f}"])
        logger.info(f"Saved CSV: {filepath}")

    def insert_securities_to_gp(self, stocks: List[Dict]) -> None:
        if not self.gp_conn or not stocks:
            return
        try:
            cur = self.gp_conn.cursor()
            cur.execute("TRUNCATE TABLE moex_raw.securities;")
            sql = """
                INSERT INTO moex_raw.securities (
                    secid, boardid, shortname, secname, lotsize, facevalue, status, isin,
                    regnumber, prevprice, prevdate, currencyid, sectype, listlevel, decimals,
                    issuesize, faceunit, totalstocks, updatetime, load_date
                ) VALUES %s
            """
            rows = []
            for s in stocks:
                rows.append((
                  s.get('SECID'), s.get('BOARDID'), s.get('SHORTNAME'), s.get('SECNAME'),
                 s.get('LOTSIZE'), s.get('FACEVALUE'), s.get('STATUS'), s.get('ISIN'),
                 s.get('REGNUMBER'), s.get('PREVPRICE'), s.get('PREVDATE'), s.get('CURRENCYID'),
                 s.get('SECTYPE'), s.get('LISTLEVEL'), s.get('DECIMALS'),
                 s.get('ISSUESIZE'), s.get('FACEUNIT'), s.get('TOTALSTOCKS'),
                 s.get('UPDATETIME'), datetime.now()
                ))
            execute_values(cur, sql, rows)
            self.gp_conn.commit()
            logger.info(f"Inserted {len(rows)} securities into moex_raw.securities")
        except Exception as e:
            self.gp_conn.rollback()
            logger.error(f"Failed to insert securities: {e}")

    def insert_candles_to_gp(self, ticker: str, candles: List[Dict]) -> None:
        if not self.gp_conn:
            logger.warning("No Greenplum connection, skipping candles insert")
            return
        if not candles:
            return
        try:
            cur = self.gp_conn.cursor()
            sql = """
                INSERT INTO moex_raw.candles
                (ticker, trade_date, open_price, high_price, low_price, close_price, volume, load_date)
                VALUES %s
            """
            rows = []
            for c in candles:
                # поле 'begin' имеет формат "YYYY-MM-DD HH:MM:SS"
                trade_date = c['begin'][:10]
                rows.append((
                    ticker,
                    trade_date,
                    float(c['open']),
                    float(c['high']),
                    float(c['low']),
                    float(c['close']),
                    int(c.get('volume', 0)),
                    datetime.now()
                ))
            execute_values(cur, sql, rows, page_size=1000)
            self.gp_conn.commit()
            logger.info(f"Inserted {len(rows)} candles for {ticker} into moex_raw.candles")
        except Exception as e:
            self.gp_conn.rollback()
            logger.error(f"Failed to insert candles for {ticker}: {e}")

    def close(self):
        if self.gp_conn:
            self.gp_conn.close()
            logger.info("Greenplum connection closed")

from pathlib import Path
env_path = Path(__file__).parent / 'test.env'
load_dotenv(env_path)
def main():
    # Чтение конфигурации Greenplum из переменных окружения (опционально)
    gp_host = os.getenv('GP_HOST')
    gp_port = os.getenv('GP_PORT')
    gp_db = os.getenv('GP_DB')
    gp_user = os.getenv('GP_USER')
    gp_password = os.getenv('GP_PASSWORD')
    
    gp_config = None
    if all([gp_host, gp_db, gp_user, gp_password]):
        gp_config = {
            'host': gp_host,
            'port': gp_port,
            'dbname': gp_db,
            'user': gp_user,
            'password': gp_password
        }
        logger.info("Greenplum configuration loaded from environment")
    else:
        logger.warning("Greenplum environment variables not set (GP_HOST, GP_DB, GP_USER, GP_PASSWORD). DB load will be skipped.")
    
    parser = MOEXParser(gp_config=gp_config)
    
    try:
        # 1. Stocks
        stocks = parser.get_all_stocks()
        if stocks:
            parser.save_to_json(stocks, "moex_stocks.json")
            logger.info(f"Total stocks: {len(stocks)}")
            # Загружаем все акции в БД (не только первые 50)
            parser.insert_securities_to_gp(stocks)
        else:
            logger.warning("No stocks retrieved")
        
        # 2. Candles for SBER
        candles = parser.get_candles("SBER", interval="day", limit=30)
        if candles:
            logger.info(f"Retrieved {len(candles)} candles for SBER")
            parser.save_to_json(candles, "sber_candles.json")
            parser.save_candles_to_csv(candles, "sber")
            parser.insert_candles_to_gp("SBER", candles)
            
            # display last 5 candles
            logger.info("Last 5 candles for SBER:")
            for row in candles[-5:]:
                dt = row['begin'][:10]
                open_p = float(row['open'])
                close_p = float(row['close'])
                high = float(row['high'])
                low = float(row['low'])
                change = ((close_p - open_p) / open_p) * 100 if open_p != 0 else 0
                sign = "+" if change >= 0 else ""
                logger.info(
                    f"  {dt}: O={open_p:.2f} H={high:.2f} L={low:.2f} C={close_p:.2f} ({sign}{change:.2f}%)"
                )
        else:
            logger.error("Failed to retrieve SBER data")
    finally:
        parser.close()


if __name__ == "__main__":
    main()