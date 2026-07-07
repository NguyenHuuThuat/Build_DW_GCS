import datetime as dt, os, csv, io
import requests
from google.cloud import bigquery

PROJECT = os.getenv("PROJECT", "gitlab-dwh")
LOC = os.getenv("LOC", "us-central1")
TABLE = PROJECT + ".raw.stock_prices"
bq = bigquery.Client(project=PROJECT)


def fetch():
    urls = [
        "https://query1.finance.yahoo.com/v8/finance/chart/GTLB?range=2y&interval=1d",
        "https://query2.finance.yahoo.com/v8/finance/chart/GTLB?range=2y&interval=1d",
        "https://stooq.com/q/d/l/?s=gtlb&i=d",
    ]
    for url in urls:
        try:
            r = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=60)
            if "finance.yahoo" in url:
                j = r.json()["chart"]["result"][0]
                ts = j["timestamp"]
                q = j["indicators"]["quote"][0]
                out = []
                for i, t in enumerate(ts):
                    if q["close"][i] is None:
                        continue
                    out.append({
                        "ticker": "GTLB",
                        "trade_date": str(dt.datetime.utcfromtimestamp(t).date()),
                        "open": q["open"][i], "high": q["high"][i], "low": q["low"][i],
                        "close": q["close"][i], "volume": q["volume"][i],
                    })
                if out:
                    print("Yahoo OK:", len(out))
                    return out
            else:
                out = []
                for row in csv.DictReader(io.StringIO(r.text)):
                    if row.get("Date") and row.get("Close"):
                        out.append({
                            "ticker": "GTLB", "trade_date": row["Date"],
                            "open": row.get("Open"), "high": row.get("High"),
                            "low": row.get("Low"), "close": row.get("Close"),
                            "volume": row.get("Volume"),
                        })
                if out:
                    print("Stooq OK:", len(out))
                    return out
        except Exception as e:
            print("try fail", url, e)
    return []


rows = fetch()
print("rows:", len(rows))
if rows:
    cfg = bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE", autodetect=True)
    bq.load_table_from_json(rows, TABLE, job_config=cfg, location=LOC).result()
    print("loaded", TABLE, ":", bq.get_table(TABLE).num_rows)
