#!/usr/bin/env python3
"""Self-contained ingestion cho Cloud Shell: 5 nguồn -> GCS raw -> BigQuery raw.
Chạy trong Cloud Shell (đã auth sẵn):  python3 run_pipeline.py
"""
import csv, gzip, io, json, os, sys, time, datetime as dt
import requests
from google.cloud import storage, bigquery

# Đổi cho account/project mới: export PROJECT=... BUCKET=...  (hoặc sửa default ở đây)
PROJECT=os.getenv("PROJECT","gitlab-dwh"); BUCKET=os.getenv("BUCKET","gitlab-dwh-raw")
RAW="raw"; LOC=os.getenv("LOC","us-central1")
gcs=storage.Client(project=PROJECT); bq=bigquery.Client(project=PROJECT)

def GET(u,**kw):
    for i in range(4):
        r=requests.get(u,timeout=90,**kw)
        if r.status_code==200: return r
        if r.status_code in (429,500,502,503,504): time.sleep(2**(i+1)); continue
        r.raise_for_status()
    raise RuntimeError("GET fail "+u)

def load(recs, table):
    if not recs:
        print(f"  ! {table}: 0 dòng, bỏ qua"); return
    nd="\n".join(json.dumps(r,ensure_ascii=False,default=str) for r in recs)
    blob=f"raw/{table}/{dt.date.today()}.json"
    gcs.bucket(BUCKET).blob(blob).upload_from_string(nd,content_type="application/json")
    uri=f"gs://{BUCKET}/{blob}"
    cfg=bigquery.LoadJobConfig(source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        autodetect=True,write_disposition="WRITE_TRUNCATE",ignore_unknown_values=True)
    bq.load_table_from_uri(uri,f"{PROJECT}.{RAW}.{table}",job_config=cfg,location=LOC).result()
    n=bq.get_table(f"{PROJECT}.{RAW}.{table}").num_rows
    print(f"  -> {uri} -> raw.{table} ({n} dòng)")

def github():
    print("[1/5] GitHub (GH Archive)")
    out=[]
    for h in (12,):  # 1 giờ mẫu cho nhanh; tăng thêm nếu muốn
        r=GET(f"https://data.gharchive.org/2024-01-15-{h}.json.gz")
        for line in gzip.GzipFile(fileobj=io.BytesIO(r.content)):
            ev=json.loads(line); rn=(ev.get("repo",{}) or {}).get("name","") or ""
            if "gitlab" in rn.lower():
                out.append({"event_id":ev.get("id"),"event_type":ev.get("type"),
                  "actor_login":(ev.get("actor") or {}).get("login"),
                  "actor_id":(ev.get("actor") or {}).get("id"),
                  "repo_id":(ev.get("repo") or {}).get("id"),"repo_name":rn,
                  "org_login":(ev.get("org") or {}).get("login"),
                  "created_at":ev.get("created_at"),
                  "payload":json.dumps(ev.get("payload",{}),ensure_ascii=False)})
    load(out,"github_events")

def stackoverflow():
    print("[2/5] Stack Overflow")
    out=[]
    for tag in ("gitlab","gitlab-ci"):
        for page in range(1,4):
            d=GET("https://api.stackexchange.com/2.3/questions",params=dict(order="desc",
              sort="creation",tagged=tag,site="stackoverflow",pagesize=100,page=page)).json()
            for q in d.get("items",[]):
                out.append({"question_id":q.get("question_id"),"title":q.get("title"),
                  "tag":tag,"is_answered":q.get("is_answered"),
                  "answer_count":q.get("answer_count"),"score":q.get("score"),
                  "view_count":q.get("view_count"),"creation_date":q.get("creation_date"),
                  "last_activity_date":q.get("last_activity_date"),
                  "owner_user_id":(q.get("owner") or {}).get("user_id")})
            if not d.get("has_more"): break
            time.sleep(d.get("backoff",0))
    load(out,"stackoverflow_questions")

def downloads():
    print("[3/5] Downloads (PyPI/npm/Docker)")
    out=[]
    for p in ("python-gitlab","gitlab","gitlabform"):
        try:
            for d in GET(f"https://pypistats.org/api/packages/{p}/overall").json().get("data",[]):
                out.append({"registry":"pypi","package":p,"category":d.get("category"),
                  "download_date":d.get("date"),"downloads":d.get("downloads")})
        except Exception as e: print("   pypi",p,"lỗi",e)
    end=dt.date.today(); start=end-dt.timedelta(days=180)
    for p in ("gitlab",):
        try:
            for d in GET(f"https://api.npmjs.org/downloads/range/{start}:{end}/{p}").json().get("downloads",[]):
                out.append({"registry":"npm","package":p,"category":"downloads",
                  "download_date":d.get("day"),"downloads":d.get("downloads")})
        except Exception as e: print("   npm",p,"lỗi",e)
    load(out,"downloads_daily")
    dk=[]
    for repo in ("gitlab/gitlab-ce","gitlab/gitlab-runner"):
        try:
            d=GET(f"https://hub.docker.com/v2/repositories/{repo}").json()
            dk.append({"repo":repo,"pull_count":d.get("pull_count"),
              "star_count":d.get("star_count"),"last_updated":d.get("last_updated")})
        except Exception as e: print("   docker",repo,"lỗi",e)
    load(dk,"dockerhub_stats")

def jobs():
    print("[4/5] Jobs (Greenhouse)")
    d=GET("https://boards-api.greenhouse.io/v1/boards/gitlab/jobs",params=dict(content="true")).json()
    out=[{"job_id":j.get("id"),"title":j.get("title"),
      "location":(j.get("location") or {}).get("name"),
      "offices":[o.get("name") for o in (j.get("offices") or [])],
      "departments":[x.get("name") for x in (j.get("departments") or [])],
      "updated_at":j.get("updated_at"),"first_published":j.get("first_published"),
      "absolute_url":j.get("absolute_url")} for j in d.get("jobs",[])]
    load(out,"jobs")

def finance():
    print("[5/5] Finance (SEC + stock)")
    UA={"User-Agent":"GitLab DWH academic student@example.edu"}
    concepts=["Revenues","RevenueFromContractWithCustomerExcludingAssessedTax",
      "NetIncomeLoss","GrossProfit","OperatingIncomeLoss","ResearchAndDevelopmentExpense"]
    fin=[]
    try:
        g=GET("https://data.sec.gov/api/xbrl/companyfacts/CIK0001653482.json",headers=UA).json()
        usg=(g.get("facts") or {}).get("us-gaap",{})
        for c in concepts:
            for unit,items in ((usg.get(c) or {}).get("units") or {}).items():
                for it in items:
                    fin.append({"concept":c,"unit":unit,"value":it.get("val"),
                      "fiscal_year":it.get("fy"),"fiscal_period":it.get("fp"),
                      "start_date":it.get("start"),"end_date":it.get("end"),
                      "filed":it.get("filed"),"form":it.get("form")})
    except Exception as e: print("   sec lỗi",e)
    load(fin,"financials")
    px=[]
    try:
        t=GET("https://stooq.com/q/d/l/?s=gtlb.us&i=d").text
        for r in csv.DictReader(io.StringIO(t)):
            if r.get("Date"):
                px.append({"ticker":"GTLB","trade_date":r["Date"],
                  "open":r.get("Open"),"high":r.get("High"),"low":r.get("Low"),
                  "close":r.get("Close"),"volume":r.get("Volume")})
    except Exception as e: print("   stock lỗi",e)
    load(px,"stock_prices")

if __name__=="__main__":
    for fn in (github,stackoverflow,downloads,jobs,finance):
        try: fn()
        except Exception as e: print("LỖI",fn.__name__,e)
    print("XONG ingestion.")
