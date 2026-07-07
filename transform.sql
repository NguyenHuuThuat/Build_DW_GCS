-- Transform thuần SQL (tương đương dbt) — dựng staging + star schema + marts.
-- Chạy: bq query --use_legacy_sql=false --location=us-central1 < transform.sql

-- ================= STAGING (views) =================
CREATE OR REPLACE VIEW `gitlab-dwh.staging.stg_github_events` AS
SELECT CAST(event_id AS STRING) event_id, event_type, actor_login,
       CAST(actor_id AS INT64) actor_id, CAST(repo_id AS INT64) repo_id, repo_name,
       org_login, TIMESTAMP(created_at) created_at, DATE(TIMESTAMP(created_at)) event_date,
       JSON_VALUE(payload,'$.action') action,
       JSON_VALUE(payload,'$.release.tag_name') release_tag
FROM `gitlab-dwh.raw.github_events` WHERE event_id IS NOT NULL;

CREATE OR REPLACE VIEW `gitlab-dwh.staging.stg_stackoverflow_questions` AS
SELECT CAST(question_id AS INT64) question_id, title, tag, is_answered,
       CAST(answer_count AS INT64) answer_count, CAST(score AS INT64) score,
       CAST(view_count AS INT64) view_count,
       TIMESTAMP_SECONDS(CAST(creation_date AS INT64)) created_at,
       DATE(TIMESTAMP_SECONDS(CAST(creation_date AS INT64))) created_date,
       CAST(owner_user_id AS INT64) owner_user_id
FROM `gitlab-dwh.raw.stackoverflow_questions` WHERE question_id IS NOT NULL;

CREATE OR REPLACE VIEW `gitlab-dwh.staging.stg_downloads` AS
SELECT registry, package, COALESCE(category,'downloads') category,
       DATE(download_date) download_date, CAST(downloads AS INT64) downloads
FROM `gitlab-dwh.raw.downloads_daily`
WHERE download_date IS NOT NULL AND downloads IS NOT NULL;

CREATE OR REPLACE VIEW `gitlab-dwh.staging.stg_jobs` AS
SELECT CAST(job_id AS INT64) job_id, title, location,
       COALESCE(departments[SAFE_OFFSET(0)],'Unknown') department,
       COALESCE(offices[SAFE_OFFSET(0)],location) office,
       TIMESTAMP(first_published) first_published_at,
       DATE(TIMESTAMP(first_published)) first_published_date
FROM `gitlab-dwh.raw.jobs` WHERE job_id IS NOT NULL;

CREATE OR REPLACE VIEW `gitlab-dwh.staging.stg_financials` AS
SELECT CASE WHEN concept IN ('Revenues','RevenueFromContractWithCustomerExcludingAssessedTax') THEN 'revenue'
            WHEN concept='NetIncomeLoss' THEN 'net_income'
            WHEN concept='GrossProfit' THEN 'gross_profit'
            WHEN concept='OperatingIncomeLoss' THEN 'operating_income'
            WHEN concept='ResearchAndDevelopmentExpense' THEN 'rnd_expense'
            ELSE concept END metric,
       unit, CAST(value AS NUMERIC) value, CAST(fiscal_year AS INT64) fiscal_year,
       fiscal_period, DATE(start_date) period_start, DATE(end_date) period_end,
       DATE(filed) filed_date, form
FROM `gitlab-dwh.raw.financials` WHERE value IS NOT NULL AND end_date IS NOT NULL;

CREATE OR REPLACE VIEW `gitlab-dwh.staging.stg_stock_prices` AS
SELECT ticker, DATE(trade_date) trade_date, CAST(open AS NUMERIC) open_price,
       CAST(high AS NUMERIC) high_price, CAST(low AS NUMERIC) low_price,
       CAST(close AS NUMERIC) close_price, CAST(volume AS INT64) volume
FROM `gitlab-dwh.raw.stock_prices` WHERE trade_date IS NOT NULL AND close IS NOT NULL;

-- ================= DIMENSIONS =================
CREATE OR REPLACE TABLE `gitlab-dwh.marts.dim_date` AS
SELECT CAST(FORMAT_DATE('%Y%m%d',d) AS INT64) date_key, d full_date,
       EXTRACT(YEAR FROM d) year, EXTRACT(QUARTER FROM d) quarter,
       EXTRACT(MONTH FROM d) month, FORMAT_DATE('%B',d) month_name,
       EXTRACT(WEEK FROM d) week_of_year, EXTRACT(DAYOFWEEK FROM d) IN (1,7) is_weekend
FROM UNNEST(GENERATE_DATE_ARRAY('2020-01-01','2027-12-31')) d;

CREATE OR REPLACE TABLE `gitlab-dwh.marts.dim_contributor` AS
WITH u AS (
  SELECT DISTINCT 'github' platform, actor_id source_id, actor_login login
  FROM `gitlab-dwh.staging.stg_github_events` WHERE actor_login IS NOT NULL
  UNION ALL
  SELECT DISTINCT 'stackoverflow', owner_user_id, CAST(owner_user_id AS STRING)
  FROM `gitlab-dwh.staging.stg_stackoverflow_questions` WHERE owner_user_id IS NOT NULL)
SELECT TO_HEX(MD5(CONCAT(platform,'|',CAST(source_id AS STRING)))) contributor_key,
       platform, source_id, login FROM u;

CREATE OR REPLACE TABLE `gitlab-dwh.marts.dim_repo` AS
SELECT TO_HEX(MD5(repo_name)) repo_key, repo_id, repo_name,
       SPLIT(repo_name,'/')[SAFE_OFFSET(0)] owner,
       SPLIT(repo_name,'/')[SAFE_OFFSET(1)] repo_short_name, org_login
FROM (SELECT DISTINCT repo_id, repo_name, org_login
      FROM `gitlab-dwh.staging.stg_github_events` WHERE repo_name IS NOT NULL);

CREATE OR REPLACE TABLE `gitlab-dwh.marts.dim_geography` AS
SELECT TO_HEX(MD5(location)) geography_key, location, office,
       TRIM(SPLIT(location,',')[SAFE_OFFSET(ARRAY_LENGTH(SPLIT(location,','))-1)]) country
FROM (SELECT DISTINCT location, office FROM `gitlab-dwh.staging.stg_jobs`
      WHERE location IS NOT NULL);

-- ================= FACTS =================
CREATE OR REPLACE TABLE `gitlab-dwh.marts.fact_dev_activity` AS
SELECT event_id, CAST(FORMAT_DATE('%Y%m%d',event_date) AS INT64) date_key,
       TO_HEX(MD5(repo_name)) repo_key,
       TO_HEX(MD5(CONCAT('github|',CAST(actor_id AS STRING)))) contributor_key,
       event_type, action, created_at, 1 event_count
FROM `gitlab-dwh.staging.stg_github_events`;

CREATE OR REPLACE TABLE `gitlab-dwh.marts.fact_issues` AS
SELECT event_id, CAST(FORMAT_DATE('%Y%m%d',event_date) AS INT64) date_key,
       TO_HEX(MD5(repo_name)) repo_key, action, created_at, 1 issue_event_count
FROM `gitlab-dwh.staging.stg_github_events` WHERE event_type='IssuesEvent';

CREATE OR REPLACE TABLE `gitlab-dwh.marts.fact_releases` AS
SELECT event_id, CAST(FORMAT_DATE('%Y%m%d',event_date) AS INT64) date_key,
       TO_HEX(MD5(repo_name)) repo_key, release_tag, created_at, 1 release_count
FROM `gitlab-dwh.staging.stg_github_events` WHERE event_type='ReleaseEvent';

CREATE OR REPLACE TABLE `gitlab-dwh.marts.fact_downloads` AS
SELECT CAST(FORMAT_DATE('%Y%m%d',download_date) AS INT64) date_key,
       registry, package, category, download_date, downloads
FROM `gitlab-dwh.staging.stg_downloads`;

CREATE OR REPLACE TABLE `gitlab-dwh.marts.fact_support` AS
SELECT question_id, CAST(FORMAT_DATE('%Y%m%d',created_date) AS INT64) date_key,
       TO_HEX(MD5(CONCAT('stackoverflow|',CAST(owner_user_id AS STRING)))) contributor_key,
       tag, is_answered, answer_count, score, view_count, created_at, 1 question_count
FROM `gitlab-dwh.staging.stg_stackoverflow_questions`;

CREATE OR REPLACE TABLE `gitlab-dwh.marts.fact_financials` AS
SELECT CAST(FORMAT_DATE('%Y%m%d',period_end) AS INT64) date_key, metric, unit, value,
       fiscal_year, fiscal_period, period_start, period_end, form
FROM `gitlab-dwh.staging.stg_financials`;

CREATE OR REPLACE TABLE `gitlab-dwh.marts.fact_stock_price` AS
SELECT CAST(FORMAT_DATE('%Y%m%d',trade_date) AS INT64) date_key, ticker, trade_date,
       open_price, high_price, low_price, close_price, volume
FROM `gitlab-dwh.staging.stg_stock_prices`;

-- ================= MARTS =================
CREATE OR REPLACE TABLE `gitlab-dwh.marts.mart_engineering_productivity` AS
SELECT d.full_date, d.year, d.quarter, d.month,
       COUNTIF(f.event_type='PushEvent') pushes,
       COUNTIF(f.event_type='PullRequestEvent') pr_events,
       COUNTIF(f.event_type='IssuesEvent') issue_events,
       COUNT(DISTINCT f.contributor_key) active_contributors, COUNT(*) total_events
FROM `gitlab-dwh.marts.fact_dev_activity` f
JOIN `gitlab-dwh.marts.dim_date` d ON f.date_key=d.date_key
GROUP BY 1,2,3,4;

CREATE OR REPLACE TABLE `gitlab-dwh.marts.mart_release_quality` AS
WITH r AS (SELECT d.full_date, COUNT(*) releases
  FROM `gitlab-dwh.marts.fact_releases` x JOIN `gitlab-dwh.marts.dim_date` d ON x.date_key=d.date_key GROUP BY 1),
i AS (SELECT d.full_date, COUNTIF(action='opened') issues_opened, COUNTIF(action='closed') issues_closed
  FROM `gitlab-dwh.marts.fact_issues` x JOIN `gitlab-dwh.marts.dim_date` d ON x.date_key=d.date_key GROUP BY 1)
SELECT COALESCE(r.full_date,i.full_date) full_date, COALESCE(r.releases,0) releases,
       COALESCE(i.issues_opened,0) issues_opened, COALESCE(i.issues_closed,0) issues_closed,
       COALESCE(i.issues_opened,0)-COALESCE(i.issues_closed,0) net_open_issues
FROM r FULL OUTER JOIN i ON r.full_date=i.full_date;

CREATE OR REPLACE TABLE `gitlab-dwh.marts.mart_community_support` AS
SELECT d.year, d.month, f.tag, COUNT(*) questions, COUNTIF(f.is_answered) answered,
       SAFE_DIVIDE(COUNTIF(f.is_answered),COUNT(*)) answer_rate,
       AVG(f.answer_count) avg_answers, AVG(f.view_count) avg_views
FROM `gitlab-dwh.marts.fact_support` f
JOIN `gitlab-dwh.marts.dim_date` d ON f.date_key=d.date_key GROUP BY 1,2,3;

CREATE OR REPLACE TABLE `gitlab-dwh.marts.mart_adoption_growth` AS
WITH dl AS (SELECT d.year, d.month, SUM(f.downloads) total_downloads
  FROM `gitlab-dwh.marts.fact_downloads` f JOIN `gitlab-dwh.marts.dim_date` d ON f.date_key=d.date_key
  WHERE f.category IN ('downloads','without_mirrors') GROUP BY 1,2),
h AS (SELECT EXTRACT(YEAR FROM first_published_date) year, EXTRACT(MONTH FROM first_published_date) month,
  COUNT(*) jobs_posted FROM `gitlab-dwh.staging.stg_jobs` WHERE first_published_date IS NOT NULL GROUP BY 1,2)
SELECT COALESCE(dl.year,h.year) year, COALESCE(dl.month,h.month) month,
       COALESCE(dl.total_downloads,0) total_downloads, COALESCE(h.jobs_posted,0) jobs_posted
FROM dl FULL OUTER JOIN h ON dl.year=h.year AND dl.month=h.month;

CREATE OR REPLACE TABLE `gitlab-dwh.marts.mart_financials` AS
WITH f AS (SELECT fiscal_year, fiscal_period, period_end,
    MAX(IF(metric='revenue',value,NULL)) revenue, MAX(IF(metric='net_income',value,NULL)) net_income,
    MAX(IF(metric='gross_profit',value,NULL)) gross_profit, MAX(IF(metric='rnd_expense',value,NULL)) rnd_expense
  FROM `gitlab-dwh.marts.fact_financials` WHERE form IN ('10-Q','10-K') GROUP BY 1,2,3)
SELECT f.*, SAFE_DIVIDE(f.gross_profit,f.revenue) gross_margin, p.close_price stock_close_at_period_end
FROM f LEFT JOIN `gitlab-dwh.marts.fact_stock_price` p ON p.trade_date=f.period_end;
