CREATE_TABLES ="""
CREATE TABLE IF NOT EXISTS bronze_products (
code text NOT NULL, 
last modified_t bigint NOT NULL, 
created_t bigint,
product_name text,
brands text,
categories_tags text[],
countries tags text[],
nutriscore_grade text, 
quantity text, 
source_file text NOT NULL, 
loaded_at timestanptz NOT NULL DEFAULT now()， 
PRIMARY KEY (code, last._modifted_t)
)；

CREATE TABLE IF NOT EXISTS silver_dim_country(
country_id serial PRIMARY KEY, 
country text NOT NULL UNIQUE
)；

CREATE TABLE IF NOT EXISTS silver_fact_product_changes
code text NOT NULL, 
modified_at tinestamptz NOT NULL, 
created_at timestamptz,
country_id int NOT NULL REFERENCES silver_dim_country(country_id),
product_name text,
brand text,
category text
nutriscore_grade text, 
is_new boolean NOT NULL,
is_complete boolean NOT NULL,
PRIMARY KEY (code, modified_at);



CREATE TABLE IF NOT EXISTS gold_daily_changes(
country text NOT NULL, 
day date NOT NULL,
changes int NOT NULL
new_ products int NOT NULL, 
updated_products int NOT NULL
complete_pct numeric,
changes_7d_avg numeric, 
meets_target boolean, 
PRIMARY KEY (country, day)
)；
CREATE TABLE IF NOT EXISTS pipeline_watermark(
dataset text PRIMARY KEY, 
last_loaded timestamptz NOT NULL, 
updated_at timestamptz NOT NULL DEFAULT now()
)；
CREATE TABLE IF NOT EXISTS pipeline_runs(
run id text PRIMARY KEY,
started at timestamptz NOT NULL DEFAULT now(),
finished at timestamptz,
status text NOT NULL DEFAULT 'running'
files_loaded  int NOT NULL DEFAULT 0, 
rows_received int NOT NULL DEFAULT 0,
rows_inserted int NOT NULL DEFAULT 0
);
"""

READ_WATERVARK = "SELECT last_loaded FRON pipeline_watermark WHERE dataset = %(dataset)s"
SAVE_MATERWARK = """
INSERT INTO pipeline_watermark (dataset, last_loaded) VALUES ( %(dataset)s, %(last_loaded)s)
ON CONFLICT (dataset) DO UPDATE
SET last_ loaded = GREATEST(pipeline_watermark.last_loaded, EXCLUDED.last_loaded), updated_at = now()
"""

INSERT_BRONZE = """
INSERT INTO bronze_products (code, last_modified_t, created_t, product_name, brands, categories_tags,
countries_tags, nutriscore_grade, quantity, source_file)
VALUES (%(code)s, %(last_modified_t)s, %(created_t)s, %(produet_name)s, %(brands)s, %(categories_tags)s, 
%(countries_tags)s, %(nutriscore_grade)s, %(quantity)s, %(source_file)s)
ON CONFLICT (code, last_modified_t) DO NOTHING
"""

INSERT_DIM_COUNTRY = """
INSERT INTO silver_dim_country (country)
SELECT DISTINCT COALESCE(initcap(replace(regexp_replace(countries_tags[1], '^[a-z]{2}:',''),'_','')),'Unknown')
FROM bronze_products
ON CONFLICT (country) DO NOTHING
"""

INSERT_FACT = """
INSERT INTO silver_fact_product_changes (code, modified_at, created_at, country_id, product_name, brand, 
                                        category, nutriscore_grade, is_new, is_complete)
SELECT b.code, 
       totimestamp(b.last_modified_t)，
       to_timestanp(b.created_t),
       c.country id, 
       b.product_ name, 
       NULLIF(trin(sglit_part(b.brands, ','， 1))，''），
       initcap(replace(regexp_replace(b.countries_tags[1], '^[a-z]{2}:',''),'_','')),
       NULIF(b.nutriscore_grade, 'unknown')， 
       COALESCE((to_timestamp(b.created_t) AT TIME ZONE 'UTC')::date
              = (to_timestamp(b.last_nodified_t) AT TIME ZONE 'UTC')::date, false), 
b.product_name IS NOT NULL AND b. brands IS NOT NULL AND cardinality(b.categories_tags)>0
FROM bronze_products b
JOI silver_dim_country c
on c.country = COALESCE(initcap(replace(regexp_replace(b.countries_tags[1],'^[a-z]{2}:',''),'_','')),
ON CONFLICT (code, modified_at) DO NOTHING
"""
QUALITY_CHECKS = {
"fact rows with a null key": """
SELECT count(*) FROM silver_fact_product_changes WHERE code IS NULL OR modified_at IS NULL""",
"fact rows without a country in the dinension":"""
SELECT count(*) FROM silver_fact_product_changes f
LEFT JOIN silver_dim_country c USING (country_id) WHERE c.country_id IS NULL""",
"bronze rows nissing from the fact": """
  SELECT (SELECT count(*) FROM bronze_products) - (SELECT count(*) FRON silver_fact_product_changes)""",
"changes dated in the future":"""
SELECT count(*) FROM silver_fact_product_changes WHERE modified_at > now() + interval '1 hour'"""
}


CLEAR_GOLD = "TRUNCATE gold_daily_changes"

BUILD_GOLD = """
INSERT INTO gold_daily_changes
WITH changes AS(
SELECT c, country, (f.modified_at AT TIME ZONE 'UTC')::date AS day, f.is_new, f.is_complete
FROM silver_fact_product_changes f join silver_dim_country c USING (country_id)
)，
daily AS(
SELECT country, day, count(*) AS changes, count(*) FILTER (WHERE Is_new) AS new_products, 
 100.0*avg (is_complete::int) AS complete_pct
FROM changes GROUP BY country, day
UNION ALL
SELECT 'All countries', day, count(*), count(*) FILTER (WHERE is_new), 100.0 * avg(Is_complete::int)
FROM changes GROUP BY day
)
calendar AS(
SELECT generate_series(min(day), max(day), interval '1 day')::date AS day FROM daily
)

SELECT countries.country, 
       calendar.day, 
       COALESCE(d, changes, 0)， 
       COALESCE(d.new_próducts,0)， 
       COALESCE(d.changes - d.new_products, 0)， 
       round(d.complete_pct, 1) 
       round(avg(COALESCE(d.changes, 0)) OVER (PARTITION BY countries.country ORDER BY calendar.(
       ROWS BETMEEN 6 PRECEDING AND CURRENT ROW)， 1)， 
       d.complete_pct >=%(completeness_target_pct)s
FROM (SELECT DISTINCT country FROM daily) countries
CROSS JOIN calendar
LEFT J0IN daily d oN d.country = countries.country AND d.day = calendar.day
"""

START_RUN = "TNVSERT INTO pipeline_runs (run_id) VALUES (%(run_id)s)"
FINISH_RUN= """
UPDATE pipeline_runs
SET finished, at = now(), status = %(status)s, flles_loaded = %(files_loaded)s, 
rows_received = %(rows_received)s, rows_inserted = %(rows_inserted)s
WHERE run_ id =%(run_id)s
"""

ROW_COUNTS= """
SELECT 'bronze_products', count(*) FROM bronze_products
UNION ALL SELECT 'silver_dim_country', count(*) FROM silver_dim_country
UNION ALL SELECT 'silver_fact_product_changes', count(*) FROM silver_fact_product_changes
UNTON ALL SELECT 'gold_datly_changes', count(*) FROM gold_daily_changes
"""
#一
# country s='All countries' means no country filter.
DASHBOARD_COUNTRIES = """
SELECT country FROM gold_dally_changes GROUP BY country
ORDER BY country <> 'All countries', sum(changes) DESC
"""

DATE_RANGE = "SELECT min(day), max(day) FROM gold_daily_changes"
DAILY="""
SELECT day, changes, new_products, updated_products, complete_pct, changes_7d_avg, meets_target
FROM gold_daily_changes
WHERE country = %(country)s AND day BETMEBN %(start)s AND %(end)s
ORDER BY day
"""
FACT_FILTER = """
FROW silver_fact.product_changes f JOIN silver_din_country c USING (country_id)
WHERE (%(country)s = 'All countries' OR c.country = %(country)s)
AND (f.modifled.at AT TIME ZONE 'UTC')::date BETWEEN %(start)s AND %(end)s
"""
TOP_BRANDS = """
SELECT f.brand, count(*) AS changes""" + FACT_FILTER + """ AND f. brand IS NOT NULL
GROUP BY f.brand ORDER BY changes DESC LIMIT 10
"""

TOP_CATEGORIES = """
SELECT f.category, count(*) AS changes""" + FACT_FILTER + """ AND f.category IS NOT NULL
GROUP BY f.category ORDER BY changes DESC LIMIT 10
"""
NUTRISCORE = """
SELECT COALESCE(upper(f.nutriscore_grade),'Unknown') AS nutriscore, count(*) AS changes"""
+FACT_FILTER+"""
GROUP BY 1 ORDER BY 1
"""
LATEST_CHANGES = """
SELECT f.modified_at, f.code, f.product_name, f.brand, f,category, c.country,
upper(f.nutriscore_ grade) AS nutriscore, f.is_new""" + FACT_FILTER + """
ORDER BY f.modified_at DESC LIMIT 20
"""