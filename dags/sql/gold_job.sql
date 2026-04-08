USE DATABASE SUPERSTORE;
USE SCHEMA GOLD;

-- =============================================================================
-- DIM_DATE
-- Continuous date spine covering all order and ship dates.
-- 20000 rows in the generator = ~54 years, safely covers any Superstore range.
-- Includes MONTH_NAME and QUARTER_NAME for DirectQuery-friendly labels,
-- plus IS_WEEKEND and WEEK_N for richer time analysis.
-- =============================================================================
CREATE OR REPLACE TABLE DIM_DATE AS
WITH bounds AS (
  SELECT
    MIN(f.VALUE::DATE) AS start_dt,
    MAX(f.VALUE::DATE) AS end_dt
  FROM SUPERSTORE.SILVER.ORDERS o,
  LATERAL FLATTEN(INPUT => ARRAY_CONSTRUCT(o.ORDER_DATE::DATE, o.SHIP_DATE::DATE)) f
  WHERE f.VALUE IS NOT NULL
),
span AS (
  SELECT
    start_dt,
    end_dt,
    GREATEST(0, DATEDIFF('day', start_dt, end_dt)) AS day_span
  FROM bounds
  WHERE start_dt IS NOT NULL
    AND end_dt IS NOT NULL
),
days AS (
  SELECT
    DATEADD('day', g.n, s.start_dt) AS calendar_date
  FROM span s
  CROSS JOIN (
    SELECT SEQ4() AS n
    FROM TABLE(GENERATOR(ROWCOUNT => 20000))
  ) g
  WHERE g.n <= s.day_span
)
SELECT
  TO_NUMBER(TO_CHAR(calendar_date, 'YYYYMMDD'))             AS DATE_SK,
  calendar_date                                             AS CALENDAR_DATE,
  YEAR(calendar_date)                                       AS YEAR_N,
  QUARTER(calendar_date)                                    AS QUARTER_N,
  'Q' || QUARTER(calendar_date)                             AS QUARTER_NAME,
  MONTH(calendar_date)                                      AS MONTH_N,
  TO_CHAR(calendar_date, 'Mon')                             AS MONTH_NAME,
  DAYOFMONTH(calendar_date)                                 AS DAY_OF_MONTH,
  DAYOFWEEKISO(calendar_date)                               AS DAY_OF_WEEK_ISO,
  WEEKOFYEAR(calendar_date)                                 AS WEEK_N,
  CASE WHEN DAYOFWEEKISO(calendar_date) >= 6
       THEN TRUE ELSE FALSE END                             AS IS_WEEKEND,
  CURRENT_TIMESTAMP()                                       AS LOAD_TIMESTAMP
FROM days;

-- Sentinel row for unresolved ship dates (e.g. orders not yet shipped).
-- Allows FCT_ORDER_LINES to use COALESCE(SHIP_DATE_SK, -1)
-- and maintain a valid FK relationship without dropping rows.
INSERT INTO GOLD.DIM_DATE
  (DATE_SK, CALENDAR_DATE, YEAR_N, QUARTER_N, QUARTER_NAME,
   MONTH_N, MONTH_NAME, DAY_OF_MONTH, DAY_OF_WEEK_ISO,
   WEEK_N, IS_WEEKEND, LOAD_TIMESTAMP)
VALUES
  (-1, NULL, NULL, NULL, 'Unknown',
   NULL, 'Unknown', NULL, NULL,
   NULL, NULL, CURRENT_TIMESTAMP());

-- =============================================================================
-- DIM_CUSTOMER
-- One row per customer natural key (CUSTOMER_ID).
-- SK uses HASH for pipeline-run stability — same customer always gets same SK
-- regardless of row order, unlike ROW_NUMBER which can shift between runs.
-- =============================================================================
CREATE OR REPLACE TABLE DIM_CUSTOMER AS
SELECT
  ABS(HASH(d.CUSTOMER_ID))   AS CUSTOMER_SK,
  d.CUSTOMER_ID,
  d.CUSTOMER_NAME,
  d.SEGMENT,
  CURRENT_TIMESTAMP()        AS LOAD_TIMESTAMP
FROM (
  SELECT
    CUSTOMER_ID,
    CUSTOMER_NAME,
    SEGMENT
  FROM SUPERSTORE.SILVER.ORDERS
  WHERE CUSTOMER_ID IS NOT NULL
  QUALIFY ROW_NUMBER() OVER (PARTITION BY CUSTOMER_ID ORDER BY CUSTOMER_NAME, SEGMENT) = 1
) d;

-- =============================================================================
-- DIM_PRODUCT
-- One row per product natural key (PRODUCT_ID).
-- =============================================================================
CREATE OR REPLACE TABLE DIM_PRODUCT AS
SELECT
  ABS(HASH(d.PRODUCT_ID))    AS PRODUCT_SK,
  d.PRODUCT_ID,
  d.CATEGORY,
  d.SUB_CATEGORY,
  d.PRODUCT_NAME,
  CURRENT_TIMESTAMP()        AS LOAD_TIMESTAMP
FROM (
  SELECT
    PRODUCT_ID,
    CATEGORY,
    SUB_CATEGORY,
    PRODUCT_NAME
  FROM SUPERSTORE.SILVER.ORDERS
  WHERE PRODUCT_ID IS NOT NULL
  QUALIFY ROW_NUMBER() OVER (PARTITION BY PRODUCT_ID ORDER BY PRODUCT_NAME) = 1
) d;

-- =============================================================================
-- DIM_GEOGRAPHY
-- One row per unique location tuple (all 5 attributes form the natural key).
-- NVL used in FCT join to handle NULLs safely in equality comparisons.
-- =============================================================================
CREATE OR REPLACE TABLE DIM_GEOGRAPHY AS
SELECT
  ABS(HASH(COUNTRY, CITY, STATE, POSTAL_CODE, REGION))  AS GEO_SK,
  COUNTRY,
  CITY,
  STATE,
  POSTAL_CODE,
  REGION,
  CURRENT_TIMESTAMP()                                    AS LOAD_TIMESTAMP
FROM (
  SELECT DISTINCT
    COUNTRY,
    CITY,
    STATE,
    POSTAL_CODE,
    REGION
  FROM SUPERSTORE.SILVER.ORDERS
  WHERE COUNTRY IS NOT NULL
);

-- =============================================================================
-- DIM_PERSON
-- One row per region — at most one regional manager per region.
-- Keyed by REGION (natural key); HASH ensures SK stability across runs.
-- =============================================================================
CREATE OR REPLACE TABLE DIM_PERSON AS
SELECT
  ABS(HASH(d.REGION))   AS PERSON_SK,
  d.PERSON_NAME,
  d.REGION,
  CURRENT_TIMESTAMP()   AS LOAD_TIMESTAMP
FROM (
  SELECT
    PERSON_NAME,
    REGION
  FROM SUPERSTORE.SILVER.PEOPLE
  QUALIFY ROW_NUMBER() OVER (PARTITION BY REGION ORDER BY PERSON_NAME) = 1
) d;

-- =============================================================================
-- FCT_ORDER_LINES
-- Grain: one row per Row ID (order line).
-- All dimension joins are LEFT to preserve lines even on key mismatches.
-- SHIP_DATE_SK uses COALESCE to -1 sentinel for lines without a ship date,
-- enabling a valid inactive relationship to DIM_DATE in Power BI.
-- IS_RETURNED is an explicit CASE for readability and portability.
-- Clustered on ORDER_DATE_SK for DirectQuery performance.
-- =============================================================================
CREATE OR REPLACE TABLE FCT_ORDER_LINES AS
SELECT
  o.ROW_ID,
  o.ORDER_ID,
  dc.CUSTOMER_SK,
  dp.PRODUCT_SK,
  dg.GEO_SK,
  dd_o.DATE_SK                         AS ORDER_DATE_SK,
  COALESCE(dd_s.DATE_SK, -1)           AS SHIP_DATE_SK,
  dper.PERSON_SK                       AS REGIONAL_MANAGER_SK,
  o.SHIP_MODE,
  o.SALES,
  o.QUANTITY,
  o.DISCOUNT,
  o.PROFIT,
  CASE WHEN r.ORDER_ID IS NOT NULL
       THEN TRUE ELSE FALSE END         AS IS_RETURNED,
  CURRENT_TIMESTAMP()                   AS LOAD_TIMESTAMP
FROM SUPERSTORE.SILVER.ORDERS o
LEFT JOIN GOLD.DIM_CUSTOMER dc
  ON o.CUSTOMER_ID = dc.CUSTOMER_ID
LEFT JOIN GOLD.DIM_PRODUCT dp
  ON o.PRODUCT_ID = dp.PRODUCT_ID
LEFT JOIN GOLD.DIM_GEOGRAPHY dg
  ON NVL(o.COUNTRY,     '') = NVL(dg.COUNTRY,     '')
  AND NVL(o.CITY,       '') = NVL(dg.CITY,        '')
  AND NVL(o.STATE,      '') = NVL(dg.STATE,        '')
  AND NVL(o.POSTAL_CODE,'') = NVL(dg.POSTAL_CODE, '')
  AND NVL(o.REGION,     '') = NVL(dg.REGION,       '')
LEFT JOIN GOLD.DIM_DATE dd_o
  ON o.ORDER_DATE::DATE = dd_o.CALENDAR_DATE
LEFT JOIN GOLD.DIM_DATE dd_s
  ON o.SHIP_DATE::DATE = dd_s.CALENDAR_DATE
LEFT JOIN GOLD.DIM_PERSON dper
  ON o.REGION = dper.REGION
LEFT JOIN SUPERSTORE.SILVER.ORDER_RETURNS_DEDUP r
  ON o.ORDER_ID = r.ORDER_ID;

ALTER TABLE GOLD.FCT_ORDER_LINES
  CLUSTER BY (ORDER_DATE_SK);