USE DATABASE SUPERSTORE;
USE SCHEMA SILVER;

CREATE OR REPLACE TABLE ORDERS AS
SELECT
  TRY_TO_NUMBER(NULLIF(TRIM(b."Row ID"), ''), 38, 0)          AS ROW_ID,
  NULLIF(TRIM(b."Order ID"), '')                               AS ORDER_ID,
  COALESCE(
    TRY_TO_DATE(NULLIF(TRIM(b."Order Date"), ''), 'MM/DD/YYYY'),
    TRY_TO_DATE(NULLIF(TRIM(b."Order Date"), ''), 'DD/MM/YYYY')
  )                                                            AS ORDER_DATE,
  COALESCE(
    TRY_TO_DATE(NULLIF(TRIM(b."Ship Date"), ''), 'MM/DD/YYYY'),
    TRY_TO_DATE(NULLIF(TRIM(b."Ship Date"), ''), 'DD/MM/YYYY')
  )                                                            AS SHIP_DATE,
  NULLIF(TRIM(b."Ship Mode"), '')                              AS SHIP_MODE,
  NULLIF(TRIM(b."Customer ID"), '')                            AS CUSTOMER_ID,
  NULLIF(TRIM(b."Customer Name"), '')                          AS CUSTOMER_NAME,
  NULLIF(TRIM(b."Segment"), '')                                AS SEGMENT,
  NULLIF(TRIM(b."Country"), '')                                AS COUNTRY,
  NULLIF(TRIM(b."City"), '')                                   AS CITY,
  NULLIF(TRIM(b."State"), '')                                  AS STATE,
  NULLIF(TRIM(b."Postal Code"), '')                            AS POSTAL_CODE,
  NULLIF(TRIM(b."Region"), '')                                 AS REGION,
  NULLIF(TRIM(b."Product ID"), '')                             AS PRODUCT_ID,
  NULLIF(TRIM(b."Category"), '')                               AS CATEGORY,
  NULLIF(TRIM(b."Sub-Category"), '')                           AS SUB_CATEGORY,
  NULLIF(TRIM(b."Product Name"), '')                           AS PRODUCT_NAME,
  TRY_TO_DECIMAL(NULLIF(TRIM(b."Sales"), ''), 38, 6)           AS SALES,
  TRY_TO_NUMBER(NULLIF(TRIM(b."Quantity"), ''), 38, 0)         AS QUANTITY,
  TRY_TO_DECIMAL(NULLIF(TRIM(b."Discount"), ''), 38, 6)        AS DISCOUNT,
  TRY_TO_DECIMAL(NULLIF(TRIM(b."Profit"), ''), 38, 6)          AS PROFIT
FROM SUPERSTORE.BRONZE.ORDERS b
WHERE TRY_TO_NUMBER(NULLIF(TRIM(b."Row ID"), ''), 38, 0) IS NOT NULL
  AND NULLIF(TRIM(b."Order ID"), '') IS NOT NULL;

CREATE OR REPLACE TABLE PEOPLE AS
SELECT
  NULLIF(TRIM(b."Person"), '') AS PERSON_NAME,
  NULLIF(TRIM(b."Region"), '') AS REGION
FROM SUPERSTORE.BRONZE.PEOPLE b
WHERE NULLIF(TRIM(b."Person"), '') IS NOT NULL;

CREATE OR REPLACE TABLE ORDER_RETURNS_DEDUP AS
SELECT DISTINCT NULLIF(TRIM(b."Order ID"), '') AS ORDER_ID
FROM SUPERSTORE.BRONZE.ORDER_RETURNS b
WHERE UPPER(NULLIF(TRIM(b."Returned"), '')) = 'YES'
  AND NULLIF(TRIM(b."Order ID"), '') IS NOT NULL;