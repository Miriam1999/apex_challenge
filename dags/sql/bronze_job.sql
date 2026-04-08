USE DATABASE SUPERSTORE;
USE SCHEMA BRONZE;

CREATE FILE FORMAT IF NOT EXISTS FF_CSV_BRONZE
  TYPE = CSV
  FIELD_DELIMITER = ','
  SKIP_HEADER = 1
  FIELD_OPTIONALLY_ENCLOSED_BY = '"'
  TRIM_SPACE = TRUE
  EMPTY_FIELD_AS_NULL = TRUE
  ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE;

-- ---------------------------------------------------------------------------
-- Superstore sources: upload orders.csv, people.csv, returns.csv to internal
-- stage (e.g. PUT file://... @SUPERSTORE.BRONZE.internal_stage/superstore/;)
-- Adjust @database.schema.stage if your stage name differs.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS ORDERS (
  "Row ID" VARCHAR,
  "Order ID" VARCHAR,
  "Order Date" VARCHAR,
  "Ship Date" VARCHAR,
  "Ship Mode" VARCHAR,
  "Customer ID" VARCHAR,
  "Customer Name" VARCHAR,
  "Segment" VARCHAR,
  "Country" VARCHAR,
  "City" VARCHAR,
  "State" VARCHAR,
  "Postal Code" VARCHAR,
  "Region" VARCHAR,
  "Product ID" VARCHAR,
  "Category" VARCHAR,
  "Sub-Category" VARCHAR,
  "Product Name" VARCHAR,
  "Sales" VARCHAR,
  "Quantity" VARCHAR,
  "Discount" VARCHAR,
  "Profit" VARCHAR
);

CREATE TABLE IF NOT EXISTS PEOPLE (
  "Person" VARCHAR,
  "Region" VARCHAR
);

CREATE TABLE IF NOT EXISTS ORDER_RETURNS (
  "Returned" VARCHAR,
  "Order ID" VARCHAR
);

TRUNCATE TABLE IF EXISTS ORDERS;
TRUNCATE TABLE IF EXISTS PEOPLE;
TRUNCATE TABLE IF EXISTS ORDER_RETURNS;

COPY INTO ORDERS
FROM @SUPERSTORE.BRONZE.internal_stage/
PATTERN = '(.*[/\\\\])?orders\\.csv$'
FILE_FORMAT = (FORMAT_NAME = 'FF_CSV_BRONZE')
FORCE = TRUE;

COPY INTO PEOPLE
FROM @SUPERSTORE.BRONZE.internal_stage/
PATTERN = '(.*[/\\\\])?people\\.csv$'
FILE_FORMAT = (FORMAT_NAME = 'FF_CSV_BRONZE')
FORCE = TRUE;

COPY INTO ORDER_RETURNS
FROM @SUPERSTORE.BRONZE.internal_stage/
PATTERN = '(.*[/\\\\])?returns\\.csv$'
FILE_FORMAT = (FORMAT_NAME = 'FF_CSV_BRONZE')
FORCE = TRUE;
