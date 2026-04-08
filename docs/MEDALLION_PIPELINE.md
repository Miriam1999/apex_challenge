# Superstore medallion pipeline: layers, SQL, and modeling decisions

This document explains what each SQL script does and **why** the pipeline is structured this way: bronze → silver → gold, star-schema-style dimensions, deduplication, and joins in `FCT_ORDER_LINES`.

Execution order in Airflow: `init_schemas_and_stage.sql` → `bronze_job.sql` → `silver_job.sql` → `gold_job.sql`.

---

## 1. Target data model (gold)

The gold layer is a **star schema** oriented around one fact table:

| Object | Role |
|--------|------|
| **FCT_ORDER_LINES** | Fact at **order-line grain** (one row per `Row ID` from the source orders file). |
| **DIM_CUSTOMER** | Customer attributes (natural key: `CUSTOMER_ID`). |
| **DIM_PRODUCT** | Product hierarchy and name (natural key: `PRODUCT_ID`). |
| **DIM_GEOGRAPHY** | Location context: country, city, state, postal code, region. |
| **DIM_DATE** | Calendar spine for order and ship dates (`DATE_SK` + calendar attributes). |
| **DIM_PERSON** | Regional manager from `people.csv` (join path: **Region** on the order line). |

Returns are modeled as a **boolean flag on each line** (`IS_RETURNED`), because `returns.csv` only identifies **orders**, not individual line items.

---

## 2. Why separate dimension tables?

**Decision:** Pull repeating business entities out of the fact into **dimensions** instead of denormalizing everything into one wide fact.

**Reasons:**

1. **Single version of truth per entity** — Customer name, segment, product category, and geography are stored once per natural key, not repeated on every order line. That reduces redundancy and keeps reporting consistent when you aggregate by customer or product.

2. **Cleaner facts** — The fact holds **keys and measures** (sales, quantity, discount, profit) plus degenerate keys (`ORDER_ID`, `ROW_ID`). Descriptive attributes live in dimensions, which matches common warehouse and BI patterns.

3. **Easier evolution** — You can extend a dimension (e.g. add customer tier) without widening the fact for every historical row, as long as the grain and keys stay coherent.

4. **Join-friendly analytics** — Tools and SQL patterns expect `FCT_*` ↔ `DIM_*` joins for slicing by customer, product, geo, date, or regional manager.

**Trade-off:** More joins at query time than one denormalized table. For this dataset size and Snowflake, that trade-off is usually acceptable and keeps the model understandable.

---

## 3. Infrastructure: `init_schemas_and_stage.sql`

**What it does**

- `CREATE DATABASE IF NOT EXISTS SUPERSTORE`
- Creates schemas **BRONZE**, **SILVER**, **GOLD**
- `CREATE STAGE IF NOT EXISTS BRONZE.internal_stage`

**Why**

- Ensures the database, layered schemas, and a landing **internal stage** exist **before** bronze runs, so `COPY INTO` does not fail on missing objects.
- Schemas separate **raw load**, **cleansed/typed**, and **curated star** concerns, which is the usual medallion split.

---

## 4. Bronze: `bronze_job.sql`

### 4.1 File format `FF_CSV_BRONZE`

CSV with header skipped, optional double quotes, trim, empty fields as null, and relaxed column-count mismatch handling.

**Why:** Bronze should accept the file **as-delivered** without failing on minor CSV quirks; strict typing and validation belong in silver.

### 4.2 Tables

- **ORDERS** — One column per CSV header, all **VARCHAR**.
- **PEOPLE** — Raw `Person`, `Region`.
- **ORDER_RETURNS** — Raw `Returned`, `Order ID` (table name avoids the reserved word **RETURNS** in SQL).

**Why VARCHAR everywhere:** Bronze is a **lossless landing zone**. You preserve source strings exactly enough to reload and re-parse; you do not commit to date/number formats here.

### 4.3 `TRUNCATE` + `COPY INTO`

Each run clears the bronze tables and reloads from the stage using **regex patterns** so files can live at the stage root or in a subfolder (`orders.csv`, `people.csv`, `returns.csv`).

**Why full replace in bronze:** Simple operational model for a file-based feed; silver/gold are rebuilt from the new bronze snapshot. Incremental bronze patterns (merge, CDC) were out of scope unless requirements change.

---

## 5. Silver: `silver_job.sql`

Silver is the **cleansed, typed** layer: stable column names, correct types, and business-ready filtering and deduplication where the sources are messy.

### 5.1 `SILVER.ORDERS`

**Transformations**

- `TRIM` + `NULLIF(..., '')` on strings to avoid blank strings where null is intended.
- Dates: `COALESCE(TRY_TO_DATE(..., 'MM/DD/YYYY'), TRY_TO_DATE(..., 'DD/MM/YYYY'))` for order and ship dates.
- Numbers: `TRY_TO_NUMBER` / `TRY_TO_DECIMAL` so bad values become null instead of failing the whole load.
- **Row filter:** require non-null parsed `ROW_ID` and non-empty `ORDER_ID`.

**Why**

- Superstore-style exports are often US (`MM/DD/YYYY`), but a second format guards against mixed or mislabeled files.
- `TRY_*` functions isolate parsing errors to nulls on bad cells rather than failing the entire pipeline.
- Dropping lines without a usable line id or order id protects gold joins and keeps the fact grain well-defined.

### 5.2 `SILVER.PEOPLE`

Trimmed `PERSON_NAME` and `REGION`; rows without a person name are dropped.

**Why:** Empty people rows add no value for regional manager attribution.

### 5.3 `SILVER.ORDER_RETURNS_DEDUP`

**Logic:** `DISTINCT` **order id** where `Returned` normalizes to **`YES`** (trim + upper).

**Why deduplicate**

- `returns.csv` repeats the same **Order ID** many times (likely one row per returned line or duplicate extracts).
- The modeled attribute is **“this order had a return”** at **order grain**, not “how many return rows existed in the file.”
- A deduped list gives a clean **LEFT JOIN** from order lines to a single key per returned order, which becomes `IS_RETURNED` on the fact without multiplying rows.

---

## 6. Gold: `gold_job.sql`

Gold builds **dimensions** and the **fact** with surrogate keys and joins. Each run uses `CREATE OR REPLACE TABLE` (full refresh of gold objects from silver).

### 6.1 `DIM_DATE`

**Logic**

- Unpivot **order** and **ship** dates from `SILVER.ORDERS` with `FLATTEN` + `ARRAY_CONSTRUCT` to get global **min** and **max** calendar dates.
- Generate every calendar day in that range (generator + `DATEADD`).
- `DATE_SK = YYYYMMDD` as a number; plus year, quarter, month, day-of-month, ISO day-of-week.

**Why**

- A **continuous date dimension** supports time-series reporting and consistent calendar attributes without computing them in every query.
- Including both order and ship dates in the bounds guarantees the spine covers **both** role-playing uses (order date vs ship date).
- `DATE_SK` as `YYYYMMDD` is stable, human-readable, and join-friendly.

**Edge case:** If there are no valid dates in silver orders, the date spine can be empty; date keys on the fact will null out until data exists.

### 6.2 `DIM_CUSTOMER` and `DIM_PRODUCT`

**Logic**

- From `SILVER.ORDERS`, keep rows with non-null natural key.
- **`QUALIFY ROW_NUMBER() ... PARTITION BY` natural key** = 1 to keep **one row per** `CUSTOMER_ID` or `PRODUCT_ID` when the source has conflicting attribute rows (tie-break by name / segment or product name).
- Assign **`CUSTOMER_SK` / `PRODUCT_SK`** with `ROW_NUMBER()` **after** that dedupe so surrogates are dense and aligned to the deduped set.

**Why separate dims**

- **Customer** and **product** are different business concepts with different keys and attributes; merging them would blur analytics and force awkward nullable columns.
- **Why dedupe:** Order files can repeat the same id with slightly different spelling or segment in edge cases; the dimension should expose **one** row per business key for consistent joins and to avoid **fan-out** (multiplying fact rows on join).

### 6.3 `DIM_GEOGRAPHY`

**Logic:** `SELECT DISTINCT` on country, city, state, postal code, region; surrogate `GEO_SK` via `ROW_NUMBER()`.

**Why a geography dimension instead of only denormalizing on the fact**

- Geography is modeled as a **conformed location entity** so you can analyze “same place” across many lines without repeating wide address columns in every fact design discussion.
- **Distinct** is enough here because the grain is the **full location tuple**; duplicates in orders collapse to one row.

**Join to the fact:** Match on all five attributes with **`NVL(column, '')`** so null-safe equality behaves consistently for keys that may be empty in source data.

### 6.4 `DIM_PERSON`

**Logic:** From `SILVER.PEOPLE`, **`QUALIFY ROW_NUMBER() PARTITION BY REGION`** so **at most one manager row per region** (tie-break by name).

**Why**

- `people.csv` is **region → manager**. Orders carry **Region**, so the fact can expose **`REGIONAL_MANAGER_SK`** for reporting.
- If the source ever had two names for one region, joining without dedupe would **duplicate fact rows**; partitioning guarantees a **1:region** dimension for a safe **many-to-one** join from lines to manager.

Surrogate keys are assigned **after** this dedupe, same pattern as customer/product.

### 6.5 `FCT_ORDER_LINES`

**Grain:** One row per `ROW_ID` from silver orders (order line).

**Content**

- Degenerate / natural: `ROW_ID`, `ORDER_ID`
- Foreign surrogates: `CUSTOMER_SK`, `PRODUCT_SK`, `GEO_SK`, `ORDER_DATE_SK`, `SHIP_DATE_SK`, `REGIONAL_MANAGER_SK`
- **Ship mode** left on the fact as a descriptive attribute (could be promoted to a small dimension later if it grows).
- **Measures:** `SALES`, `QUANTITY`, `DISCOUNT`, `PROFIT`
- **`IS_RETURNED`:** true if `ORDER_ID` appears in `ORDER_RETURNS_DEDUP`

**Why LEFT JOINs to dimensions**

- Preserves lines even if a dimension join misses (e.g. rare key mismatch); analysts see null SKs instead of dropped revenue.
- **Returns** use a **LEFT JOIN** to the deduped set so non-returned orders simply get `IS_RETURNED = FALSE`.

**Why returns are not a separate fact table in this design**

- With only **order-level** return keys, a second fact would either duplicate order grain or require arbitrary allocation to lines. A **flag on the line fact** matches the available data and answers “did this order (hence this line’s order) return?” without inventing line-level return quantities.

---

## 7. Summary of key design choices

| Topic | Decision |
|--------|-----------|
| Medallion layers | Bronze = raw strings + load; silver = typed + dedup returns + QC filters; gold = star schema + facts. |
| Dimension split | Customer, product, geography, date, and person are separate **conformed** dimensions for clarity and reuse. |
| Surrogate keys | Integer `*_SK` on dimensions; `DATE_SK` as `YYYYMMDD`. Assigned **after** deduplication to avoid gaps and join skew from duplicate natural keys. |
| Returns | Dedup **order ids** in silver; expose as **`IS_RETURNED`** on each order line in gold. |
| Regional manager | `DIM_PERSON` keyed by **region**; one row per region; join from order line’s **Region**. |
| Refresh strategy | Full rebuild of silver/gold tables per run (`CREATE OR REPLACE` / truncate + load in bronze), appropriate for batch file loads of this size. |

---

## 8. File reference

| File | Purpose |
|------|--------|
| `dags/sql/init_schemas_and_stage.sql` | Database, schemas, internal stage |
| `dags/sql/bronze_job.sql` | File format, bronze tables, `COPY INTO` |
| `dags/sql/silver_job.sql` | Typed `ORDERS`, `PEOPLE`, deduped `ORDER_RETURNS_DEDUP` |
| `dags/sql/gold_job.sql` | Dimensions + `FCT_ORDER_LINES` |
