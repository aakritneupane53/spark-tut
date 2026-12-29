# Silver and Gold Layer: Study Notes

Olist pipeline on Databricks. Diagram: `gold_star_schema.drawio`.

| Part | What it covers |
|---|---|
| 1 | Big picture |
| 2 | Silver: logic, steps, scripts |
| 3 | Gold: model, steps, scripts |
| 4 | Run order and reruns |
| 5 | Common mistakes |
| 6 | Test yourself |

---

## 1. Big picture

```
CSV files → stg (bronze) → tmp (silver) → tgt (gold)
            raw copy        clean rows     facts + dimensions
```

| Layer | Schema | Job | Example |
|---|---|---|---|
| Bronze | `olist.stg` | Store the file as it is, all text | price = `'59.00'` (text) |
| Silver | `olist.tmp` | Clean, convert, remove duplicates, reject bad rows | price = `59.00` (number) |
| Gold | `olist.tgt` | Shape the data for reports | price + `product_key` 512 |

**Rule:** silver fixes the data, gold models it. No surrogate keys or facts in silver.

---

## 2. Silver

### 2.1 The logic

Every table follows the same path:

```
stg.table → cleaned → typed → deduped → flagged → staged view
                                                    ├─ good rows → tmp.table
                                                    └─ bad rows  → tmp.reject_table
```

| Step | What it does | Input → output |
|---|---|---|
| `cleaned` | Trim spaces, blank → `NULL` | `' abc '` → `'abc'`, `''` → `NULL` |
| `typed` | Convert safely with `try_` functions | `'59.00'` → `59.00`, `'abc'` → `NULL` |
| `deduped` | Keep the newest copy of each key | 2 copies → 1 row |
| `flagged` | List every problem in `reject_reason` | price `'abc'` → `invalid_price` |

**Missing or invalid?** Compare the text with the converted value:

| Text | Converted | Result |
|---|---|---|
| `NULL` | `NULL` | `missing_price` |
| `'abc'` | `NULL` | `invalid_price` |
| `'-5'` | `-5.00` | `negative_price` |
| `'59.00'` | `59.00` | good |

That is why the view keeps both the text and the converted column.

### 2.2 The steps

1. Create the clean table and the reject table (once)
2. Create the staged view
3. `MERGE` good rows
4. `MERGE` bad rows
5. Check the counts

Run steps 2 to 5 in the same session, because a temp view disappears when the session ends. It stores no data, only the query.

### 2.3 Full example: order_items

**Step 1: tables.** The reject table keeps everything as text, so the bad value is not lost.

```sql
USE CATALOG olist;
CREATE SCHEMA IF NOT EXISTS tmp;
USE SCHEMA tmp;

CREATE TABLE IF NOT EXISTS order_items (
    order_id STRING,
    order_item_id INT,
    product_id STRING,
    seller_id STRING,
    shipping_limit_date TIMESTAMP,
    price DECIMAL(10,2),
    freight_value DECIMAL(10,2),
    source_file STRING,
    ingested_at TIMESTAMP,
    ingested_by STRING,
    processed_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS reject_order_items (
    order_id STRING,
    order_item_id STRING,
    product_id STRING,
    seller_id STRING,
    shipping_limit_date STRING,
    price STRING,
    freight_value STRING,
    source_file STRING,
    ingested_at TIMESTAMP,
    ingested_by STRING,
    reject_reason STRING,
    rejected_at TIMESTAMP
);
```

**Step 2: staged view.**

```sql
CREATE OR REPLACE TEMPORARY VIEW order_items_staged AS
WITH cleaned AS (
    SELECT
        NULLIF(TRIM(order_id), '') AS order_id,
        NULLIF(TRIM(order_item_id), '') AS order_item_id,
        NULLIF(TRIM(product_id), '') AS product_id,
        NULLIF(TRIM(seller_id), '') AS seller_id,
        NULLIF(TRIM(shipping_limit_date), '') AS shipping_limit_date,
        NULLIF(TRIM(price), '') AS price,
        NULLIF(TRIM(freight_value), '') AS freight_value,
        source_file,
        ingested_at,
        ingested_by
    FROM olist.stg.order_items
),
typed AS (
    SELECT *,
        try_cast(order_item_id AS INT) AS item_id_int,
        try_to_timestamp(shipping_limit_date, 'yyyy-MM-dd HH:mm:ss') AS shipping_ts,
        try_cast(price AS DECIMAL(10,2)) AS price_dec,
        try_cast(freight_value AS DECIMAL(10,2)) AS freight_dec
    FROM cleaned
),
deduped AS (
    SELECT *
    FROM typed
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY order_id, order_item_id
        ORDER BY ingested_at DESC, source_file DESC
    ) = 1
    OR order_id IS NULL
    OR order_item_id IS NULL
),
flagged AS (
    SELECT *,
        NULLIF(CONCAT_WS(', ',
            CASE WHEN order_id IS NULL THEN 'missing_order_id' END,
            CASE WHEN order_item_id IS NULL THEN 'missing_order_item_id'
                 WHEN item_id_int IS NULL THEN 'invalid_order_item_id' END,
            CASE WHEN product_id IS NULL THEN 'missing_product_id' END,
            CASE WHEN seller_id IS NULL THEN 'missing_seller_id' END,
            CASE WHEN shipping_limit_date IS NULL THEN 'missing_shipping_date'
                 WHEN shipping_ts IS NULL THEN 'invalid_shipping_date' END,
            CASE WHEN price IS NULL THEN 'missing_price'
                 WHEN price_dec IS NULL THEN 'invalid_price'
                 WHEN price_dec < 0 THEN 'negative_price' END,
            CASE WHEN freight_value IS NULL THEN 'missing_freight'
                 WHEN freight_dec IS NULL THEN 'invalid_freight'
                 WHEN freight_dec < 0 THEN 'negative_freight' END
        ), '') AS reject_reason
    FROM deduped
)
SELECT *, reject_reason IS NULL AS is_valid
FROM flagged;
```

- `OR order_id IS NULL` keeps every row without a key, so each one is rejected and not hidden as a "duplicate".
- `CONCAT_WS` skips `NULL`s. No problems gives `''`, and `NULLIF` turns that into `NULL`, so the row is valid.

**Step 3: good rows.**

```sql
MERGE INTO order_items AS t
USING (
    SELECT
        order_id,
        item_id_int AS order_item_id,
        product_id,
        seller_id,
        shipping_ts AS shipping_limit_date,
        price_dec AS price,
        freight_dec AS freight_value,
        source_file,
        ingested_at,
        ingested_by,
        current_timestamp() AS processed_at
    FROM order_items_staged
    WHERE is_valid
) AS s
ON t.order_id = s.order_id AND t.order_item_id = s.order_item_id
WHEN MATCHED AND s.ingested_at > t.ingested_at THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

| Row | Action |
|---|---|
| New key | Insert |
| Same key, newer data | Update |
| Same key, same data | Nothing |

**Step 4: bad rows.**

```sql
MERGE INTO reject_order_items AS t
USING (
    SELECT * EXCEPT (item_id_int, shipping_ts, price_dec, freight_dec, is_valid),
        current_timestamp() AS rejected_at
    FROM order_items_staged
    WHERE NOT is_valid
) AS s
ON  t.order_id <=> s.order_id
AND t.order_item_id <=> s.order_item_id
AND t.product_id <=> s.product_id
AND t.seller_id <=> s.seller_id
AND t.shipping_limit_date <=> s.shipping_limit_date
AND t.price <=> s.price
AND t.freight_value <=> s.freight_value
AND t.reject_reason <=> s.reject_reason
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE;
```

- `<=>` is `=` that also works with `NULL`: `NULL <=> NULL` is true. Bad rows often have `NULL`s.
- `NOT MATCHED BY SOURCE THEN DELETE` removes a reject once it has been fixed.

**Step 5: check.** `difference` must be 0.

```sql
SELECT *, bronze_rows - silver_rows - reject_rows AS difference
FROM (
    SELECT
        (SELECT COUNT(*) FROM olist.stg.order_items) AS bronze_rows,
        (SELECT COUNT(*) FROM order_items) AS silver_rows,
        (SELECT COUNT(*) FROM reject_order_items) AS reject_rows
);
```

Output: `112650, 112650, 0, 0`

If bronze has duplicates, `difference` shows how many copies were removed.

### 2.4 What changes for the other tables

Same script shape, different key and rules. Full scripts: `Databricks-Migration/Olist-Ecommerce/Silver`.

| Table | Key | Special rule | Rows |
|---|---|---|---|
| `customers` | `customer_id` | zip = 5 digits, state = 2 letters | 99,441 |
| `geolocation` | none | Must be inside Brazil; removes exact duplicates | 738,305 |
| `order_items` | `order_id` + `order_item_id` | Price and freight not negative | 112,650 |
| `order_payments` | `order_id` + `payment_sequential` | Value and installments not negative | 103,886 |
| `order_reviews` | `review_id` + `order_id` | Score 1 to 5; empty comment allowed | 99,224 |
| `orders` | `order_id` | Known status; approved and delivery dates may be empty | 99,441 |
| `products` | `product_id` | Missing category → `unknown` | 32,951 |
| `sellers` | `seller_id` | Same as customers | 3,095 |
| `product_categories` | `product_category_name` | Both names required | 71 |

Geolocation: 1,000,163 bronze = 738,305 silver + 27 rejected + 261,831 duplicates.

---

## 3. Gold

### 3.1 The model

A **star schema**: facts in the middle, dimensions around them.

| Table | One row per | Rows |
|---|---|---|
| `dim_date` | day, 2016 to 2018 | 1,096 |
| `dim_customer` | `customer_id` | 99,441 |
| `dim_product` | `product_id` | 32,951 |
| `dim_seller` | `seller_id` | 3,095 |
| `fact_sales` | order line | 112,650 |
| `fact_payments` | payment | 103,886 |
| `fact_reviews` | review + order | 99,224 |

| Word | Meaning | Example |
|---|---|---|
| Fact | Something that happened, with a number | A sale of 59.00 |
| Dimension | Describes who, what, when | A seller in campinas |
| Grain | What one row means | One row = one order line |
| Business key | ID from the source | `seller_id` |
| Surrogate key | Auto-increment number made by gold | `seller_key` = 87 |
| SCD1 | Changed value is overwritten, no history | campinas → santos |

### 3.2 Why the facts are separate

One order with 2 items and 2 payments, joined together:

| | Correct | After the join |
|---|---|---|
| Rows | 2 items, 2 payments | 4 |
| Total price | 118.00 | 236.00 |
| Total paid | 144.14 | 288.28 |

- **Items → orders is safe:** each item has one order. So they are merged into `fact_sales`.
- **Items → payments is not safe:** many on both sides, so the numbers repeat.

**Rule:** one fact table = one grain.

### 3.3 The steps

1. Create the dimensions, then the facts (once). A foreign key needs its parent table first.
2. Load the 4 dimensions. This creates the surrogate keys.
3. Load the 3 facts. They look up those keys.
4. Check counts and missing keys.

### 3.4 Create the dimensions

```sql
USE CATALOG olist;
CREATE SCHEMA IF NOT EXISTS tgt;
USE SCHEMA tgt;

CREATE TABLE IF NOT EXISTS dim_date (
    date_key BIGINT NOT NULL GENERATED ALWAYS AS IDENTITY,
    full_date DATE,
    year INT,
    quarter INT,
    month INT,
    month_name STRING,
    iso_year INT,
    iso_week INT,
    iso_day_of_week INT,
    day_name STRING,
    is_weekend BOOLEAN,
    CONSTRAINT pk_dim_date PRIMARY KEY (date_key)
);

CREATE TABLE IF NOT EXISTS dim_customer (
    customer_key BIGINT NOT NULL GENERATED ALWAYS AS IDENTITY,
    customer_id STRING,
    customer_unique_id STRING,
    zip_code_prefix STRING,
    city STRING,
    state STRING,
    processed_at TIMESTAMP,
    CONSTRAINT pk_dim_customer PRIMARY KEY (customer_key)
);

CREATE TABLE IF NOT EXISTS dim_product (
    product_key BIGINT NOT NULL GENERATED ALWAYS AS IDENTITY,
    product_id STRING,
    category_name STRING,
    category_name_english STRING,
    photos_qty INT,
    weight_g INT,
    length_cm INT,
    height_cm INT,
    width_cm INT,
    processed_at TIMESTAMP,
    CONSTRAINT pk_dim_product PRIMARY KEY (product_key)
);

CREATE TABLE IF NOT EXISTS dim_seller (
    seller_key BIGINT NOT NULL GENERATED ALWAYS AS IDENTITY,
    seller_id STRING,
    zip_code_prefix STRING,
    city STRING,
    state STRING,
    processed_at TIMESTAMP,
    CONSTRAINT pk_dim_seller PRIMARY KEY (seller_key)
);
```

- **Identity key:** the table creates the number, so never insert it. Numbers may skip.
- **`CONSTRAINT pk_...`** is the name of a rule, not a column.
- **Databricks does not enforce** primary or foreign keys. The checks must catch bad keys.

### 3.5 Create the facts

```sql
CREATE TABLE IF NOT EXISTS fact_sales (
    order_id STRING NOT NULL,
    order_item_id INT NOT NULL,
    customer_key BIGINT,
    product_key BIGINT,
    seller_key BIGINT,
    order_date_key BIGINT,
    order_status STRING,
    order_purchase_timestamp TIMESTAMP,
    order_approved_at TIMESTAMP,
    order_delivered_carrier_date TIMESTAMP,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP,
    shipping_limit_date TIMESTAMP,
    price DECIMAL(10,2),
    freight_value DECIMAL(10,2),
    ingested_at TIMESTAMP,
    processed_at TIMESTAMP,
    CONSTRAINT pk_fact_sales PRIMARY KEY (order_id, order_item_id),
    CONSTRAINT fk_sales_customer FOREIGN KEY (customer_key) REFERENCES dim_customer (customer_key),
    CONSTRAINT fk_sales_product FOREIGN KEY (product_key) REFERENCES dim_product (product_key),
    CONSTRAINT fk_sales_seller FOREIGN KEY (seller_key) REFERENCES dim_seller (seller_key),
    CONSTRAINT fk_sales_date FOREIGN KEY (order_date_key) REFERENCES dim_date (date_key)
);

CREATE TABLE IF NOT EXISTS fact_payments (
    order_id STRING NOT NULL,
    payment_sequential INT NOT NULL,
    customer_key BIGINT,
    order_date_key BIGINT,
    payment_type STRING,
    payment_installments INT,
    payment_value DECIMAL(10,2),
    ingested_at TIMESTAMP,
    processed_at TIMESTAMP,
    CONSTRAINT pk_fact_payments PRIMARY KEY (order_id, payment_sequential),
    CONSTRAINT fk_payments_customer FOREIGN KEY (customer_key) REFERENCES dim_customer (customer_key),
    CONSTRAINT fk_payments_date FOREIGN KEY (order_date_key) REFERENCES dim_date (date_key)
);

CREATE TABLE IF NOT EXISTS fact_reviews (
    review_id STRING NOT NULL,
    order_id STRING NOT NULL,
    customer_key BIGINT,
    order_date_key BIGINT,
    review_score INT,
    review_creation_date TIMESTAMP,
    review_answer_timestamp TIMESTAMP,
    ingested_at TIMESTAMP,
    processed_at TIMESTAMP,
    CONSTRAINT pk_fact_reviews PRIMARY KEY (review_id, order_id),
    CONSTRAINT fk_reviews_customer FOREIGN KEY (customer_key) REFERENCES dim_customer (customer_key),
    CONSTRAINT fk_reviews_date FOREIGN KEY (order_date_key) REFERENCES dim_date (date_key)
);
```

### 3.6 Load the dimensions

**Logic:** new → insert. Changed value → overwrite, same key. Same → nothing.

`NOT (old <=> new AND ...)` means "at least one column changed".

#### dim_date

It has no source table. `sequence` makes a list of days and `explode` turns the list into rows.

```sql
MERGE INTO dim_date AS t
USING (
    SELECT explode(sequence(DATE'2016-01-01', DATE'2018-12-31')) AS full_date
) AS s
ON t.full_date = s.full_date
WHEN NOT MATCHED THEN INSERT
    (full_date, year, quarter, month, month_name,
     iso_year, iso_week, iso_day_of_week, day_name, is_weekend)
VALUES
    (s.full_date, year(s.full_date), quarter(s.full_date), month(s.full_date),
     date_format(s.full_date, 'MMMM'),
     extract(YEAROFWEEK FROM s.full_date), weekofyear(s.full_date),
     extract(DAYOFWEEK_ISO FROM s.full_date),
     date_format(s.full_date, 'EEEE'),
     extract(DAYOFWEEK_ISO FROM s.full_date) >= 6);
```

| full_date | year | iso_year | iso_week | iso_day_of_week |
|---|---|---|---|---|
| 2017-11-23 (Thursday) | 2017 | 2017 | 47 | 4 |
| 2018-12-31 (Monday) | 2018 | **2019** | 1 | 1 |

For weekly reports, group by `iso_year` + `iso_week`, never `year` + `iso_week`.

#### dim_customer

Olist gives a new `customer_id` for every order. To count real people, use `customer_unique_id`.

```sql
MERGE INTO dim_customer AS t
USING olist.tmp.customers AS s
ON t.customer_id = s.customer_id
WHEN MATCHED AND NOT (t.customer_unique_id <=> s.customer_unique_id
                  AND t.zip_code_prefix <=> s.customer_zip_code_prefix
                  AND t.city <=> s.customer_city
                  AND t.state <=> s.customer_state) THEN UPDATE SET
    customer_unique_id = s.customer_unique_id,
    zip_code_prefix = s.customer_zip_code_prefix,
    city = s.customer_city,
    state = s.customer_state,
    processed_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT
    (customer_id, customer_unique_id, zip_code_prefix, city, state, processed_at)
VALUES
    (s.customer_id, s.customer_unique_id, s.customer_zip_code_prefix,
     s.customer_city, s.customer_state, current_timestamp());
```

#### dim_product

Adds the English category. `LEFT JOIN` keeps the 623 products without a translation, and `COALESCE` falls back to the original name.

`beleza_saude` → `health_beauty`, `pc_gamer` → `pc_gamer`

```sql
MERGE INTO dim_product AS t
USING (
    SELECT
        p.product_id,
        p.product_category_name AS category_name,
        COALESCE(c.product_category_name_english, p.product_category_name) AS category_name_english,
        p.product_photos_qty AS photos_qty,
        p.product_weight_g AS weight_g,
        p.product_length_cm AS length_cm,
        p.product_height_cm AS height_cm,
        p.product_width_cm AS width_cm
    FROM olist.tmp.products p
    LEFT JOIN olist.tmp.product_categories c
        ON p.product_category_name = c.product_category_name
) AS s
ON t.product_id = s.product_id
WHEN MATCHED AND NOT (t.category_name <=> s.category_name
                  AND t.category_name_english <=> s.category_name_english
                  AND t.photos_qty <=> s.photos_qty
                  AND t.weight_g <=> s.weight_g
                  AND t.length_cm <=> s.length_cm
                  AND t.height_cm <=> s.height_cm
                  AND t.width_cm <=> s.width_cm) THEN UPDATE SET
    category_name = s.category_name,
    category_name_english = s.category_name_english,
    photos_qty = s.photos_qty,
    weight_g = s.weight_g,
    length_cm = s.length_cm,
    height_cm = s.height_cm,
    width_cm = s.width_cm,
    processed_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT
    (product_id, category_name, category_name_english, photos_qty,
     weight_g, length_cm, height_cm, width_cm, processed_at)
VALUES
    (s.product_id, s.category_name, s.category_name_english, s.photos_qty,
     s.weight_g, s.length_cm, s.height_cm, s.width_cm, current_timestamp());
```

#### dim_seller

```sql
MERGE INTO dim_seller AS t
USING olist.tmp.sellers AS s
ON t.seller_id = s.seller_id
WHEN MATCHED AND NOT (t.zip_code_prefix <=> s.seller_zip_code_prefix
                  AND t.city <=> s.seller_city
                  AND t.state <=> s.seller_state) THEN UPDATE SET
    zip_code_prefix = s.seller_zip_code_prefix,
    city = s.seller_city,
    state = s.seller_state,
    processed_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT
    (seller_id, zip_code_prefix, city, state, processed_at)
VALUES
    (s.seller_id, s.seller_zip_code_prefix, s.seller_city,
     s.seller_state, current_timestamp());
```

### 3.7 Load the facts

**Surrogate key lookup:** join on the business key, take only the surrogate key.

```
seller_id '48436dad…' → dim_seller → seller_key 87
```

- **Why `LEFT JOIN`?** If a lookup finds nothing, the row stays with an empty key and the check catches it. `INNER JOIN` would silently drop it.
- **Why join `orders`?** Items, payments and reviews have no `customer_id` or purchase date. `orders` has both.
- **`GREATEST(...)`** takes the newer load time of the two tables, so a change in either one is picked up.
- **`INSERT *`** works here because facts have no identity column.

#### fact_sales

```sql
MERGE INTO fact_sales AS t
USING (
    SELECT
        i.order_id,
        i.order_item_id,
        c.customer_key,
        p.product_key,
        s.seller_key,
        d.date_key AS order_date_key,
        o.order_status,
        o.order_purchase_timestamp,
        o.order_approved_at,
        o.order_delivered_carrier_date,
        o.order_delivered_customer_date,
        o.order_estimated_delivery_date,
        i.shipping_limit_date,
        i.price,
        i.freight_value,
        GREATEST(o.ingested_at, i.ingested_at) AS ingested_at,
        current_timestamp() AS processed_at
    FROM olist.tmp.order_items i
    LEFT JOIN olist.tmp.orders o ON i.order_id = o.order_id
    LEFT JOIN dim_customer c ON o.customer_id = c.customer_id
    LEFT JOIN dim_product p ON i.product_id = p.product_id
    LEFT JOIN dim_seller s ON i.seller_id = s.seller_id
    LEFT JOIN dim_date d ON DATE(o.order_purchase_timestamp) = d.full_date
) AS s
ON t.order_id = s.order_id AND t.order_item_id = s.order_item_id
WHEN MATCHED AND s.ingested_at > t.ingested_at THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

#### fact_payments

```sql
MERGE INTO fact_payments AS t
USING (
    SELECT
        p.order_id,
        p.payment_sequential,
        c.customer_key,
        d.date_key AS order_date_key,
        p.payment_type,
        p.payment_installments,
        p.payment_value,
        GREATEST(o.ingested_at, p.ingested_at) AS ingested_at,
        current_timestamp() AS processed_at
    FROM olist.tmp.order_payments p
    LEFT JOIN olist.tmp.orders o ON p.order_id = o.order_id
    LEFT JOIN dim_customer c ON o.customer_id = c.customer_id
    LEFT JOIN dim_date d ON DATE(o.order_purchase_timestamp) = d.full_date
) AS s
ON t.order_id = s.order_id AND t.payment_sequential = s.payment_sequential
WHEN MATCHED AND s.ingested_at > t.ingested_at THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

#### fact_reviews

```sql
MERGE INTO fact_reviews AS t
USING (
    SELECT
        r.review_id,
        r.order_id,
        c.customer_key,
        d.date_key AS order_date_key,
        r.review_score,
        r.review_creation_date,
        r.review_answer_timestamp,
        GREATEST(o.ingested_at, r.ingested_at) AS ingested_at,
        current_timestamp() AS processed_at
    FROM olist.tmp.order_reviews r
    LEFT JOIN olist.tmp.orders o ON r.order_id = o.order_id
    LEFT JOIN dim_customer c ON o.customer_id = c.customer_id
    LEFT JOIN dim_date d ON DATE(o.order_purchase_timestamp) = d.full_date
) AS s
ON t.review_id = s.review_id AND t.order_id = s.order_id
WHEN MATCHED AND s.ingested_at > t.ingested_at THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

### 3.8 Check gold

**Check 1:** `row_count` must equal `expected`.

```sql
SELECT 'dim_date' AS table_name, COUNT(*) AS row_count, 1096 AS expected FROM dim_date
UNION ALL
SELECT 'dim_customer', COUNT(*), 99441 FROM dim_customer
UNION ALL
SELECT 'dim_product', COUNT(*), 32951 FROM dim_product
UNION ALL
SELECT 'dim_seller', COUNT(*), 3095 FROM dim_seller
UNION ALL
SELECT 'fact_sales', COUNT(*), 112650 FROM fact_sales
UNION ALL
SELECT 'fact_payments', COUNT(*), 103886 FROM fact_payments
UNION ALL
SELECT 'fact_reviews', COUNT(*), 99224 FROM fact_reviews;
```

**Check 2:** `missing_keys` must be 0.

```sql
SELECT 'fact_sales' AS table_name,
    COUNT_IF(customer_key IS NULL OR product_key IS NULL
          OR seller_key IS NULL OR order_date_key IS NULL) AS missing_keys
FROM fact_sales
UNION ALL
SELECT 'fact_payments', COUNT_IF(customer_key IS NULL OR order_date_key IS NULL) FROM fact_payments
UNION ALL
SELECT 'fact_reviews', COUNT_IF(customer_key IS NULL OR order_date_key IS NULL) FROM fact_reviews;
```

**Check 3:** the money must match the source: `13591643.70, 16008872.12`

```sql
SELECT
    (SELECT SUM(price) FROM fact_sales) AS total_price,
    (SELECT SUM(payment_value) FROM fact_payments) AS total_paid;
```

### 3.9 A first report

Sales by seller state:

```sql
SELECT s.state, SUM(f.price) AS sales
FROM fact_sales f
JOIN dim_seller s ON f.seller_key = s.seller_key
GROUP BY s.state
ORDER BY sales DESC
LIMIT 3;
```

| state | sales |
|---|---|
| SP | 8,753,396.21 |
| PR | 1,261,887.21 |
| MG | 1,011,564.74 |

---

## 4. Run order and reruns

| Order | What | How often |
|---|---|---|
| 1 | Bronze: `COPY INTO` | Every load |
| 2 | Silver: 9 notebooks, any order | Every load |
| 3 | Gold: 4 dimensions, any order | Every load |
| 4 | Gold: 3 facts, any order | Every load, after the dimensions |
| 5 | Checks | Every load |

The DDL notebooks run once, before the first load.

**Everything is safe to rerun:**

| Layer | Why running twice changes nothing |
|---|---|
| Bronze | `COPY INTO` skips files it has already loaded |
| Silver | `MERGE` updates only when `ingested_at` is newer |
| Dimensions | `MERGE` updates only when a value changed |
| Facts | `MERGE` updates only when `ingested_at` is newer |

---

## 5. Common mistakes

| Mistake | What happens |
|---|---|
| Loading facts before dimensions | Keys are empty, and a rerun does not fill them unless the data is newer |
| Dropping a dimension after loading facts | Its keys change, so facts point to the wrong rows |
| Joining `fact_sales` to `fact_payments` directly | Totals are too high |
| `COUNT(*)` on `fact_sales` to count orders | Counts lines; use `COUNT(DISTINCT order_id)` |
| `CAST` in place of `try_cast` | One bad value can stop the whole load |
| Counting canceled orders in `fact_sales` | 775 orders have no items and are missing; use `olist.tmp.orders` |
| Orders dated after 2018 | No date key found; extend `dim_date` first |

---

## 6. Test yourself

1. Why does the reject table store price as text?
2. Why use `<=>` and not `=` when matching rejects?
3. Why are payments not part of `fact_sales`?
4. Why must dimensions load before facts?
5. What does `missing_keys = 5` tell you?

**Answers**

1. A bad value like `'abc'` becomes `NULL` when converted, so the text is the only proof of what was wrong.
2. `NULL = NULL` is not true, so a bad row with a `NULL` would never match itself. Every run would delete it and insert it again, resetting `rejected_at`.
3. A payment belongs to an order, not to an item. Joining them repeats the numbers.
4. The dimensions create the surrogate keys that the facts look up.
5. Five rows did not find a dimension row. They were kept, not lost, thanks to `LEFT JOIN`.
