# Silver Profiling Log

Results of profiling the bronze `stg_` tables. Use this file to validate the `tmp_` tables later.
Notebook: `src/notebooks/bronze/02_profiling_ingestion.ipynb`

## 1. Duplicates (profiled 2026-12-18)

| Table | Unique key | Total rows | Duplicates | Silver action |
|---|---|---|---|---|
| stg_customers | `customer_id` | 99,441 | 0 | none |
| stg_geolocation | full row | 1,000,163 | **261,831** | remove exact duplicates |
| stg_order_items | `order_id, order_item_id` | 112,650 | 0 | none |
| stg_order_payments | `order_id, payment_sequential` | 103,886 | 0 | none |
| stg_order_reviews | `review_id, order_id` | | 0 | none |
| stg_orders | `order_id` | 99,441 | 0 | none |
| stg_product_categories | `product_category_name` | 71 | 0 | none |
| stg_products | `product_id` | 32,951 | 0 | none |
| stg_sellers | `seller_id` | | 0 | none |

Notes:
- `review_id` alone repeats (one review linked to several orders), so the key is the pair.
- `customer_id` is new for every order; `customer_unique_id` is the real person (repeats expected).

## 2. NULLs (profiled 2026-12-18)

Tables with **no NULLs**: customers, geolocation, order_items, order_payments, product_categories, sellers.

| Table | Column | NULLs | Expected? | Silver action |
|---|---|---|---|---|
| stg_order_reviews | review_comment_title | 87,656 | yes (comment optional) | keep NULL |
| stg_order_reviews | review_comment_message | 58,247 | yes (comment optional) | keep NULL |
| stg_orders | order_approved_at | 160 | check by status | TBD |
| stg_orders | order_delivered_carrier_date | 1,783 | check by status | TBD |
| stg_orders | order_delivered_customer_date | 2,965 | check by status | TBD (flag if `delivered`) |
| stg_products | product_category_name | 610 | no | `COALESCE(..., 'unknown')` |
| stg_products | product_name_lenght | 610 | same 610 rows | keep NULL |
| stg_products | product_description_lenght | 610 | same 610 rows | keep NULL |
| stg_products | product_photos_qty | 610 | same 610 rows | keep NULL |
| stg_products | product_weight_g | 2 | no | keep NULL |
| stg_products | product_length_cm | 2 | no | keep NULL |
| stg_products | product_height_cm | 2 | no | keep NULL |
| stg_products | product_width_cm | 2 | no | keep NULL |

## 3. Blank strings
Skipped. Every string column gets `NULLIF(TRIM(col), '')` in silver anyway.

## 4. Rules for silver (collected so far)
- All string columns: `NULLIF(TRIM(col), '')`.
- `stg_geolocation`: remove exact duplicate rows.
- `stg_products`: rename `*_lenght` → `*_length`; NULL category → `'unknown'`.
- `stg_orders`: flag delivered orders missing a delivery date (pending check below).

## 5. Bad-cast handling (pipeline design, decided 2026-12-18)
All bronze columns are strings, so the pipeline must catch values that fail to cast on every run, not only during profiling.
- Cast with `try_cast`. Failure = `raw IS NOT NULL AND try_cast(raw) IS NULL`.
- Build `reject_reason` with `CONCAT_WS(', ', CASE ... END, ...)`; `''` = clean row.
- Clean rows → `MERGE INTO tmp_<entity>` (typed columns).
- Bad rows → `INSERT INTO tmp_<entity>_rejects` (raw values + `reject_reason` + `ingested_at`), so they can be fixed and reprocessed.
- Strict mode to start: any failed cast rejects the row. Loosen later if needed (reject only on required columns, flag the rest).

## 6. Open checks
- [ ] `stg_orders` NULLs grouped by `order_status`
- [ ] `try_cast` on string columns that should be numbers or dates
- [ ] Ranges (MIN/MAX on prices, weights, dates) and category values (`GROUP BY`)
- [ ] Fill in total rows for order_reviews and sellers
