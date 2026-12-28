# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Tables
# MAGIC
# MAGIC Creates the 9 clean tables in `olist.tmp`.
# MAGIC
# MAGIC **Flow:** bronze (`stg`) → temp view (clean + check) → silver (`tmp`)
# MAGIC
# MAGIC - Good rows → `tmp.<table>`
# MAGIC - Bad rows → `tmp.<table>_rejects`, with the reason
# MAGIC
# MAGIC | Table | One row per |
# MAGIC |---|---|
# MAGIC | `customers` | `customer_id` |
# MAGIC | `geolocation` | location point (no unique key) |
# MAGIC | `order_items` | `order_id` + `order_item_id` |
# MAGIC | `order_payments` | `order_id` + `payment_sequential` |
# MAGIC | `order_reviews` | `review_id` + `order_id` |
# MAGIC | `orders` | `order_id` |
# MAGIC | `products` | `product_id` |
# MAGIC | `sellers` | `seller_id` |
# MAGIC | `product_categories` | `product_category_name` |
# MAGIC
# MAGIC **Types:** dates → `TIMESTAMP`, money → `DECIMAL(10,2)`, counts → `INT`, zip codes → `STRING` (`01037` stays `01037`)
# MAGIC
# MAGIC **Tracking columns:** `source_file`, `ingested_at`, `ingested_by` come from bronze. `processed_at` is when silver loaded the row.
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG olist;
# MAGIC CREATE SCHEMA IF NOT EXISTS tmp;
# MAGIC USE SCHEMA tmp;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS customers (
# MAGIC     customer_id STRING,
# MAGIC     customer_unique_id STRING,
# MAGIC     customer_zip_code_prefix STRING,
# MAGIC     customer_city STRING,
# MAGIC     customer_state STRING,
# MAGIC     source_file STRING,
# MAGIC     ingested_at TIMESTAMP,
# MAGIC     ingested_by STRING,
# MAGIC     processed_at TIMESTAMP
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS geolocation (
# MAGIC     geolocation_zip_code_prefix STRING,
# MAGIC     geolocation_lat DOUBLE,
# MAGIC     geolocation_lng DOUBLE,
# MAGIC     geolocation_city STRING,
# MAGIC     geolocation_state STRING,
# MAGIC     source_file STRING,
# MAGIC     ingested_at TIMESTAMP,
# MAGIC     ingested_by STRING,
# MAGIC     processed_at TIMESTAMP
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS order_items (
# MAGIC     order_id STRING,
# MAGIC     order_item_id INT,
# MAGIC     product_id STRING,
# MAGIC     seller_id STRING,
# MAGIC     shipping_limit_date TIMESTAMP,
# MAGIC     price DECIMAL(10,2),
# MAGIC     freight_value DECIMAL(10,2),
# MAGIC     source_file STRING,
# MAGIC     ingested_at TIMESTAMP,
# MAGIC     ingested_by STRING,
# MAGIC     processed_at TIMESTAMP
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS order_payments (
# MAGIC     order_id STRING,
# MAGIC     payment_sequential INT,
# MAGIC     payment_type STRING,
# MAGIC     payment_installments INT,
# MAGIC     payment_value DECIMAL(10,2),
# MAGIC     source_file STRING,
# MAGIC     ingested_at TIMESTAMP,
# MAGIC     ingested_by STRING,
# MAGIC     processed_at TIMESTAMP
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS order_reviews (
# MAGIC     review_id STRING,
# MAGIC     order_id STRING,
# MAGIC     review_score INT,
# MAGIC     review_comment_title STRING,
# MAGIC     review_comment_message STRING,
# MAGIC     review_creation_date TIMESTAMP,
# MAGIC     review_answer_timestamp TIMESTAMP,
# MAGIC     source_file STRING,
# MAGIC     ingested_at TIMESTAMP,
# MAGIC     ingested_by STRING,
# MAGIC     processed_at TIMESTAMP
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS orders (
# MAGIC     order_id STRING,
# MAGIC     customer_id STRING,
# MAGIC     order_status STRING,
# MAGIC     order_purchase_timestamp TIMESTAMP,
# MAGIC     order_approved_at TIMESTAMP,
# MAGIC     order_delivered_carrier_date TIMESTAMP,
# MAGIC     order_delivered_customer_date TIMESTAMP,
# MAGIC     order_estimated_delivery_date TIMESTAMP,
# MAGIC     source_file STRING,
# MAGIC     ingested_at TIMESTAMP,
# MAGIC     ingested_by STRING,
# MAGIC     processed_at TIMESTAMP
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS products (
# MAGIC     product_id STRING,
# MAGIC     product_category_name STRING,
# MAGIC     product_name_length INT,
# MAGIC     product_description_length INT,
# MAGIC     product_photos_qty INT,
# MAGIC     product_weight_g INT,
# MAGIC     product_length_cm INT,
# MAGIC     product_height_cm INT,
# MAGIC     product_width_cm INT,
# MAGIC     source_file STRING,
# MAGIC     ingested_at TIMESTAMP,
# MAGIC     ingested_by STRING,
# MAGIC     processed_at TIMESTAMP
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS sellers (
# MAGIC     seller_id STRING,
# MAGIC     seller_zip_code_prefix STRING,
# MAGIC     seller_city STRING,
# MAGIC     seller_state STRING,
# MAGIC     source_file STRING,
# MAGIC     ingested_at TIMESTAMP,
# MAGIC     ingested_by STRING,
# MAGIC     processed_at TIMESTAMP
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS product_categories (
# MAGIC     product_category_name STRING,
# MAGIC     product_category_name_english STRING,
# MAGIC     source_file STRING,
# MAGIC     ingested_at TIMESTAMP,
# MAGIC     ingested_by STRING,
# MAGIC     processed_at TIMESTAMP
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN olist.tmp; 

# COMMAND ----------

# MAGIC %md
# MAGIC # Silver Reject Tables
# MAGIC
# MAGIC Creates the 9 reject tables in `olist.tmp`, one per silver table: `<table>_rejects`.
# MAGIC
# MAGIC **Purpose:** keep bad rows so they can be checked and fixed, not lost.
# MAGIC
# MAGIC **Example:** `price = 'abc'` → saved in `order_items_rejects` with `reject_reason = 'invalid_price'`
# MAGIC
# MAGIC | Columns | Meaning |
# MAGIC |---|---|
# MAGIC | All bronze columns | Original values, unchanged |
# MAGIC | `reject_reason` | Why the row failed |
# MAGIC | `rejected_at` | When it was rejected |
# MAGIC
# MAGIC **Rejected:** missing key, or a value that can't be converted (text in a price, broken date)
# MAGIC
# MAGIC **Not rejected:** optional values that are empty, such as a review comment
# MAGIC
# MAGIC **Why the original values?** A failed conversion becomes `NULL`, so the bad value would be lost.
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG olist;
# MAGIC USE SCHEMA tmp;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS reject_customers (
# MAGIC     customer_id STRING,
# MAGIC     customer_unique_id STRING,
# MAGIC     customer_zip_code_prefix STRING,
# MAGIC     customer_city STRING,
# MAGIC     customer_state STRING,
# MAGIC     source_file STRING,
# MAGIC     ingested_at TIMESTAMP,
# MAGIC     ingested_by STRING,
# MAGIC     reject_reason STRING,
# MAGIC     rejected_at TIMESTAMP
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS reject_geolocation (
# MAGIC     geolocation_zip_code_prefix STRING,
# MAGIC     geolocation_lat STRING,
# MAGIC     geolocation_lng STRING,
# MAGIC     geolocation_city STRING,
# MAGIC     geolocation_state STRING,
# MAGIC     source_file STRING,
# MAGIC     ingested_at TIMESTAMP,
# MAGIC     ingested_by STRING,
# MAGIC     reject_reason STRING,
# MAGIC     rejected_at TIMESTAMP
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS reject_order_items (
# MAGIC     order_id STRING,
# MAGIC     order_item_id STRING,
# MAGIC     product_id STRING,
# MAGIC     seller_id STRING,
# MAGIC     shipping_limit_date STRING,
# MAGIC     price STRING,
# MAGIC     freight_value STRING,
# MAGIC     source_file STRING,
# MAGIC     ingested_at TIMESTAMP,
# MAGIC     ingested_by STRING,
# MAGIC     reject_reason STRING,
# MAGIC     rejected_at TIMESTAMP
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS reject_order_payments (
# MAGIC     order_id STRING,
# MAGIC     payment_sequential STRING,
# MAGIC     payment_type STRING,
# MAGIC     payment_installments STRING,
# MAGIC     payment_value STRING,
# MAGIC     source_file STRING,
# MAGIC     ingested_at TIMESTAMP,
# MAGIC     ingested_by STRING,
# MAGIC     reject_reason STRING,
# MAGIC     rejected_at TIMESTAMP
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS reject_order_reviews (
# MAGIC     review_id STRING,
# MAGIC     order_id STRING,
# MAGIC     review_score STRING,
# MAGIC     review_comment_title STRING,
# MAGIC     review_comment_message STRING,
# MAGIC     review_creation_date STRING,
# MAGIC     review_answer_timestamp STRING,
# MAGIC     source_file STRING,
# MAGIC     ingested_at TIMESTAMP,
# MAGIC     ingested_by STRING,
# MAGIC     reject_reason STRING,
# MAGIC     rejected_at TIMESTAMP
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS reject_orders (
# MAGIC     order_id STRING,
# MAGIC     customer_id STRING,
# MAGIC     order_status STRING,
# MAGIC     order_purchase_timestamp STRING,
# MAGIC     order_approved_at STRING,
# MAGIC     order_delivered_carrier_date STRING,
# MAGIC     order_delivered_customer_date STRING,
# MAGIC     order_estimated_delivery_date STRING,
# MAGIC     source_file STRING,
# MAGIC     ingested_at TIMESTAMP,
# MAGIC     ingested_by STRING,
# MAGIC     reject_reason STRING,
# MAGIC     rejected_at TIMESTAMP
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS reject_products (
# MAGIC     product_id STRING,
# MAGIC     product_category_name STRING,
# MAGIC     product_name_lenght STRING,
# MAGIC     product_description_lenght STRING,
# MAGIC     product_photos_qty STRING,
# MAGIC     product_weight_g STRING,
# MAGIC     product_length_cm STRING,
# MAGIC     product_height_cm STRING,
# MAGIC     product_width_cm STRING,
# MAGIC     source_file STRING,
# MAGIC     ingested_at TIMESTAMP,
# MAGIC     ingested_by STRING,
# MAGIC     reject_reason STRING,
# MAGIC     rejected_at TIMESTAMP
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS reject_sellers (
# MAGIC     seller_id STRING,
# MAGIC     seller_zip_code_prefix STRING,
# MAGIC     seller_city STRING,
# MAGIC     seller_state STRING,
# MAGIC     source_file STRING,
# MAGIC     ingested_at TIMESTAMP,
# MAGIC     ingested_by STRING,
# MAGIC     reject_reason STRING,
# MAGIC     rejected_at TIMESTAMP
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS reject_product_categories (
# MAGIC     product_category_name STRING,
# MAGIC     product_category_name_english STRING,
# MAGIC     source_file STRING,
# MAGIC     ingested_at TIMESTAMP,
# MAGIC     ingested_by STRING,
# MAGIC     reject_reason STRING,
# MAGIC     rejected_at TIMESTAMP
# MAGIC );

# COMMAND ----------

spark.sql("show tables in olist.tmp").display(truncate="False")

# COMMAND ----------



# COMMAND ----------



# COMMAND ----------

