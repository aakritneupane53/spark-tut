# Databricks notebook source
# MAGIC %sql
# MAGIC select * from read_files(
# MAGIC     "/Volumes/olist/raw/raw/olist_customers_dataset.csv",
# MAGIC     format=>"csv",
# MAGIC     header=> true,
# MAGIC     inferSchema=>true
# MAGIC ) limit 10;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS olist.stg.customers (
# MAGIC   customer_id              STRING,
# MAGIC   customer_unique_id       STRING,
# MAGIC   customer_zip_code_prefix STRING,
# MAGIC   customer_city            STRING,
# MAGIC   customer_state           STRING,
# MAGIC   source_file              STRING,
# MAGIC   ingested_at              TIMESTAMP,
# MAGIC   ingested_by              STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------



# COMMAND ----------

# MAGIC %sql
# MAGIC COPY INTO olist.stg.customers
# MAGIC FROM (
# MAGIC   SELECT
# MAGIC    *,
# MAGIC     _metadata.file_path  AS source_file,
# MAGIC     current_timestamp()  AS ingested_at,
# MAGIC     current_user()       AS ingested_by
# MAGIC   FROM '/Volumes/olist/raw/raw/olist_customers_dataset.csv'
# MAGIC )
# MAGIC FILEFORMAT = CSV
# MAGIC FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'false');

# COMMAND ----------

# MAGIC %sql
# MAGIC select 'loaded_file' as file, count(*) as data_count from olist.stg.customers
# MAGIC union all
# MAGIC select 'raw_file' as file, count(*) as data_count from (
# MAGIC     select * from read_files(
# MAGIC     "/Volumes/olist/raw/raw/olist_customers_dataset.csv",
# MAGIC     format=>"csv",
# MAGIC     header=> true,
# MAGIC     inferSchema=>true
# MAGIC ) 
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from read_files(
# MAGIC     "/Volumes/olist/raw/raw/olist_geolocation_dataset.csv",
# MAGIC     format=>"csv",
# MAGIC     header=> true,
# MAGIC     inferSchema=>true
# MAGIC ) limit 10;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS olist.stg.geolocation (
# MAGIC   geolocation_zip_code_prefix STRING,
# MAGIC   geolocation_lat             STRING,
# MAGIC   geolocation_lng             STRING,
# MAGIC   geolocation_city            STRING,
# MAGIC   geolocation_state           STRING,
# MAGIC   source_file                 STRING,
# MAGIC   ingested_at                 TIMESTAMP,
# MAGIC   ingested_by                 STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC COPY INTO olist.stg.geolocation
# MAGIC FROM (
# MAGIC   SELECT
# MAGIC     *,
# MAGIC     _metadata.file_path  AS source_file,
# MAGIC     current_timestamp()  AS ingested_at,
# MAGIC     current_user()       AS ingested_by
# MAGIC   FROM '/Volumes/olist/raw/raw/olist_geolocation_dataset.csv'
# MAGIC )
# MAGIC FILEFORMAT = CSV
# MAGIC FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'false');

# COMMAND ----------

# MAGIC %sql
# MAGIC -- validation: both counts must match
# MAGIC SELECT 'loaded_file' AS file, count(*) AS data_count FROM olist.stg.geolocation
# MAGIC UNION ALL
# MAGIC SELECT 'raw_file' AS file, count(*) AS data_count FROM read_files(
# MAGIC   '/Volumes/olist/raw/raw/olist_geolocation_dataset.csv',
# MAGIC   format => 'csv',
# MAGIC   header => true
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from read_files(
# MAGIC     "/Volumes/olist/raw/raw/olist_order_items_dataset.csv",
# MAGIC     format=>"csv",
# MAGIC     header=> true,
# MAGIC     inferSchema=>true
# MAGIC ) limit 10;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS olist.stg.order_items (
# MAGIC   order_id            STRING,
# MAGIC   order_item_id       STRING,
# MAGIC   product_id          STRING,
# MAGIC   seller_id           STRING,
# MAGIC   shipping_limit_date STRING,
# MAGIC   price               STRING,
# MAGIC   freight_value       STRING,
# MAGIC   source_file         STRING,
# MAGIC   ingested_at         TIMESTAMP,
# MAGIC   ingested_by         STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC COPY INTO olist.stg.order_items
# MAGIC FROM (
# MAGIC   SELECT
# MAGIC     *,
# MAGIC     _metadata.file_path  AS source_file,
# MAGIC     current_timestamp()  AS ingested_at,
# MAGIC     current_user()       AS ingested_by
# MAGIC   FROM '/Volumes/olist/raw/raw/olist_order_items_dataset.csv'
# MAGIC )
# MAGIC FILEFORMAT = CSV
# MAGIC FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'false');

# COMMAND ----------

# MAGIC %sql
# MAGIC -- validation: both counts must match
# MAGIC SELECT 'loaded_file' AS file, count(*) AS data_count FROM olist.stg.order_items
# MAGIC UNION ALL
# MAGIC SELECT 'raw_file' AS file, count(*) AS data_count FROM read_files(
# MAGIC   '/Volumes/olist/raw/raw/olist_order_items_dataset.csv',
# MAGIC   format => 'csv',
# MAGIC   header => true
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from read_files(
# MAGIC     "/Volumes/olist/raw/raw/olist_order_payments_dataset.csv",
# MAGIC     format=>"csv",
# MAGIC     header=> true,
# MAGIC     inferSchema=>true
# MAGIC ) limit 10;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS olist.stg.order_payments (
# MAGIC   order_id             STRING,
# MAGIC   payment_sequential   STRING,
# MAGIC   payment_type         STRING,
# MAGIC   payment_installments STRING,
# MAGIC   payment_value        STRING,
# MAGIC   source_file          STRING,
# MAGIC   ingested_at          TIMESTAMP,
# MAGIC   ingested_by          STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC COPY INTO olist.stg.order_payments
# MAGIC FROM (
# MAGIC   SELECT
# MAGIC     *,
# MAGIC     _metadata.file_path  AS source_file,
# MAGIC     current_timestamp()  AS ingested_at,
# MAGIC     current_user()       AS ingested_by
# MAGIC   FROM '/Volumes/olist/raw/raw/olist_order_payments_dataset.csv'
# MAGIC )
# MAGIC FILEFORMAT = CSV
# MAGIC FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'false');

# COMMAND ----------

# MAGIC %sql
# MAGIC -- validation: both counts must match
# MAGIC SELECT 'loaded_file' AS file, count(*) AS data_count FROM olist.stg.order_payments
# MAGIC UNION ALL
# MAGIC SELECT 'raw_file' AS file, count(*) AS data_count FROM read_files(
# MAGIC   '/Volumes/olist/raw/raw/olist_order_payments_dataset.csv',
# MAGIC   format => 'csv',
# MAGIC   header => true
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from read_files(
# MAGIC     "/Volumes/olist/raw/raw/olist_order_reviews_dataset.csv",
# MAGIC     format=>"csv",
# MAGIC     header=> true,
# MAGIC     inferSchema=>true
# MAGIC ) limit 10;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS olist.stg.order_reviews (
# MAGIC   review_id               STRING,
# MAGIC   order_id                STRING,
# MAGIC   review_score            STRING,
# MAGIC   review_comment_title    STRING,
# MAGIC   review_comment_message  STRING,
# MAGIC   review_creation_date    STRING,
# MAGIC   review_answer_timestamp STRING,
# MAGIC   source_file             STRING,
# MAGIC   ingested_at             TIMESTAMP,
# MAGIC   ingested_by             STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC COPY INTO olist.stg.order_reviews
# MAGIC FROM (
# MAGIC   SELECT
# MAGIC     *,
# MAGIC     _metadata.file_path  AS source_file,
# MAGIC     current_timestamp()  AS ingested_at,
# MAGIC     current_user()       AS ingested_by
# MAGIC   FROM '/Volumes/olist/raw/raw/olist_order_reviews_dataset.csv'
# MAGIC )
# MAGIC FILEFORMAT = CSV
# MAGIC FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'false', 'multiLine' = 'true', 'escape' = '"');

# COMMAND ----------

# MAGIC %sql
# MAGIC -- validation: both counts must match
# MAGIC SELECT 'loaded_file' AS file, count(*) AS data_count FROM olist.stg.order_reviews
# MAGIC UNION ALL
# MAGIC SELECT 'raw_file' AS file, count(*) AS data_count FROM read_files(
# MAGIC   '/Volumes/olist/raw/raw/olist_order_reviews_dataset.csv',
# MAGIC   format => 'csv',
# MAGIC   header => true,
# MAGIC   multiLine => true,
# MAGIC   escape => '"'
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from read_files(
# MAGIC     "/Volumes/olist/raw/raw/olist_orders_dataset.csv",
# MAGIC     format=>"csv",
# MAGIC     header=> true,
# MAGIC     inferSchema=>true
# MAGIC ) limit 10;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS olist.stg.orders (
# MAGIC   order_id                      STRING,
# MAGIC   customer_id                   STRING,
# MAGIC   order_status                  STRING,
# MAGIC   order_purchase_timestamp      STRING,
# MAGIC   order_approved_at             STRING,
# MAGIC   order_delivered_carrier_date  STRING,
# MAGIC   order_delivered_customer_date STRING,
# MAGIC   order_estimated_delivery_date STRING,
# MAGIC   source_file                   STRING,
# MAGIC   ingested_at                   TIMESTAMP,
# MAGIC   ingested_by                   STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC COPY INTO olist.stg.orders
# MAGIC FROM (
# MAGIC   SELECT
# MAGIC     *,
# MAGIC     _metadata.file_path  AS source_file,
# MAGIC     current_timestamp()  AS ingested_at,
# MAGIC     current_user()       AS ingested_by
# MAGIC   FROM '/Volumes/olist/raw/raw/olist_orders_dataset.csv'
# MAGIC )
# MAGIC FILEFORMAT = CSV
# MAGIC FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'false');

# COMMAND ----------

# MAGIC %sql
# MAGIC -- validation: both counts must match
# MAGIC SELECT 'loaded_file' AS file, count(*) AS data_count FROM olist.stg.orders
# MAGIC UNION ALL
# MAGIC SELECT 'raw_file' AS file, count(*) AS data_count FROM read_files(
# MAGIC   '/Volumes/olist/raw/raw/olist_orders_dataset.csv',
# MAGIC   format => 'csv',
# MAGIC   header => true
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS olist.stg.products (
# MAGIC   product_id                 STRING,
# MAGIC   product_category_name      STRING,
# MAGIC   product_name_lenght        STRING,
# MAGIC   product_description_lenght STRING,
# MAGIC   product_photos_qty         STRING,
# MAGIC   product_weight_g           STRING,
# MAGIC   product_length_cm          STRING,
# MAGIC   product_height_cm          STRING,
# MAGIC   product_width_cm           STRING,
# MAGIC   source_file                STRING,
# MAGIC   ingested_at                TIMESTAMP,
# MAGIC   ingested_by                STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC COPY INTO olist.stg.products
# MAGIC FROM (
# MAGIC   SELECT
# MAGIC     *,
# MAGIC     _metadata.file_path  AS source_file,
# MAGIC     current_timestamp()  AS ingested_at,
# MAGIC     current_user()       AS ingested_by
# MAGIC   FROM '/Volumes/olist/raw/raw/olist_products_dataset.csv'
# MAGIC )
# MAGIC FILEFORMAT = CSV
# MAGIC FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'false');

# COMMAND ----------

# MAGIC %sql
# MAGIC -- validation: both counts must match
# MAGIC SELECT 'loaded_file' AS file, count(*) AS data_count FROM olist.stg.products
# MAGIC UNION ALL
# MAGIC SELECT 'raw_file' AS file, count(*) AS data_count FROM read_files(
# MAGIC   '/Volumes/olist/raw/raw/olist_products_dataset.csv',
# MAGIC   format => 'csv',
# MAGIC   header => true
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS olist.stg.sellers (
# MAGIC   seller_id              STRING,
# MAGIC   seller_zip_code_prefix STRING,
# MAGIC   seller_city            STRING,
# MAGIC   seller_state           STRING,
# MAGIC   source_file            STRING,
# MAGIC   ingested_at            TIMESTAMP,
# MAGIC   ingested_by            STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC COPY INTO olist.stg.sellers
# MAGIC FROM (
# MAGIC   SELECT
# MAGIC     *,
# MAGIC     _metadata.file_path  AS source_file,
# MAGIC     current_timestamp()  AS ingested_at,
# MAGIC     current_user()       AS ingested_by
# MAGIC   FROM '/Volumes/olist/raw/raw/olist_sellers_dataset.csv'
# MAGIC )
# MAGIC FILEFORMAT = CSV
# MAGIC FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'false');

# COMMAND ----------

# MAGIC %sql
# MAGIC -- validation: both counts must match
# MAGIC SELECT 'loaded_file' AS file, count(*) AS data_count FROM olist.stg.sellers
# MAGIC UNION ALL
# MAGIC SELECT 'raw_file' AS file, count(*) AS data_count FROM read_files(
# MAGIC   '/Volumes/olist/raw/raw/olist_sellers_dataset.csv',
# MAGIC   format => 'csv',
# MAGIC   header => true
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS olist.stg.product_categories (
# MAGIC   product_category_name         STRING,
# MAGIC   product_category_name_english STRING,
# MAGIC   source_file                   STRING,
# MAGIC   ingested_at                   TIMESTAMP,
# MAGIC   ingested_by                   STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC COPY INTO olist.stg.product_categories
# MAGIC FROM (
# MAGIC   SELECT
# MAGIC     *,
# MAGIC     _metadata.file_path  AS source_file,
# MAGIC     current_timestamp()  AS ingested_at,
# MAGIC     current_user()       AS ingested_by
# MAGIC   FROM '/Volumes/olist/raw/raw/product_category_name_translation.csv'
# MAGIC )
# MAGIC FILEFORMAT = CSV
# MAGIC FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'false');

# COMMAND ----------

# MAGIC %sql
# MAGIC -- validation: both counts must match
# MAGIC SELECT 'loaded_file' AS file, count(*) AS data_count FROM olist.stg.product_categories
# MAGIC UNION ALL
# MAGIC SELECT 'raw_file' AS file, count(*) AS data_count FROM read_files(
# MAGIC   '/Volumes/olist/raw/raw/product_category_name_translation.csv',
# MAGIC   format => 'csv',
# MAGIC   header => true
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC ## Checking the top 10 records of each and every table

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM olist.stg.customers LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM olist.stg.geolocation LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM olist.stg.order_items LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM olist.stg.order_payments LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM olist.stg.order_reviews LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM olist.stg.orders LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM olist.stg.products LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM olist.stg.sellers LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM olist.stg.product_categories LIMIT 10;

# COMMAND ----------



# COMMAND ----------

