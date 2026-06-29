-- =============================================================
-- FUNCTION: bronze.load_bronze
-- Description : Load all raw CSV files into the Bronze layer
--               with per-table metrics, error handling, and
--               a final summary report.
-- Compatible  : PostgreSQL 9.4+  (uses FUNCTION, not PROCEDURE)
-- =============================================================

CREATE OR REPLACE FUNCTION bronze.load_bronze()
    RETURNS VOID
    LANGUAGE plpgsql
AS
$$

DECLARE
    -- ── Metric variables ──────────────────────────────────────
    v_start_time    TIMESTAMP;
    v_end_time      TIMESTAMP;
    v_proc_start    TIMESTAMP := clock_timestamp();
    v_rows_loaded   INT;

    -- ── Error state ───────────────────────────────────────────
    v_error_message TEXT;
    v_error_detail  TEXT;

    -- ── Summary accumulators ──────────────────────────────────
    v_total_rows    INT       := 0;
    v_total_tables  INT       := 0;

    -- ── Metrics log table (session-scoped) ───────────────────
    /*  We use a TEMP table so the metrics survive inside the
        procedure but are discarded after the session ends.   */

BEGIN


    RAISE NOTICE 'Create Schema bronze';

    CREATE SCHEMA IF NOT EXISTS bronze;

    -- ── Create a temp metrics table (idempotent) ──────────────
    CREATE TEMP TABLE IF NOT EXISTS bronze_load_metrics
    (
        table_name    VARCHAR(100),
        status        VARCHAR(20), -- 'SUCCESS' | 'FAILED'
        rows_loaded   INT,
        start_time    TIMESTAMP,
        end_time      TIMESTAMP,
        duration_ms   NUMERIC(12, 2),
        error_message TEXT
    ) ON COMMIT PRESERVE ROWS;

    TRUNCATE bronze_load_metrics; -- fresh run each call

    RAISE NOTICE '=======================================================';
    RAISE NOTICE ' Bronze Layer Load  –  started at %', v_proc_start;
    RAISE NOTICE '=======================================================';


    -- ═══════════════════════════════════════════════════════════
    -- 1. CUSTOMERS
    -- ═══════════════════════════════════════════════════════════
    v_start_time := clock_timestamp();
    BEGIN
        CREATE TEMP TABLE temp_customers
        (
            customer_id              VARCHAR(100),
            customer_unique_id       VARCHAR(100),
            customer_zip_code_prefix VARCHAR(30),
            customer_city            VARCHAR(50),
            customer_state           VARCHAR(50)
        ) ON COMMIT DROP;

        COPY temp_customers
            FROM 'D:\Dataset\archive\olist_customers_dataset.csv'
            WITH (FORMAT CSV, HEADER TRUE, DELIMITER ',', QUOTE '"');

        CREATE TABLE IF NOT EXISTS bronze.customers
        (
            customer_id              VARCHAR(100),
            customer_unique_id       VARCHAR(100),
            customer_zip_code_prefix VARCHAR(30),
            customer_city            VARCHAR(50),
            customer_state           VARCHAR(50),
            source_file              VARCHAR(100),
            loaded_at                TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );

        INSERT INTO bronze.customers (customer_id, customer_unique_id, customer_zip_code_prefix,
                                      customer_city, customer_state, source_file, loaded_at)
        SELECT customer_id,
               customer_unique_id,
               customer_zip_code_prefix,
               customer_city,
               customer_state,
               'olist_customers_dataset.csv',
               CURRENT_TIMESTAMP
        FROM temp_customers;

        GET DIAGNOSTICS v_rows_loaded = ROW_COUNT;
        v_end_time := clock_timestamp();

        INSERT INTO bronze_load_metrics
        VALUES ('bronze.customers', 'SUCCESS', v_rows_loaded,
                v_start_time, v_end_time,
                ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2),
                NULL);

        RAISE NOTICE '=======================================================';
        RAISE NOTICE 'Summary : customers';
        RAISE NOTICE 'Total row : %', v_rows_loaded;
        RAISE NOTICE 'Start at  %', v_start_time;
        RAISE NOTICE 'End at    %', v_end_time;
        RAISE NOTICE 'Duration  % ms', ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2);
        RAISE NOTICE '=======================================================';

    EXCEPTION
        WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS
                v_error_message = MESSAGE_TEXT,
                v_error_detail = PG_EXCEPTION_DETAIL;
            v_end_time := clock_timestamp();

            INSERT INTO bronze_load_metrics
            VALUES ('bronze.customers', 'FAILED', 0,
                    v_start_time, v_end_time,
                    ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2),
                    v_error_message || ' | ' || COALESCE(v_error_detail, ''));
            RAISE NOTICE '=======================================================';
            RAISE NOTICE 'Summary : customers';
            RAISE NOTICE 'FAILED – %', v_error_message;
            RAISE NOTICE 'Start at  %', v_start_time;
            RAISE NOTICE 'End at    %', v_end_time;
            RAISE NOTICE 'Duration  % ms', ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2);
            RAISE NOTICE '=======================================================';
    END;


    -- ═══════════════════════════════════════════════════════════
    -- 2. GEOLOCATION
    -- ═══════════════════════════════════════════════════════════
    v_start_time := clock_timestamp();
    BEGIN
        CREATE TEMP TABLE temp_geolocation
        (
            geolocation_zip_code_prefix VARCHAR(30),
            geolocation_lat             DECIMAL(15, 12),
            geolocation_lng             DECIMAL(15, 12),
            geolocation_city            VARCHAR(100),
            geolocation_state           VARCHAR(50)
        ) ON COMMIT DROP;

        COPY temp_geolocation
            FROM 'D:\Dataset\archive\olist_geolocation_dataset.csv'
            WITH (FORMAT CSV, HEADER TRUE, DELIMITER ',', QUOTE '"');

        CREATE TABLE IF NOT EXISTS bronze.geolocation
        (
            geolocation_zip_code_prefix VARCHAR(30),
            geolocation_lat             DECIMAL(15, 12),
            geolocation_lng             DECIMAL(15, 12),
            geolocation_city            VARCHAR(100),
            geolocation_state           VARCHAR(50),
            source_file                 VARCHAR(100),
            loaded_at                   TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );

        INSERT INTO bronze.geolocation (geolocation_zip_code_prefix, geolocation_lat, geolocation_lng,
                                        geolocation_city, geolocation_state, source_file, loaded_at)
        SELECT geolocation_zip_code_prefix,
               geolocation_lat,
               geolocation_lng,
               geolocation_city,
               geolocation_state,
               'olist_geolocation_dataset.csv',
               CURRENT_TIMESTAMP
        FROM temp_geolocation;

        GET DIAGNOSTICS v_rows_loaded = ROW_COUNT;
        v_end_time := clock_timestamp();

        INSERT INTO bronze_load_metrics
        VALUES ('bronze.geolocation', 'SUCCESS', v_rows_loaded,
                v_start_time, v_end_time,
                ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2),
                NULL);

        RAISE NOTICE '=======================================================';
        RAISE NOTICE 'Summary : geolocation';
        RAISE NOTICE 'Total row : %', v_rows_loaded;
        RAISE NOTICE 'Start at  %', v_start_time;
        RAISE NOTICE 'End at    %', v_end_time;
        RAISE NOTICE 'Duration  % ms', ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2);
        RAISE NOTICE '=======================================================';

    EXCEPTION
        WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS
                v_error_message = MESSAGE_TEXT,
                v_error_detail = PG_EXCEPTION_DETAIL;
            v_end_time := clock_timestamp();

            INSERT INTO bronze_load_metrics
            VALUES ('bronze.geolocation', 'FAILED', 0,
                    v_start_time, v_end_time,
                    ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2),
                    v_error_message || ' | ' || COALESCE(v_error_detail, ''));
            RAISE NOTICE '=======================================================';
            RAISE NOTICE 'Summary : geolocation';
            RAISE NOTICE 'FAILED – %', v_error_message;
            RAISE NOTICE 'Start at  %', v_start_time;
            RAISE NOTICE 'End at    %', v_end_time;
            RAISE NOTICE 'Duration  % ms', ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2);
            RAISE NOTICE '=======================================================';
    END;


    -- ═══════════════════════════════════════════════════════════
    -- 3. ORDER ITEMS
    -- ═══════════════════════════════════════════════════════════
    v_start_time := clock_timestamp();
    BEGIN
        CREATE TEMP TABLE temp_order_items
        (
            order_id            VARCHAR(100),
            order_item_id       INT,
            product_id          VARCHAR(100),
            seller_id           VARCHAR(100),
            shipping_limit_date TIMESTAMP,
            price               DECIMAL(10, 2),
            freight_value       DECIMAL(10, 2)
        ) ON COMMIT DROP;

        COPY temp_order_items
            FROM 'D:\Dataset\archive\olist_order_items_dataset.csv'
            WITH (FORMAT CSV, HEADER TRUE, DELIMITER ',', QUOTE '"');

        CREATE TABLE IF NOT EXISTS bronze.order_items
        (
            order_id            VARCHAR(100),
            order_item_id       INT,
            product_id          VARCHAR(100),
            seller_id           VARCHAR(100),
            shipping_limit_date TIMESTAMP,
            price               DECIMAL(10, 2),
            freight_value       DECIMAL(10, 2),
            source_file         VARCHAR(100),
            loaded_at           TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );

        INSERT INTO bronze.order_items (order_id, order_item_id, product_id, seller_id,
                                        shipping_limit_date, price, freight_value, source_file, loaded_at)
        SELECT order_id,
               order_item_id,
               product_id,
               seller_id,
               shipping_limit_date,
               price,
               freight_value,
               'olist_order_items_dataset.csv',
               CURRENT_TIMESTAMP
        FROM temp_order_items;

        GET DIAGNOSTICS v_rows_loaded = ROW_COUNT;
        v_end_time := clock_timestamp();

        INSERT INTO bronze_load_metrics
        VALUES ('bronze.order_items', 'SUCCESS', v_rows_loaded,
                v_start_time, v_end_time,
                ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2),
                NULL);

        RAISE NOTICE '=======================================================';
        RAISE NOTICE 'Summary : order_items';
        RAISE NOTICE 'Total row : %', v_rows_loaded;
        RAISE NOTICE 'Start at  %', v_start_time;
        RAISE NOTICE 'End at    %', v_end_time;
        RAISE NOTICE 'Duration  % ms', ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2);
        RAISE NOTICE '=======================================================';

    EXCEPTION
        WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS
                v_error_message = MESSAGE_TEXT,
                v_error_detail = PG_EXCEPTION_DETAIL;
            v_end_time := clock_timestamp();

            INSERT INTO bronze_load_metrics
            VALUES ('bronze.order_items', 'FAILED', 0,
                    v_start_time, v_end_time,
                    ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2),
                    v_error_message || ' | ' || COALESCE(v_error_detail, ''));
            RAISE NOTICE '=======================================================';
            RAISE NOTICE 'Summary : order_items';
            RAISE NOTICE 'FAILED – %', v_error_message;
            RAISE NOTICE 'Start at  %', v_start_time;
            RAISE NOTICE 'End at    %', v_end_time;
            RAISE NOTICE 'Duration  % ms', ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2);
            RAISE NOTICE '=======================================================';
    END;


    -- ═══════════════════════════════════════════════════════════
    -- 4. PAYMENTS
    -- ═══════════════════════════════════════════════════════════
    v_start_time := clock_timestamp();
    BEGIN
        CREATE TEMP TABLE temp_payments
        (
            order_id             VARCHAR(100),
            payment_sequential   INT,
            payment_type         VARCHAR(50),
            payment_installments INT,
            payment_value        DECIMAL(10, 2)
        ) ON COMMIT DROP;

        COPY temp_payments
            FROM 'D:\Dataset\archive\olist_order_payments_dataset.csv'
            WITH (FORMAT CSV, HEADER TRUE, DELIMITER ',', QUOTE '"');

        CREATE TABLE IF NOT EXISTS bronze.payments
        (
            order_id             VARCHAR(100),
            payment_sequential   INT,
            payment_type         VARCHAR(50),
            payment_installments INT,
            payment_value        DECIMAL(10, 2),
            source_file          VARCHAR(100),
            loaded_at            TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );

        INSERT INTO bronze.payments (order_id, payment_sequential, payment_type,
                                     payment_installments, payment_value, source_file, loaded_at)
        SELECT order_id,
               payment_sequential,
               payment_type,
               payment_installments,
               payment_value,
               'olist_order_payments_dataset.csv',
               CURRENT_TIMESTAMP
        FROM temp_payments;

        GET DIAGNOSTICS v_rows_loaded = ROW_COUNT;
        v_end_time := clock_timestamp();

        INSERT INTO bronze_load_metrics
        VALUES ('bronze.payments', 'SUCCESS', v_rows_loaded,
                v_start_time, v_end_time,
                ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2),
                NULL);

        RAISE NOTICE '=======================================================';
        RAISE NOTICE 'Summary : payments';
        RAISE NOTICE 'Total row : %', v_rows_loaded;
        RAISE NOTICE 'Start at  %', v_start_time;
        RAISE NOTICE 'End at    %', v_end_time;
        RAISE NOTICE 'Duration  % ms', ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2);
        RAISE NOTICE '=======================================================';

    EXCEPTION
        WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS
                v_error_message = MESSAGE_TEXT,
                v_error_detail = PG_EXCEPTION_DETAIL;
            v_end_time := clock_timestamp();

            INSERT INTO bronze_load_metrics
            VALUES ('bronze.payments', 'FAILED', 0,
                    v_start_time, v_end_time,
                    ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2),
                    v_error_message || ' | ' || COALESCE(v_error_detail, ''));
            RAISE NOTICE '=======================================================';
            RAISE NOTICE 'Summary : payments';
            RAISE NOTICE 'FAILED – %', v_error_message;
            RAISE NOTICE 'Start at  %', v_start_time;
            RAISE NOTICE 'End at    %', v_end_time;
            RAISE NOTICE 'Duration  % ms', ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2);
            RAISE NOTICE '=======================================================';
    END;


    -- ═══════════════════════════════════════════════════════════
    -- 5. ORDER REVIEWS
    -- ═══════════════════════════════════════════════════════════
    v_start_time := clock_timestamp();
    BEGIN
        CREATE TEMP TABLE temp_order_review
        (
            review_id               VARCHAR(100),
            order_id                VARCHAR(100),
            review_score            INT,
            review_comment_title    TEXT,
            review_comment_message  TEXT,
            review_creation_date    TIMESTAMP,
            review_answer_timestamp TIMESTAMP
        ) ON COMMIT DROP;

        COPY temp_order_review
            FROM 'D:\Dataset\archive\olist_order_reviews_dataset.csv'
            WITH (FORMAT CSV, HEADER TRUE, DELIMITER ',', QUOTE '"');

        CREATE TABLE IF NOT EXISTS bronze.order_review
        (
            review_id               VARCHAR(100),
            order_id                VARCHAR(100),
            review_score            INT,
            review_comment_title    TEXT,
            review_comment_message  TEXT,
            review_creation_date    TIMESTAMP,
            review_answer_timestamp TIMESTAMP,
            source_file             VARCHAR(100),
            loaded_at               TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );

        INSERT INTO bronze.order_review (review_id, order_id, review_score,
                                         review_comment_title, review_comment_message,
                                         review_creation_date, review_answer_timestamp,
                                         source_file, loaded_at)
        SELECT review_id,
               order_id,
               review_score,
               review_comment_title,
               review_comment_message,
               review_creation_date,
               review_answer_timestamp,
               'olist_order_reviews_dataset.csv',
               CURRENT_TIMESTAMP
        FROM temp_order_review;

        GET DIAGNOSTICS v_rows_loaded = ROW_COUNT;
        v_end_time := clock_timestamp();

        INSERT INTO bronze_load_metrics
        VALUES ('bronze.order_review', 'SUCCESS', v_rows_loaded,
                v_start_time, v_end_time,
                ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2),
                NULL);

        RAISE NOTICE '=======================================================';
        RAISE NOTICE 'Summary : order_review';
        RAISE NOTICE 'Total row : %', v_rows_loaded;
        RAISE NOTICE 'Start at  %', v_start_time;
        RAISE NOTICE 'End at    %', v_end_time;
        RAISE NOTICE 'Duration  % ms', ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2);
        RAISE NOTICE '=======================================================';

    EXCEPTION
        WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS
                v_error_message = MESSAGE_TEXT,
                v_error_detail = PG_EXCEPTION_DETAIL;
            v_end_time := clock_timestamp();

            INSERT INTO bronze_load_metrics
            VALUES ('bronze.order_review', 'FAILED', 0,
                    v_start_time, v_end_time,
                    ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2),
                    v_error_message || ' | ' || COALESCE(v_error_detail, ''));
            RAISE NOTICE '=======================================================';
            RAISE NOTICE 'Summary : order_review';
            RAISE NOTICE 'FAILED – %', v_error_message;
            RAISE NOTICE 'Start at  %', v_start_time;
            RAISE NOTICE 'End at    %', v_end_time;
            RAISE NOTICE 'Duration  % ms', ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2);
            RAISE NOTICE '=======================================================';
    END;


    -- ═══════════════════════════════════════════════════════════
    -- 6. ORDERS
    -- ═══════════════════════════════════════════════════════════
    v_start_time := clock_timestamp();
    BEGIN
        CREATE TEMP TABLE temp_orders
        (
            order_id                      VARCHAR(100),
            customer_id                   VARCHAR(100),
            order_status                  VARCHAR(50),
            order_purchase_timestamp      TIMESTAMP,
            order_approved_at             TIMESTAMP,
            order_delivered_carrier_date  TIMESTAMP,
            order_delivered_customer_date TIMESTAMP,
            order_estimated_delivery_date TIMESTAMP
        ) ON COMMIT DROP;

        COPY temp_orders
            FROM 'D:\Dataset\archive\olist_orders_dataset.csv'
            WITH (FORMAT CSV, HEADER TRUE, DELIMITER ',', QUOTE '"');

        CREATE TABLE IF NOT EXISTS bronze.orders
        (
            order_id                      VARCHAR(100),
            customer_id                   VARCHAR(100),
            order_status                  VARCHAR(50),
            order_purchase_timestamp      TIMESTAMP,
            order_approved_at             TIMESTAMP,
            order_delivered_carrier_date  TIMESTAMP,
            order_delivered_customer_date TIMESTAMP,
            order_estimated_delivery_date TIMESTAMP,
            source_file                   VARCHAR(100),
            loaded_at                     TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );

        INSERT INTO bronze.orders (order_id, customer_id, order_status,
                                   order_purchase_timestamp, order_approved_at,
                                   order_delivered_carrier_date, order_delivered_customer_date,
                                   order_estimated_delivery_date, source_file, loaded_at)
        SELECT order_id,
               customer_id,
               order_status,
               order_purchase_timestamp,
               order_approved_at,
               order_delivered_carrier_date,
               order_delivered_customer_date,
               order_estimated_delivery_date,
               'olist_orders_dataset.csv',
               CURRENT_TIMESTAMP
        FROM temp_orders;

        GET DIAGNOSTICS v_rows_loaded = ROW_COUNT;
        v_end_time := clock_timestamp();

        INSERT INTO bronze_load_metrics
        VALUES ('bronze.orders', 'SUCCESS', v_rows_loaded,
                v_start_time, v_end_time,
                ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2),
                NULL);

        RAISE NOTICE '=======================================================';
        RAISE NOTICE 'Summary : orders';
        RAISE NOTICE 'Total row : %', v_rows_loaded;
        RAISE NOTICE 'Start at  %', v_start_time;
        RAISE NOTICE 'End at    %', v_end_time;
        RAISE NOTICE 'Duration  % ms', ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2);
        RAISE NOTICE '=======================================================';

    EXCEPTION
        WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS
                v_error_message = MESSAGE_TEXT,
                v_error_detail = PG_EXCEPTION_DETAIL;
            v_end_time := clock_timestamp();

            INSERT INTO bronze_load_metrics
            VALUES ('bronze.orders', 'FAILED', 0,
                    v_start_time, v_end_time,
                    ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2),
                    v_error_message || ' | ' || COALESCE(v_error_detail, ''));
            RAISE NOTICE '=======================================================';
            RAISE NOTICE 'Summary : orders';
            RAISE NOTICE 'FAILED – %', v_error_message;
            RAISE NOTICE 'Start at  %', v_start_time;
            RAISE NOTICE 'End at    %', v_end_time;
            RAISE NOTICE 'Duration  % ms', ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2);
            RAISE NOTICE '=======================================================';
    END;


    -- ═══════════════════════════════════════════════════════════
    -- 7. PRODUCTS
    -- ═══════════════════════════════════════════════════════════
    v_start_time := clock_timestamp();
    BEGIN
        CREATE TEMP TABLE temp_products
        (
            product_id                 VARCHAR(100),
            product_category_name      VARCHAR(100),
            product_name_lenght        INT,
            product_description_lenght INT,
            product_photos_qty         INT,
            product_weight_g           INT,
            product_length_cm          DECIMAL(10, 2),
            product_height_cm          DECIMAL(10, 2),
            product_width_cm           DECIMAL(10, 2)
        ) ON COMMIT DROP;

        COPY temp_products
            FROM 'D:\Dataset\archive\olist_products_dataset.csv'
            WITH (FORMAT CSV, HEADER TRUE, DELIMITER ',', QUOTE '"');

        CREATE TABLE IF NOT EXISTS bronze.products
        (
            product_id                 VARCHAR(100),
            product_category_name      VARCHAR(100),
            product_name_lenght        INT,
            product_description_lenght INT,
            product_photos_qty         INT,
            product_weight_g           INT,
            product_length_cm          DECIMAL(10, 2),
            product_height_cm          DECIMAL(10, 2),
            product_width_cm           DECIMAL(10, 2),
            source_file                VARCHAR(100),
            loaded_at                  TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );

        INSERT INTO bronze.products (product_id, product_category_name,
                                     product_name_lenght, product_description_lenght,
                                     product_photos_qty, product_weight_g,
                                     product_length_cm, product_height_cm, product_width_cm,
                                     source_file, loaded_at)
        SELECT product_id,
               product_category_name,
               product_name_lenght,
               product_description_lenght,
               product_photos_qty,
               product_weight_g,
               product_length_cm,
               product_height_cm,
               product_width_cm,
               'olist_products_dataset.csv',
               CURRENT_TIMESTAMP
        FROM temp_products;

        GET DIAGNOSTICS v_rows_loaded = ROW_COUNT;
        v_end_time := clock_timestamp();

        INSERT INTO bronze_load_metrics
        VALUES ('bronze.products', 'SUCCESS', v_rows_loaded,
                v_start_time, v_end_time,
                ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2),
                NULL);

        RAISE NOTICE '=======================================================';
        RAISE NOTICE 'Summary : products';
        RAISE NOTICE 'Total row : %', v_rows_loaded;
        RAISE NOTICE 'Start at  %', v_start_time;
        RAISE NOTICE 'End at    %', v_end_time;
        RAISE NOTICE 'Duration  % ms', ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2);
        RAISE NOTICE '=======================================================';

    EXCEPTION
        WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS
                v_error_message = MESSAGE_TEXT,
                v_error_detail = PG_EXCEPTION_DETAIL;
            v_end_time := clock_timestamp();

            INSERT INTO bronze_load_metrics
            VALUES ('bronze.products', 'FAILED', 0,
                    v_start_time, v_end_time,
                    ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2),
                    v_error_message || ' | ' || COALESCE(v_error_detail, ''));
            RAISE NOTICE '=======================================================';
            RAISE NOTICE 'Summary : products';
            RAISE NOTICE 'FAILED – %', v_error_message;
            RAISE NOTICE 'Start at  %', v_start_time;
            RAISE NOTICE 'End at    %', v_end_time;
            RAISE NOTICE 'Duration  % ms', ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2);
            RAISE NOTICE '=======================================================';
    END;


    -- ═══════════════════════════════════════════════════════════
    -- 8. SELLERS
    -- ═══════════════════════════════════════════════════════════
    v_start_time := clock_timestamp();
    BEGIN
        CREATE TEMP TABLE temp_sellers
        (
            seller_id              VARCHAR(100),
            seller_zip_code_prefix VARCHAR(30),
            seller_city            VARCHAR(100),
            seller_state           VARCHAR(50)
        ) ON COMMIT DROP;

        COPY temp_sellers
            FROM 'D:\Dataset\archive\olist_sellers_dataset.csv'
            WITH (FORMAT CSV, HEADER TRUE, DELIMITER ',', QUOTE '"');

        CREATE TABLE IF NOT EXISTS bronze.sellers
        (
            seller_id              VARCHAR(100),
            seller_zip_code_prefix VARCHAR(30),
            seller_city            VARCHAR(100),
            seller_state           VARCHAR(50),
            source_file            VARCHAR(100),
            loaded_at              TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );

        INSERT INTO bronze.sellers (seller_id, seller_zip_code_prefix,
                                    seller_city, seller_state, source_file, loaded_at)
        SELECT seller_id,
               seller_zip_code_prefix,
               seller_city,
               seller_state,
               'olist_sellers_dataset.csv',
               CURRENT_TIMESTAMP
        FROM temp_sellers;

        GET DIAGNOSTICS v_rows_loaded = ROW_COUNT;
        v_end_time := clock_timestamp();

        INSERT INTO bronze_load_metrics
        VALUES ('bronze.sellers', 'SUCCESS', v_rows_loaded,
                v_start_time, v_end_time,
                ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2),
                NULL);

        RAISE NOTICE '=======================================================';
        RAISE NOTICE 'Summary : sellers';
        RAISE NOTICE 'Total row : %', v_rows_loaded;
        RAISE NOTICE 'Start at  %', v_start_time;
        RAISE NOTICE 'End at    %', v_end_time;
        RAISE NOTICE 'Duration  % ms', ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2);
        RAISE NOTICE '=======================================================';

    EXCEPTION
        WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS
                v_error_message = MESSAGE_TEXT,
                v_error_detail = PG_EXCEPTION_DETAIL;
            v_end_time := clock_timestamp();

            INSERT INTO bronze_load_metrics
            VALUES ('bronze.sellers', 'FAILED', 0,
                    v_start_time, v_end_time,
                    ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2),
                    v_error_message || ' | ' || COALESCE(v_error_detail, ''));
            RAISE NOTICE '=======================================================';
            RAISE NOTICE 'Summary : sellers';
            RAISE NOTICE 'FAILED – %', v_error_message;
            RAISE NOTICE 'Start at  %', v_start_time;
            RAISE NOTICE 'End at    %', v_end_time;
            RAISE NOTICE 'Duration  % ms', ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2);
            RAISE NOTICE '=======================================================';
    END;


    -- ═══════════════════════════════════════════════════════════
    -- 9. CATEGORY NAME TRANSLATION
    -- ═══════════════════════════════════════════════════════════
    v_start_time := clock_timestamp();
    BEGIN
        CREATE TEMP TABLE temp_category_name_translation
        (
            product_category_name         VARCHAR(100),
            product_category_name_english VARCHAR(100)
        ) ON COMMIT DROP;

        COPY temp_category_name_translation
            FROM 'D:\Dataset\archive\product_category_name_translation.csv'
            WITH (FORMAT CSV, HEADER TRUE, DELIMITER ',', QUOTE '"');

        CREATE TABLE IF NOT EXISTS bronze.category_name_translation
        (
            product_category_name         VARCHAR(100),
            product_category_name_english VARCHAR(100),
            source_file                   VARCHAR(100),
            loaded_at                     TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );

        INSERT INTO bronze.category_name_translation (product_category_name, product_category_name_english,
                                                      source_file, loaded_at)
        SELECT product_category_name,
               product_category_name_english,
               'product_category_name_translation.csv',
               CURRENT_TIMESTAMP
        FROM temp_category_name_translation;

        GET DIAGNOSTICS v_rows_loaded = ROW_COUNT;
        v_end_time := clock_timestamp();

        INSERT INTO bronze_load_metrics
        VALUES ('bronze.category_name_translation', 'SUCCESS', v_rows_loaded,
                v_start_time, v_end_time,
                ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2),
                NULL);

        RAISE NOTICE '=======================================================';
        RAISE NOTICE 'Summary : category_name_translation';
        RAISE NOTICE 'Total row : %', v_rows_loaded;
        RAISE NOTICE 'Start at  %', v_start_time;
        RAISE NOTICE 'End at    %', v_end_time;
        RAISE NOTICE 'Duration  % ms', ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2);
        RAISE NOTICE '=======================================================';

    EXCEPTION
        WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS
                v_error_message = MESSAGE_TEXT,
                v_error_detail = PG_EXCEPTION_DETAIL;
            v_end_time := clock_timestamp();

            INSERT INTO bronze_load_metrics
            VALUES ('bronze.category_name_translation', 'FAILED', 0,
                    v_start_time, v_end_time,
                    ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2),
                    v_error_message || ' | ' || COALESCE(v_error_detail, ''));
            RAISE NOTICE '=======================================================';
            RAISE NOTICE 'Summary : category_name_translation';
            RAISE NOTICE 'FAILED – %', v_error_message;
            RAISE NOTICE 'Start at  %', v_start_time;
            RAISE NOTICE 'End at    %', v_end_time;
            RAISE NOTICE 'Duration  % ms', ROUND(EXTRACT(EPOCH FROM (v_end_time - v_start_time))::NUMERIC * 1000, 2);
            RAISE NOTICE '=======================================================';
    END;


    -- ═══════════════════════════════════════════════════════════
    -- FINAL SUMMARY
    -- ═══════════════════════════════════════════════════════════

    SELECT COUNT(*),
           COALESCE(SUM(rows_loaded), 0)
    INTO v_total_tables, v_total_rows
    FROM bronze_load_metrics;

    v_end_time := clock_timestamp();

    RAISE NOTICE '=======================================================';
    RAISE NOTICE 'Summary';
    RAISE NOTICE 'Number of tables : %', v_total_tables;
    RAISE NOTICE 'Total rows       : %', v_total_rows;
    RAISE NOTICE 'Start at           %', v_proc_start;
    RAISE NOTICE 'End at             %', v_end_time;
    RAISE NOTICE 'Duration           % ms', ROUND(EXTRACT(EPOCH FROM (v_end_time - v_proc_start))::NUMERIC * 1000, 2);
    RAISE NOTICE '=======================================================';

END;
$$;


-- ── How to run ────────────────────────────────────────────────
SELECT bronze.load_bronze();
