-- Import all 7 seed CSV files into group_order_app and reset all IDENTITY sequences.
-- Run from the final_project/ root directory:
--   psql -d <your_database> -f import_data.sql

\set ON_ERROR_STOP on

BEGIN;

SET search_path TO group_order_app, public;

-- 1. Import parent tables before child tables (respecting foreign key order)
\copy group_order_app.users (user_id, name, phone_number, account_balance, created_at) FROM 'dataset/seed_users.csv' WITH (FORMAT csv, HEADER true, NULL '', ENCODING 'UTF8')

\copy group_order_app.restaurants (restaurant_id, name, phone_number, address, business_hours, created_at) FROM 'dataset/seed_restaurants.csv' WITH (FORMAT csv, HEADER true, NULL '', ENCODING 'UTF8')

\copy group_order_app.menu_items (menu_item_id, restaurant_id, category, name, description, price, is_available, created_at) FROM 'dataset/seed_menu_items.csv' WITH (FORMAT csv, HEADER true, NULL '', ENCODING 'UTF8')

\copy group_order_app.menu_options (menu_option_id, menu_item_id, category, name, extra_price) FROM 'dataset/seed_menu_options.csv' WITH (FORMAT csv, HEADER true, NULL '', ENCODING 'UTF8')

\copy group_order_app.group_orders (group_order_id, host_user_id, restaurant_id, status, delivery_location, cutoff_time, expected_delivery_time, created_at) FROM 'dataset/seed_group_orders.csv' WITH (FORMAT csv, HEADER true, NULL '', ENCODING 'UTF8')

\copy group_order_app.order_items (order_item_id, group_order_id, user_id, menu_item_id, quantity, price, custom_preference, created_at) FROM 'dataset/seed_order_items.csv' WITH (FORMAT csv, HEADER true, NULL '', ENCODING 'UTF8')

\copy group_order_app.transaction_logs (transaction_id, user_id, group_order_id, transaction_type, amount, created_at) FROM 'dataset/seed_transaction_logs.csv' WITH (FORMAT csv, HEADER true, NULL '', ENCODING 'UTF8')

-- 2. Reset all IDENTITY sequences to current MAX(id)
SELECT setval(pg_get_serial_sequence('group_order_app.users', 'user_id'), COALESCE((SELECT MAX(user_id) FROM group_order_app.users), 1), (SELECT COUNT(*) > 0 FROM group_order_app.users));
SELECT setval(pg_get_serial_sequence('group_order_app.restaurants', 'restaurant_id'), COALESCE((SELECT MAX(restaurant_id) FROM group_order_app.restaurants), 1), (SELECT COUNT(*) > 0 FROM group_order_app.restaurants));
SELECT setval(pg_get_serial_sequence('group_order_app.menu_items', 'menu_item_id'), COALESCE((SELECT MAX(menu_item_id) FROM group_order_app.menu_items), 1), (SELECT COUNT(*) > 0 FROM group_order_app.menu_items));
SELECT setval(pg_get_serial_sequence('group_order_app.menu_options', 'menu_option_id'), COALESCE((SELECT MAX(menu_option_id) FROM group_order_app.menu_options), 1), (SELECT COUNT(*) > 0 FROM group_order_app.menu_options));
SELECT setval(pg_get_serial_sequence('group_order_app.group_orders', 'group_order_id'), COALESCE((SELECT MAX(group_order_id) FROM group_order_app.group_orders), 1), (SELECT COUNT(*) > 0 FROM group_order_app.group_orders));
SELECT setval(pg_get_serial_sequence('group_order_app.order_items', 'order_item_id'), COALESCE((SELECT MAX(order_item_id) FROM group_order_app.order_items), 1), (SELECT COUNT(*) > 0 FROM group_order_app.order_items));
SELECT setval(pg_get_serial_sequence('group_order_app.transaction_logs', 'transaction_id'), COALESCE((SELECT MAX(transaction_id) FROM group_order_app.transaction_logs), 1), (SELECT COUNT(*) > 0 FROM group_order_app.transaction_logs));

COMMIT;

-- 3. Post-import read-only verification
SELECT 'users'            AS table_name, COUNT(*) AS row_count FROM group_order_app.users
UNION ALL
SELECT 'restaurants',                    COUNT(*) FROM group_order_app.restaurants
UNION ALL
SELECT 'menu_items',                     COUNT(*) FROM group_order_app.menu_items
UNION ALL
SELECT 'menu_options',                   COUNT(*) FROM group_order_app.menu_options
UNION ALL
SELECT 'group_orders',                   COUNT(*) FROM group_order_app.group_orders
UNION ALL
SELECT 'order_items',                    COUNT(*) FROM group_order_app.order_items
UNION ALL
SELECT 'transaction_logs',               COUNT(*) FROM group_order_app.transaction_logs;

-- Verify ledger balance reconciliation (expected: 0 mismatched users, 0 negative running balance moments)
SELECT
    (
        SELECT COUNT(*)
        FROM (
            SELECT u.user_id
            FROM group_order_app.users u
            LEFT JOIN group_order_app.transaction_logs t ON t.user_id = u.user_id
            GROUP BY u.user_id, u.account_balance
            HAVING u.account_balance <> COALESCE(SUM(t.amount), 0.00)
        ) m
    ) AS balance_mismatches,
    (
        SELECT COUNT(*)
        FROM (
            SELECT
                user_id,
                SUM(amount) OVER (
                    PARTITION BY user_id
                    ORDER BY created_at, transaction_id
                ) AS running_balance
            FROM group_order_app.transaction_logs
        ) r
        WHERE running_balance < 0.00
    ) AS negative_balance_moments;

-- Verify cross-table chronological causality (expected: all 0)
SELECT
    (SELECT COUNT(*) FROM group_order_app.group_orders g JOIN group_order_app.restaurants r ON r.restaurant_id = g.restaurant_id WHERE g.created_at < r.created_at) AS go_before_rest,
    (SELECT COUNT(*) FROM group_order_app.group_orders g JOIN group_order_app.users u ON u.user_id = g.host_user_id WHERE g.created_at < u.created_at) AS go_before_host,
    (SELECT COUNT(*) FROM group_order_app.order_items oi JOIN group_order_app.group_orders g ON g.group_order_id = oi.group_order_id WHERE oi.created_at < g.created_at OR oi.created_at > g.cutoff_time) AS oi_outside_go_window,
    (SELECT COUNT(*) FROM group_order_app.order_items oi JOIN group_order_app.users u ON u.user_id = oi.user_id WHERE oi.created_at < u.created_at) AS oi_before_user,
    (SELECT COUNT(*) FROM group_order_app.order_items oi JOIN group_order_app.menu_items mi ON mi.menu_item_id = oi.menu_item_id WHERE oi.created_at < mi.created_at) AS oi_before_menu_item,
    (SELECT COUNT(*) FROM group_order_app.transaction_logs t JOIN group_order_app.users u ON u.user_id = t.user_id WHERE t.created_at < u.created_at) AS tx_before_user,
    (SELECT COUNT(*) FROM group_order_app.transaction_logs t JOIN group_order_app.group_orders g ON g.group_order_id = t.group_order_id WHERE t.created_at < g.created_at) AS tx_before_go;
