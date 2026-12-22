-- =====================================================================
-- 實驗室訂餐與財務管理系統：Demo 查詢（psql 版）
-- 用法：psql -d group_order_db 進去之後，先貼「0. 設定」，再一條一條貼查詢
--       或整份一次跑：\i demo_queries.sql
-- =====================================================================

-- 0. 設定（demo 開始時先跑一次）----------------------------------------
\pset pager off
SET timezone TO 'Asia/Taipei';

-- 模擬資料只到 2026/1/30，用 now() 會查不到「還沒截止」的團，
-- 所以把「現在時間」固定成資料裡最後一天的下午 4:30
\set demo_now '2026-01-30 16:30:00+08'

-- 注意：\set 那一行後面不能接註解，註解要寫在上一行
-- Michael Yu：7 筆點餐、10 筆交易（有儲值、付款、退款）
\set user_id 97
-- Cold Stone Creamery：有選項和沒選項的品項都有
\set restaurant_id 11
-- 4:30 時還開放中的團，7 筆點餐、5 個人
\set group_order_id 2399
-- Q9 排行第一的 Jason's Deli
\set top_restaurant_id 20


-- =====================================================================
-- 一、使用者前台情境
-- =====================================================================

-- 1. 查詢目前開放中且尚未截止的團購列表
SELECT
    go.group_order_id,
    r.name AS restaurant_name,
    u.name AS host_name,
    go.delivery_location,
    go.cutoff_time,
    go.expected_delivery_time
FROM group_order_app.group_orders go
JOIN group_order_app.restaurants r ON go.restaurant_id = r.restaurant_id
JOIN group_order_app.users u ON go.host_user_id = u.user_id
WHERE go.status = 'OPEN'
  AND go.cutoff_time > :'demo_now'::timestamptz
ORDER BY go.cutoff_time ASC;

-- 2. 瀏覽特定餐廳的「可點餐」菜單與客製化選項
SELECT
    mi.category AS item_category,
    mi.menu_item_id,
    mi.name AS item_name,
    mi.price AS base_price,
    mo.category AS option_category,
    mo.name AS option_name,
    mo.extra_price
FROM group_order_app.menu_items mi
LEFT JOIN group_order_app.menu_options mo
    ON mi.menu_item_id = mo.menu_item_id
WHERE mi.restaurant_id = :restaurant_id
  AND mi.is_available = TRUE
ORDER BY mi.category, mi.menu_item_id, mo.category;

-- 3. 查詢使用者的歷史訂餐紀錄
SELECT
    oi.created_at AS ordered_at,
    r.name AS restaurant_name,
    mi.name AS item_name,
    oi.quantity,
    oi.price AS unit_price,
    (oi.quantity * oi.price) AS subtotal,
    oi.custom_preference,
    go.status AS order_status
FROM group_order_app.order_items oi
JOIN group_order_app.group_orders go ON oi.group_order_id = go.group_order_id
JOIN group_order_app.restaurants r ON go.restaurant_id = r.restaurant_id
JOIN group_order_app.menu_items mi ON oi.menu_item_id = mi.menu_item_id
WHERE oi.user_id = :user_id
ORDER BY oi.created_at DESC;

-- 4. 查詢使用者的帳戶交易明細（存摺功能）
SELECT
    t.created_at,
    t.transaction_type,
    t.amount,
    t.group_order_id,
    r.name AS restaurant_name
FROM group_order_app.transaction_logs t
LEFT JOIN group_order_app.group_orders go ON t.group_order_id = go.group_order_id
LEFT JOIN group_order_app.restaurants r ON go.restaurant_id = r.restaurant_id
WHERE t.user_id = :user_id
ORDER BY t.created_at DESC;


-- =====================================================================
-- 二、團主管理情境
-- =====================================================================

-- 5. 彙整單一團購的「餐廳叫餐總表」
SELECT
    mi.name AS item_name,
    COALESCE(oi.custom_preference, '無備註') AS preference,
    SUM(oi.quantity) AS total_quantity,
    SUM(oi.quantity * oi.price) AS total_amount
FROM group_order_app.order_items oi
JOIN group_order_app.menu_items mi ON oi.menu_item_id = mi.menu_item_id
WHERE oi.group_order_id = :group_order_id
GROUP BY mi.menu_item_id, mi.name, COALESCE(oi.custom_preference, '無備註')
ORDER BY mi.name;

-- 6. 統計單一團購的「跟團人員與各自應付金額」
SELECT
    u.user_id,
    u.name AS user_name,
    u.phone_number,
    SUM(oi.quantity) AS total_items,
    SUM(oi.quantity * oi.price) AS total_payable
FROM group_order_app.order_items oi
JOIN group_order_app.users u ON oi.user_id = u.user_id
WHERE oi.group_order_id = :group_order_id
GROUP BY u.user_id
ORDER BY u.name;


-- =====================================================================
-- 三、系統自動化與帳務稽核
-- =====================================================================

-- 7. 找出「已超過截止時間但狀態仍為 OPEN」的團購
SELECT
    go.group_order_id,
    u.name AS host_name,
    u.phone_number AS host_phone,
    r.name AS restaurant_name,
    go.cutoff_time
FROM group_order_app.group_orders go
JOIN group_order_app.users u ON go.host_user_id = u.user_id
JOIN group_order_app.restaurants r ON go.restaurant_id = r.restaurant_id
WHERE go.status = 'OPEN'
  AND go.cutoff_time <= :'demo_now'::timestamptz
ORDER BY go.cutoff_time ASC;

-- 8. 全局帳務對帳：抓出餘額與交易流水帳不符的使用者
--    正常資料會是 0 rows（代表帳全部對得上）
SELECT
    u.user_id,
    u.name,
    u.account_balance AS recorded_balance,
    COALESCE(SUM(t.amount), 0.00) AS calculated_balance,
    (u.account_balance - COALESCE(SUM(t.amount), 0.00)) AS diff
FROM group_order_app.users u
LEFT JOIN group_order_app.transaction_logs t ON u.user_id = t.user_id
GROUP BY u.user_id
HAVING u.account_balance <> COALESCE(SUM(t.amount), 0.00);

-- 8b.（選用）故意弄壞一筆帳再查一次，最後 ROLLBACK 復原，資料不會被改到
BEGIN;
UPDATE group_order_app.users SET account_balance = account_balance + 10 WHERE user_id = 1;
SELECT
    u.user_id,
    u.name,
    u.account_balance AS recorded_balance,
    COALESCE(SUM(t.amount), 0.00) AS calculated_balance,
    (u.account_balance - COALESCE(SUM(t.amount), 0.00)) AS diff
FROM group_order_app.users u
LEFT JOIN group_order_app.transaction_logs t ON u.user_id = t.user_id
GROUP BY u.user_id
HAVING u.account_balance <> COALESCE(SUM(t.amount), 0.00);
ROLLBACK;


-- =====================================================================
-- 四、營運數據分析
-- =====================================================================

-- 9. 熱門餐廳排行榜（依開團次數與總消費金額）
SELECT
    r.restaurant_id,
    r.name AS restaurant_name,
    COUNT(DISTINCT go.group_order_id) AS total_group_orders,
    COALESCE(SUM(oi.quantity * oi.price), 0.00) AS total_revenue
FROM group_order_app.restaurants r
LEFT JOIN group_order_app.group_orders go
    ON r.restaurant_id = go.restaurant_id AND go.status <> 'CANCELLED'
LEFT JOIN group_order_app.order_items oi
    ON go.group_order_id = oi.group_order_id
GROUP BY r.restaurant_id
ORDER BY total_revenue DESC, total_group_orders DESC;

-- 10. 特定餐廳的熱銷餐點 Top 5
SELECT
    mi.menu_item_id,
    mi.name AS item_name,
    SUM(oi.quantity) AS total_sold_qty,
    SUM(oi.quantity * oi.price) AS total_sales
FROM group_order_app.order_items oi
JOIN group_order_app.group_orders go ON oi.group_order_id = go.group_order_id
JOIN group_order_app.menu_items mi ON oi.menu_item_id = mi.menu_item_id
WHERE mi.restaurant_id = :top_restaurant_id
  AND go.status <> 'CANCELLED'
GROUP BY mi.menu_item_id
ORDER BY total_sold_qty DESC
LIMIT 5;
