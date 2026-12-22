## Quick Start

請先確認已下載 postgresql 軟體，並建立資料庫(例如`createdb group_order_db`)。

在專案根目錄執行以下指令初始化 Schema、建表並匯入資料（假設資料庫名稱為 `group_order_db`）：

```bash
psql -d group_order_db -c "DROP SCHEMA IF EXISTS group_order_app CASCADE;"
psql -d group_order_db -f schema.sql
psql -d group_order_db -f import_data.sql
psql -d group_order_db -f demo_queries.sql
```
