-- Run as a PostgreSQL administrator after replacing the table list as needed.
-- The connector role should receive LOGIN, REPLICATION, and SELECT through a Secret-managed password.
CREATE PUBLICATION ecommerce_cdc FOR TABLE
  orders.order_main,
  orders.order_item,
  orders.order_log,
  products.skus,
  products.spus,
  products.sale_detail,
  products.search_catalog;

GRANT USAGE ON SCHEMA orders, products TO debezium_user;
GRANT SELECT ON ALL TABLES IN SCHEMA orders, products TO debezium_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA orders, products
  GRANT SELECT ON TABLES TO debezium_user;
