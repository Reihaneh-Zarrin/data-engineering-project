CREATE DATABASE IF NOT EXISTS mohaymen;

USE mohaymen;

CREATE TABLE IF NOT EXISTS customers (
    customer_id INT NOT NULL,
    name VARCHAR(100),
    city VARCHAR(100)
)
ENGINE=OLAP
DUPLICATE KEY(customer_id)
DISTRIBUTED BY HASH(customer_id) BUCKETS 1
PROPERTIES (
    "replication_num" = "1"
);

CREATE TABLE IF NOT EXISTS products (
    product_id INT NOT NULL,
    name VARCHAR(100),
    category VARCHAR(100),
    price DECIMAL(10,2)
)
ENGINE=OLAP
DUPLICATE KEY(product_id)
DISTRIBUTED BY HASH(product_id) BUCKETS 1
PROPERTIES (
    "replication_num" = "1"
);

CREATE TABLE IF NOT EXISTS orders (
    order_id INT NOT NULL,
    customer_id INT,
    product_id INT,
    quantity INT,
    status VARCHAR(50),
    amount DECIMAL(10,2),
    created_at DATETIME
)
ENGINE=OLAP
DUPLICATE KEY(order_id)
DISTRIBUTED BY HASH(order_id) BUCKETS 1
PROPERTIES (
    "replication_num" = "1"
);
