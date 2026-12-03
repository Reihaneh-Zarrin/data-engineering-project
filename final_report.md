# Mohaymen Data Engineering Assessment
## Final Project Report

**Technology Stack:** Apache Kafka, Apache Spark, StarRocks, Docker Compose  
**Kafka Version:** 4.4.0  
**Spark Version:** 4.2.0  
**StarRocks Version:** 4.0.3  
**Execution Environment:** Docker Compose, Spark Local Mode

---

## 1. Project Overview

This project implements a data processing pipeline using Apache Kafka, Apache Spark, and StarRocks.

The pipeline processes customer, product, and order data from CSV files. Initial order records and subsequent order change events are published to Kafka topics. Spark consumes these events and reconstructs the final state of the orders by applying insert, update, and delete operations in event order.

The resulting dataset is then validated, analyzed using Spark, and loaded into StarRocks for SQL-based validation and analytical reporting.

The main objective is to ensure that the final order state and analytical results are consistent across Spark and StarRocks.

## 2. System Architecture and Services

The project runs using Docker Compose with four main services:

| Service | Configuration | Status |
|---|---|---|
| Kafka | Single broker, version 4.4.0 | Running |
| Spark | Version 4.2.0, local mode | Running |
| StarRocks FE | Version 4.0.3 | Running |
| StarRocks BE | Version 4.0.3 | Running |

All services run within the Docker Compose network.

Spark connects to Kafka through the internal broker address `broker:19092`.

StarRocks runs with one Frontend (FE) and one Backend (BE), with replication configured to 1 for the single-backend environment.

## 3. Input Data Validation

The project uses four CSV input files.

| Dataset | Number of Records |
|---|---:|
| customers.csv | 100 |
| products.csv | 15 |
| orders.csv | 1,000 |
| changes.csv | 42 |

The input data was validated using Spark.

Customer and product references were checked to ensure that order records refer to existing customers and products.

The 42 change events consist of:

| Operation | Number of Events |
|---|---:|
| Update (u) | 24 |
| Delete (d) | 12 |
| Insert (i) | 6 |
| **Total** | **42** |

## 4. Kafka Integration

Two Kafka topics were used:

- `orders`: Stores the initial order records.
- `order-changes`: Stores order change events.

The records were published from the CSV files while preserving their original row order.

The topic configuration and message offsets were verified using Kafka command-line tools.

| Topic | Partitions | Replication Factor | Message Count |
|---|---:|---:|---:|
| orders | 1 | 1 | 1,000 |
| order-changes | 1 | 1 | 42 |

Both topics use a single partition. This is important because Kafka guarantees message ordering within a partition, allowing the change events to be processed according to their offsets.

The final reconstruction process reads both topics from the earliest available offset.

## 5. Final Order State Reconstruction

Spark reads the initial order records from the `orders` topic and the change events from `order-changes`.

The initial records are assigned a sequence value preceding all change events. Change events are ordered using their Kafka offsets.

For each `order_id`, Spark selects the latest event:

- **Insert (`i`):** Adds a new order.
- **Update (`u`):** Replaces the existing order with the updated record.
- **Delete (`d`):** Removes the order from the final dataset.

The resulting dataset is written to `/tmp/final_orders` and used as the source for subsequent analytical reports.

### Final Dataset Validation

| Validation | Result |
|---|---:|
| Final order count | 994 |
| Unique order IDs | 994 |
| Duplicate order IDs | 0 |
| Invalid customer references | 0 |
| Invalid product references | 0 |
| Total order amount | 57,977.50 |

The final dataset contains 994 orders after applying all 42 change events.

## 6. Spark Analytical Reports

Three analytical reports were generated using Spark based on the reconstructed final order dataset.

### 6.1 Total Amount by Order Status

| Status | Total Amount |
|---|---:|
| cancelled | 15,116.50 |
| delivered | 14,062.50 |
| pending | 13,208.00 |
| shipped | 15,590.50 |

### 6.2 Total Amount by Customer City

| City | Total Amount |
|---|---:|
| Austin | 5,758.00 |
| Boise | 6,823.00 |
| Boston | 5,867.50 |
| Chicago | 5,592.00 |
| Denver | 5,589.00 |
| Madison | 6,775.00 |
| Minneapolis | 5,953.00 |
| Phoenix | 6,015.00 |
| Portland | 4,840.50 |
| Seattle | 4,764.50 |

### 6.3 Total Amount by Product and Category

| Product | Category | Total Amount |
|---|---|---:|
| Canvas Tote | apparel | 3,528.00 |
| Cedar Candle | home | 4,026.00 |
| Ceramic Bowl | kitchen | 2,689.50 |
| Cotton Scarf | apparel | 3,173.00 |
| Desk Calendar | stationery | 1,650.00 |
| Field Notebook | stationery | 1,453.50 |
| Glass Vase | home | 6,528.00 |
| Ink Pen Set | stationery | 1,988.00 |
| Kraft Envelope | stationery | 884.00 |
| Linen Throw | home | 13,184.00 |
| Pour-over Kettle | kitchen | 6,854.00 |
| Running Socks | apparel | 2,172.00 |
| Tea Tin | kitchen | 2,659.50 |
| Trail Mug | kitchen | 3,132.00 |
| Wool Beanie | apparel | 4,056.00 |

## 7. StarRocks Data Loading and Validation

A database named `mohaymen` was created in StarRocks.

Three tables were created and populated:

- `customers`
- `products`
- `orders`

The orders table contains the reconstructed final order state rather than the original 1,000 records.

### 7.1 Table Record Counts

The following SQL query was used to validate the loaded tables:

```sql
USE mohaymen;

SELECT 'customers' AS table_name, COUNT(*) AS row_count
FROM customers
UNION ALL
SELECT 'products', COUNT(*) FROM products
UNION ALL
SELECT 'orders', COUNT(*) FROM orders;
```

**Results:**

| Table | Row Count |
|---|---:|
| customers | 100 |
| products | 15 |
| orders | 994 |

### 7.2 Final Orders Validation

```sql
SELECT
    COUNT(*) AS total_orders,
    COUNT(DISTINCT order_id) AS unique_order_ids,
    SUM(amount) AS total_amount
FROM orders;
```

**Results:**

| Total Orders | Unique Order IDs | Total Amount |
|---:|---:|---:|
| 994 | 994 | 57,977.50 |

### 7.3 Referential Integrity Checks

Invalid customer references:

```sql
SELECT COUNT(*) AS invalid_customer_references
FROM orders o
LEFT JOIN customers c
    ON o.customer_id = c.customer_id
WHERE c.customer_id IS NULL;
```

Result: **0**

Invalid product references:

```sql
SELECT COUNT(*) AS invalid_product_references
FROM orders o
LEFT JOIN products p
    ON o.product_id = p.product_id
WHERE p.product_id IS NULL;
```

Result: **0**

## 8. StarRocks Analytical SQL Reports

The same three analytical reports were executed in StarRocks.

### 8.1 Total Amount by Status

```sql
SELECT status, SUM(amount) AS total_amount
FROM orders
GROUP BY status
ORDER BY status;
```

### 8.2 Total Amount by Customer City

```sql
SELECT c.city, SUM(o.amount) AS total_amount
FROM orders o
JOIN customers c
    ON o.customer_id = c.customer_id
GROUP BY c.city
ORDER BY c.city;
```

### 8.3 Total Amount by Product and Category

```sql
SELECT
    p.name,
    p.category,
    SUM(o.amount) AS total_amount
FROM orders o
JOIN products p
    ON o.product_id = p.product_id
GROUP BY p.name, p.category
ORDER BY p.name, p.category;
```

## 9. Spark and StarRocks Results Comparison

The outputs of all three analytical reports were compared between Spark and StarRocks.

| Report | Spark Rows | StarRocks Rows | Result |
|---|---:|---:|---|
| Amount by status | 4 | 4 | Match |
| Amount by city | 10 | 10 | Match |
| Amount by product and category | 15 | 15 | Match |

All reported aggregate values matched between the two systems.

This confirms that both Spark and StarRocks produced consistent analytical results using the final reconstructed order dataset.

## 10. Conclusion

The data engineering pipeline was implemented and executed using Docker Compose, Apache Kafka, Apache Spark, and StarRocks.

The initial datasets were validated, 1,000 initial order records and 42 change events were published to Kafka, and Spark reconstructed the final order state.

The resulting dataset contains 994 unique orders, with no duplicate order IDs or invalid customer and product references.

The final dataset was loaded into StarRocks, and all three analytical reports were successfully executed in both Spark and StarRocks.

The analytical results matched across both systems, demonstrating consistency between the event-processing pipeline and the analytical database.

**Final Result:** The main data processing, validation, and analytical reporting requirements were successfully implemented and verified.
