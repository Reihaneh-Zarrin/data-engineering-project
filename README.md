# Mohaymen Data Engineering Project

A local data engineering pipeline built with Apache Kafka, Apache Spark, StarRocks, and Docker Compose.

The project processes customer, product, and order data, publishes initial orders and change events to Kafka, reconstructs the final order state with Spark, generates analytical reports, and validates the results in StarRocks.

## Technology Stack

| Component | Version / Configuration |
|---|---|
| Apache Kafka | 4.4.0 |
| Apache Spark | 4.2.0 |
| StarRocks | 4.0.3 |
| Docker Compose | Multi-container deployment |
| Spark execution | Local mode (`local[*]`) |
| StarRocks | 1 FE + 1 BE |

## Architecture

```text
CSV input files
    |
    +--> Customers / Products / Orders
    |          |
    |          +--> Spark validation
    |          |
    |          +--> Orders --> Kafka: orders
    |
    +--> Changes --> Kafka: order-changes
                         |
                         v
                 Spark event processing
                         |
                         v
                  Final orders (CSV)
                         |
              +----------+----------+
              |                     |
              v                     v
         Spark reports        StarRocks tables
                                    |
                                    v
                              SQL reports
                                    |
                                    v
                         Results comparison
```

## Project Structure

```text
mohaymen-project/
├── data/
│   ├── customers.csv
│   ├── products.csv
│   ├── orders.csv
│   └── changes.csv
├── scripts/
│   ├── check_data.py
│   ├── validate_data.py
│   ├── publish_orders.py
│   ├── publish_changes.py
│   ├── read_kafka.py
│   ├── build_final_orders.py
│   ├── verify_final_orders.py
│   ├── spark_reports.py
│   └── prepare_starrocks.sh
├── sql/
├── starrocks/
│   ├── fe/
│   └── be/
├── evidence/
├── docker-compose.yml
└── README.md
```

## Pipeline Steps

1. Validate the input CSV files and their record counts.
2. Validate customer and product references using Spark.
3. Publish the initial order records to the Kafka `orders` topic.
4. Publish order change events to the `order-changes` topic.
5. Read both Kafka topics with Spark.
6. Reconstruct the final order state by applying updates, inserts, and deletes.
7. Save the final dataset as CSV.
8. Generate analytical reports using Spark.
9. Load the datasets into StarRocks.
10. Run SQL validation and analytical queries.

## Input Data

| Dataset | Records |
|---|---:|
| Customers | 100 |
| Products | 15 |
| Orders | 1,000 |
| Order changes | 42 |

The change events consist of:

- 24 updates
- 12 deletes
- 6 inserts

## Validation Results

| Check | Result |
|---|---:|
| Final orders | 994 |
| Unique order IDs | 994 |
| Invalid customer references | 0 |
| Invalid product references | 0 |
| Total order amount | 57,977.50 |

## Analytical Reports

The pipeline generates reports for:

- Total order amount by status
- Total order amount by customer city
- Total order amount by product and category

The same analytical queries are executed in Spark and StarRocks for result comparison.

## Running the Project

Start the services:

```bash
docker compose up -d
```

Check service status:

```bash
docker compose ps
```

Connect to StarRocks:

```bash
mysql -h 127.0.0.1 -P 9030 -u root
```

Select the project database:

```sql
USE mohaymen;
```

## StarRocks Setup

The FE and BE Docker images are built from the official StarRocks 4.0.3 Ubuntu distribution.

The large StarRocks runtime files are excluded from version control. The `scripts/prepare_starrocks.sh` script downloads and extracts the official distribution so the required files can be prepared after cloning the repository.

## Notes

- The project runs locally using Docker Compose.
- StarRocks uses one FE and one BE.
- Replication is configured to 1 for the single-backend environment.
- Kafka and Spark are used for event streaming and processing.
