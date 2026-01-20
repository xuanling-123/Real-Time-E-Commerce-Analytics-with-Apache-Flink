# 🛍️ Real-Time-E-Commerce-Analytics-with-Apache-Flink
A real-time streaming data pipeline that processes e-commerce transactions using Apache Flink, Kafka, PostgreSQL, and OpenSearch. Features live dashboards for sales analytics, product performance tracking, and customer insights.

![Architecture](https://img.shields.io/badge/Apache-Flink-E6526F?style=flat-square&logo=apache-flink&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache-Kafka-231F20?style=flat-square&logo=apache-kafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-316192?style=flat-square&logo=postgresql&logoColor=white)
![OpenSearch](https://img.shields.io/badge/OpenSearch-005EB8?style=flat-square&logo=opensearch&logoColor=white)


## 🎯 Overview

This project demonstrates a production-ready real-time data pipeline that:
- Generates synthetic e-commerce transaction data
- Streams data through Apache Kafka
- Processes and aggregates data with Apache Flink
- Stores results in PostgreSQL and OpenSearch
- Visualizes insights through OpenSearch Dashboards

## 🏗️ Architecture

```
┌─────────────────┐
│ Python Producer │ ──→ Generates transaction data
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  Apache Kafka   │ ──→ Message broker
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  Apache Flink   │ ──→ Stream processing
└────┬────────┬───┘
     │        │
     ▼        ▼
┌──────────┐ ┌──────────────┐
│PostgreSQL│ │  OpenSearch  │ ──→ Storage layers
└──────────┘ └───────┬──────┘
                     │
                     ▼
            ┌─────────────────┐
            │ OS Dashboards   │ ──→ Visualization
            └─────────────────┘
```

## ✨ Features

### Real-Time Processing
- **Stream Processing**: Sub-second latency transaction processing
- **Window Aggregations**: Time-based analytics (daily, monthly)
- **Stateful Operations**: Category-wise sales aggregation

### Data Analytics
- **Sales Per Category**: Real-time revenue by product category
- **Sales Per Day**: Daily transaction volume and revenue
- **Sales Per Month**: Monthly performance tracking
- **Product Analytics**: Top products, brands, and categories

### Data Storage
- **PostgreSQL**: Relational storage for aggregated metrics
- **OpenSearch**: Full-text search and time-series data
- **Dual Sink Pattern**: Data persistence in multiple stores

### Visualizations
- Product category distribution (Donut charts)
- Sales trends over time (Line charts)
- Top performing products (Bar charts)
- Payment method analysis (Pie charts)
- Revenue metrics (KPIs)

<img width="1798" height="971" alt="image" src="https://github.com/user-attachments/assets/f9b12926-bf3b-4453-aab1-678f2c6063cf" />


## 🚀 Installation

### 1. Clone the Repository
```bash
git clone https://github.com/yourusername/flink-ecommerce-analytics.git
cd flink-ecommerce-analytics
```

### 2. Start Infrastructure Services
```bash
cd flink-ecommerce
docker-compose up -d
```

This starts:
- Kafka (localhost:9092)
- PostgreSQL (localhost:5432)
- OpenSearch (localhost:9200)
- OpenSearch Dashboards (localhost:5601)

### 3. Install Python Dependencies
```bash
pip install kafka-python faker
```

### 4. Build Flink Application
```bash
cd FlinkCommerce
mvn clean package
```

## 💻 Usage

### 1. Start the Data Producer
```bash
cd flink-ecommerce
python main.py
```

This generates synthetic e-commerce transactions and sends them to Kafka.

### 2. Submit Flink Job
```bash
cd FlinkCommerce
flink run -c FlinkCommerce.DataStreamJob target/FlinkCommerce-1.0-SNAPSHOT.jar
```

### 3. Access OpenSearch Dashboards
1. Open browser: `http://localhost:5601`
2. Create index pattern: `transactions*`
3. Build visualizations and dashboards

### 4. Query PostgreSQL
```bash
docker exec -it postgres psql -U postgres

# View aggregated data
SELECT * FROM sales_per_category ORDER BY total_sales DESC;
SELECT * FROM sales_per_day ORDER BY transaction_date DESC;
SELECT * FROM sales_per_month ORDER BY year DESC, month DESC;
```

## 📊 Data Flow

1. **Data Generation**: Python script generates random transaction data
   ```json
   {
     "transaction_id": "TXN001",
     "product_id": "PROD123",
     "product_name": "Wireless Mouse",
     "product_category": "Electronics",
     "product_price": 29.99,
     "product_quantity": 2,
     "total_amount": 59.98,
     "customer_id": "CUST456",
     "transaction_date": "2024-01-20T10:30:00",
     "payment_method": "credit_card"
   }
   ```

2. **Kafka Ingestion**: Data sent to `financial_transactions` topic

3. **Flink Processing**:
   - Deserializes JSON messages
   - Performs aggregations (by category, day, month)
   - Writes to multiple sinks

4. **Data Storage**:
   - Raw transactions → OpenSearch (searchable)
   - Aggregated metrics → PostgreSQL (queryable)

5. **Visualization**: OpenSearch Dashboards for real-time insights

## 📈 Visualizations

### Available Dashboards
- **Sales Overview**: Total revenue, transaction count, average order value
- **Product Performance**: Top products, categories, and brands
- **Time Series Analysis**: Daily and monthly sales trends
- **Customer Insights**: Payment preferences, buying patterns

### Sample Visualizations
- 🍩 Product Category Distribution (Donut Chart)
- 📊 Sales by Brand (Bar Chart)
- 📈 Revenue Trends (Line Chart)
- 💳 Payment Methods (Pie Chart)
- 🎯 KPI Metrics (Metric Cards)
- 📋 Top Customers (Data Table)


## 🎓 Key Learnings

- Real-time stream processing with Apache Flink
- Event-driven architecture patterns
- Multi-sink data pipelines
- Stateful stream aggregations
- Time window operations
- Custom sink implementations
- Data visualization best practices

