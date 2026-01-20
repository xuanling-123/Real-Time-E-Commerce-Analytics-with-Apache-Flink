package FlinkCommerce;

import Deserializer.JSONValueDeserializationSchema;
import Dto.Transaction;
import Dto.SalesPerCategory;
import Dto.SalesPerDay;
import Dto.SalesPerMonth;
import Sink.OpenSearchHttpSink;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.Date;

public class DataStreamJob {
    private static final String jdbcUrl = "jdbc:postgresql://localhost:5432/postgres";
    private static final String username = "postgres";
    private static final String password = "postgres";

    public static void main(String[] args) throws Exception {
        createTables();

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        String topic = "financial_transactions";

        KafkaSource<Transaction> source = KafkaSource.<Transaction>builder()
                .setBootstrapServers("localhost:9092")
                .setTopics(topic)
                .setGroupId("flink-consumer-group")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new JSONValueDeserializationSchema())
                .build();
            
        DataStream<Transaction> transactionStream = env.fromSource(
                source,
                WatermarkStrategy.noWatermarks(),
                "Kafka Source"
        );

        transactionStream.print();

        JdbcExecutionOptions execOptions = new JdbcExecutionOptions.Builder()
                .withBatchSize(1000)
                .withBatchIntervalMs(200)
                .withMaxRetries(5)
                .build();

        JdbcConnectionOptions connOptions = new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                .withUrl(jdbcUrl)
                .withDriverName("org.postgresql.Driver")
                .withUsername(username)
                .withPassword(password)
                .build();

        // 1. Insert into PostgreSQL transactions table
        transactionStream.addSink(
                JdbcSink.sink(
                    "INSERT INTO transactions (transaction_id, product_id, product_name, product_category, product_price, product_quantity, product_brand, total_amount, currency, customer_id, transaction_date, payment_method) " +
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) " + 
                    "ON CONFLICT (transaction_id) DO NOTHING",
                    (preparedStatement, transaction) -> {
                        preparedStatement.setString(1, transaction.getTransactionId());
                        preparedStatement.setString(2, transaction.getProductId());
                        preparedStatement.setString(3, transaction.getProductName());
                        preparedStatement.setString(4, transaction.getProductCategory());
                        preparedStatement.setDouble(5, transaction.getProductPrice());
                        preparedStatement.setInt(6, transaction.getProductQuantity());
                        preparedStatement.setString(7, transaction.getProductBrand());
                        preparedStatement.setDouble(8, transaction.getTotalAmount());
                        preparedStatement.setString(9, transaction.getCurrency());
                        preparedStatement.setString(10, transaction.getCustomerId());
                        preparedStatement.setString(11, transaction.getTransactionDate());
                        preparedStatement.setString(12, transaction.getPaymentMethod());
                    },
                    execOptions,
                    connOptions
                )
        ).name("Insert into transactions table");

        // 2. Stream to OpenSearch using custom HTTP sink
        transactionStream.addSink(new OpenSearchHttpSink("http://localhost:9200", "transactions"))
                .name("Stream to OpenSearch");

        // 3. Sales Per Category Aggregation
        DataStream<SalesPerCategory> salesPerCategoryStream = transactionStream
                .map(transaction -> {
                    DateTimeFormatter formatter = DateTimeFormatter.ISO_DATE_TIME;
                    LocalDate date = LocalDate.parse(transaction.getTransactionDate(), formatter);
                    Date transactionDate = java.sql.Date.valueOf(date);
                    String category = transaction.getProductCategory();
                    double totalSales = transaction.getTotalAmount();
                    return new SalesPerCategory(transactionDate, category, totalSales);
                })
                .keyBy(SalesPerCategory::getCategory)
                .reduce((salesPerCategory, t1) -> {
                    salesPerCategory.setTotalSales(salesPerCategory.getTotalSales() + t1.getTotalSales());
                    return salesPerCategory;
                });

        salesPerCategoryStream.addSink(
                JdbcSink.sink(
                    "INSERT INTO sales_per_category (transaction_date, category, total_sales) " +
                    "VALUES (?, ?, ?) " +
                    "ON CONFLICT (transaction_date, category) DO UPDATE SET " +
                    "total_sales = EXCLUDED.total_sales",
                    (preparedStatement, salesPerCategory) -> {
                        preparedStatement.setDate(1, new java.sql.Date(salesPerCategory.getTransactionDate().getTime()));
                        preparedStatement.setString(2, salesPerCategory.getCategory());
                        preparedStatement.setDouble(3, salesPerCategory.getTotalSales());
                    },
                    execOptions,
                    connOptions
                )
        ).name("Insert into sales_per_category table");

        // 4. Sales Per Day Aggregation
        DataStream<SalesPerDay> salesPerDayStream = transactionStream
                .map(transaction -> {
                    DateTimeFormatter formatter = DateTimeFormatter.ISO_DATE_TIME;
                    LocalDate date = LocalDate.parse(transaction.getTransactionDate(), formatter);
                    Date transactionDate = java.sql.Date.valueOf(date);
                    double totalSales = transaction.getTotalAmount();
                    return new SalesPerDay(transactionDate, totalSales);
                })
                .keyBy(salesPerDay -> salesPerDay.getTransactionDate())
                .reduce((salesPerDay, t1) -> {
                    salesPerDay.setTotalSales(salesPerDay.getTotalSales() + t1.getTotalSales());
                    return salesPerDay;
                });

        salesPerDayStream.addSink(
                JdbcSink.sink(
                    "INSERT INTO sales_per_day (transaction_date, total_sales) " +
                    "VALUES (?, ?) " +
                    "ON CONFLICT (transaction_date) DO UPDATE SET " +
                    "total_sales = EXCLUDED.total_sales",
                    (preparedStatement, salesPerDay) -> {
                        preparedStatement.setDate(1, new java.sql.Date(salesPerDay.getTransactionDate().getTime()));
                        preparedStatement.setDouble(2, salesPerDay.getTotalSales());
                    },
                    execOptions,
                    connOptions
                )
        ).name("Insert into sales_per_day table");

        // 5. Sales Per Month Aggregation
        DataStream<SalesPerMonth> salesPerMonthStream = transactionStream
                .map(transaction -> {
                    DateTimeFormatter formatter = DateTimeFormatter.ISO_DATE_TIME;
                    LocalDate date = LocalDate.parse(transaction.getTransactionDate(), formatter);
                    int year = date.getYear();
                    int month = date.getMonthValue();
                    double totalSales = transaction.getTotalAmount();
                    return new SalesPerMonth(year, month, totalSales);
                })
                .keyBy(salesPerMonth -> salesPerMonth.getYear() + "-" + salesPerMonth.getMonth())
                .reduce((salesPerMonth, t1) -> {
                    salesPerMonth.setTotalSales(salesPerMonth.getTotalSales() + t1.getTotalSales());
                    return salesPerMonth;
                });

        salesPerMonthStream.addSink(
                JdbcSink.sink(
                    "INSERT INTO sales_per_month (year, month, total_sales) " +
                    "VALUES (?, ?, ?) " +
                    "ON CONFLICT (year, month) DO UPDATE SET " +
                    "total_sales = EXCLUDED.total_sales",
                    (preparedStatement, salesPerMonth) -> {
                        preparedStatement.setInt(1, salesPerMonth.getYear());
                        preparedStatement.setInt(2, salesPerMonth.getMonth());
                        preparedStatement.setDouble(3, salesPerMonth.getTotalSales());
                    },
                    execOptions,
                    connOptions
                )
        ).name("Insert into sales_per_month table");

        env.execute("Flink ECommerce Realtime Streaming");
    }

    private static void createTables() {
        try (Connection conn = DriverManager.getConnection(jdbcUrl, username, password);
             Statement stmt = conn.createStatement()) {
            
            String createTransactionsSQL = "CREATE TABLE IF NOT EXISTS transactions (" +
                    "transaction_id VARCHAR(255) PRIMARY KEY, " +
                    "product_id VARCHAR(255), " +
                    "product_name VARCHAR(255), " +
                    "product_category VARCHAR(255), " +
                    "product_price DOUBLE PRECISION, " +
                    "product_quantity INTEGER, " +
                    "product_brand VARCHAR(255), " +
                    "total_amount DOUBLE PRECISION, " +
                    "currency VARCHAR(255), " +
                    "customer_id VARCHAR(255), " +
                    "transaction_date VARCHAR(255), " +
                    "payment_method VARCHAR(255)" +
                    ")";
            stmt.execute(createTransactionsSQL);
            System.out.println("Table 'transactions' created successfully!");

            String createSalesPerCategorySQL = "CREATE TABLE IF NOT EXISTS sales_per_category (" +
                    "transaction_date DATE, " +
                    "category VARCHAR(255), " +
                    "total_sales DOUBLE PRECISION, " +
                    "PRIMARY KEY (transaction_date, category)" +
                    ")";
            stmt.execute(createSalesPerCategorySQL);
            System.out.println("Table 'sales_per_category' created successfully!");

            String createSalesPerDaySQL = "CREATE TABLE IF NOT EXISTS sales_per_day (" +
                    "transaction_date DATE PRIMARY KEY, " +
                    "total_sales DOUBLE PRECISION" +
                    ")";
            stmt.execute(createSalesPerDaySQL);
            System.out.println("Table 'sales_per_day' created successfully!");

            String createSalesPerMonthSQL = "CREATE TABLE IF NOT EXISTS sales_per_month (" +
                    "year INTEGER, " +
                    "month INTEGER, " +
                    "total_sales DOUBLE PRECISION, " +
                    "PRIMARY KEY (year, month)" +
                    ")";
            stmt.execute(createSalesPerMonthSQL);
            System.out.println("Table 'sales_per_month' created successfully!");
            
        } catch (Exception e) {
            System.err.println("Error creating tables: " + e.getMessage());
            e.printStackTrace();
        }
    }
}