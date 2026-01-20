package Sink;

import Dto.Transaction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpPut;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.util.EntityUtils;

public class OpenSearchHttpSink extends RichSinkFunction<Transaction> {
    private transient CloseableHttpClient httpClient;
    private final String opensearchUrl;
    private final String indexName;

    public OpenSearchHttpSink(String opensearchUrl, String indexName) {
        this.opensearchUrl = opensearchUrl;
        this.indexName = indexName;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        httpClient = HttpClients.createDefault();
        
        // Create index if it doesn't exist
        createIndexIfNotExists();
    }

    private void createIndexIfNotExists() {
        try {
            HttpPut createIndex = new HttpPut(opensearchUrl + "/" + indexName);
            createIndex.setHeader("Content-Type", "application/json");
            
            String mappings = "{"
                + "\"mappings\": {"
                + "  \"properties\": {"
                + "    \"transaction_id\": {\"type\": \"keyword\"},"
                + "    \"product_id\": {\"type\": \"keyword\"},"
                + "    \"product_name\": {\"type\": \"text\"},"
                + "    \"product_category\": {\"type\": \"keyword\"},"
                + "    \"product_price\": {\"type\": \"double\"},"
                + "    \"product_quantity\": {\"type\": \"integer\"},"
                + "    \"product_brand\": {\"type\": \"keyword\"},"
                + "    \"total_amount\": {\"type\": \"double\"},"
                + "    \"currency\": {\"type\": \"keyword\"},"
                + "    \"customer_id\": {\"type\": \"keyword\"},"
                + "    \"transaction_date\": {\"type\": \"date\"},"
                + "    \"payment_method\": {\"type\": \"keyword\"}"
                + "  }"
                + "}"
                + "}";
            
            createIndex.setEntity(new StringEntity(mappings));
            
            try (CloseableHttpResponse response = httpClient.execute(createIndex)) {
                int statusCode = response.getStatusLine().getStatusCode();
                if (statusCode == 200 || statusCode == 400) { // 400 means index already exists
                    System.out.println("Index '" + indexName + "' ready");
                }
            }
        } catch (Exception e) {
            System.err.println("Error creating index: " + e.getMessage());
        }
    }

    private String escapeJson(String value) {
        if (value == null) return "null";
        return "\"" + value.replace("\\", "\\\\")
                           .replace("\"", "\\\"")
                           .replace("\n", "\\n")
                           .replace("\r", "\\r")
                           .replace("\t", "\\t") + "\"";
    }

    @Override
    public void invoke(Transaction transaction, Context context) throws Exception {
        // Build JSON manually to avoid Jackson issues
        StringBuilder json = new StringBuilder();
        json.append("{");
        json.append("\"transaction_id\":").append(escapeJson(transaction.getTransactionId())).append(",");
        json.append("\"product_id\":").append(escapeJson(transaction.getProductId())).append(",");
        json.append("\"product_name\":").append(escapeJson(transaction.getProductName())).append(",");
        json.append("\"product_category\":").append(escapeJson(transaction.getProductCategory())).append(",");
        json.append("\"product_price\":").append(transaction.getProductPrice()).append(",");
        json.append("\"product_quantity\":").append(transaction.getProductQuantity()).append(",");
        json.append("\"product_brand\":").append(escapeJson(transaction.getProductBrand())).append(",");
        json.append("\"total_amount\":").append(transaction.getTotalAmount()).append(",");
        json.append("\"currency\":").append(escapeJson(transaction.getCurrency())).append(",");
        json.append("\"customer_id\":").append(escapeJson(transaction.getCustomerId())).append(",");
        json.append("\"transaction_date\":").append(escapeJson(transaction.getTransactionDate())).append(",");
        json.append("\"payment_method\":").append(escapeJson(transaction.getPaymentMethod()));
        json.append("}");

        // Use PUT with document ID for idempotent writes
        String url = opensearchUrl + "/" + indexName + "/_doc/" + transaction.getTransactionId();
        HttpPut httpPut = new HttpPut(url);
        httpPut.setHeader("Content-Type", "application/json");
        httpPut.setEntity(new StringEntity(json.toString(), "UTF-8"));

        try (CloseableHttpResponse response = httpClient.execute(httpPut)) {
            int statusCode = response.getStatusLine().getStatusCode();
            if (statusCode < 200 || statusCode >= 300) {
                String responseBody = EntityUtils.toString(response.getEntity());
                System.err.println("Failed to index document: " + statusCode + " - " + responseBody);
            }
        } catch (Exception e) {
            System.err.println("Error sending to OpenSearch: " + e.getMessage());
            // Don't fail the job on OpenSearch errors
        }
    }

    @Override
    public void close() throws Exception {
        super.close();
        if (httpClient != null) {
            httpClient.close();
        }
    }
}