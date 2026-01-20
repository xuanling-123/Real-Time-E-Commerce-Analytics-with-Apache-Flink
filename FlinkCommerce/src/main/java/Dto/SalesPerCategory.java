package Dto;

import java.util.Date;

public class SalesPerCategory {
    private Date transactionDate;
    private String category;
    private double totalSales;

    public SalesPerCategory() {}

    public SalesPerCategory(Date transactionDate, String category, double totalSales) {
        this.transactionDate = transactionDate;
        this.category = category;
        this.totalSales = totalSales;
    }

    public Date getTransactionDate() { return transactionDate; }
    public void setTransactionDate(Date transactionDate) { this.transactionDate = transactionDate; }

    public String getCategory() { return category; }
    public void setCategory(String category) { this.category = category; }

    public double getTotalSales() { return totalSales; }
    public void setTotalSales(double totalSales) { this.totalSales = totalSales; }
}