package org.jongodb.benchmark.app;

public class OrderLine {
    private String sku;
    private int quantity;
    private long unitCents;

    public OrderLine() {}

    public OrderLine(final String sku, final int quantity, final long unitCents) {
        this.sku = sku;
        this.quantity = quantity;
        this.unitCents = unitCents;
    }

    public String getSku() {
        return sku;
    }

    public void setSku(final String sku) {
        this.sku = sku;
    }

    public int getQuantity() {
        return quantity;
    }

    public void setQuantity(final int quantity) {
        this.quantity = quantity;
    }

    public long getUnitCents() {
        return unitCents;
    }

    public void setUnitCents(final long unitCents) {
        this.unitCents = unitCents;
    }
}
