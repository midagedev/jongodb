package org.jongodb.benchmark.app;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.index.CompoundIndex;
import org.springframework.data.mongodb.core.index.Indexed;
import org.springframework.data.mongodb.core.mapping.Document;

@Document("orders")
@CompoundIndex(name = "customer_status", def = "{'customerId': 1, 'status': 1}")
public class Order {
    @Id
    private String id;

    @Indexed(unique = true)
    private String orderNumber;

    @Indexed
    private String customerId;

    private String status;
    private long totalCents;
    private int version;
    private Instant createdAt;
    private List<OrderLine> lines = new ArrayList<>();
    private List<String> tags = new ArrayList<>();

    public Order() {}

    public Order(
            final String orderNumber,
            final String customerId,
            final String status,
            final Instant createdAt,
            final List<OrderLine> lines,
            final List<String> tags) {
        this.orderNumber = orderNumber;
        this.customerId = customerId;
        this.status = status;
        this.createdAt = createdAt;
        this.lines = new ArrayList<>(lines);
        this.tags = new ArrayList<>(tags);
        this.totalCents = lines.stream().mapToLong(line -> line.getUnitCents() * line.getQuantity()).sum();
    }

    public String getId() {
        return id;
    }

    public void setId(final String id) {
        this.id = id;
    }

    public String getOrderNumber() {
        return orderNumber;
    }

    public void setOrderNumber(final String orderNumber) {
        this.orderNumber = orderNumber;
    }

    public String getCustomerId() {
        return customerId;
    }

    public void setCustomerId(final String customerId) {
        this.customerId = customerId;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(final String status) {
        this.status = status;
    }

    public long getTotalCents() {
        return totalCents;
    }

    public void setTotalCents(final long totalCents) {
        this.totalCents = totalCents;
    }

    public int getVersion() {
        return version;
    }

    public void setVersion(final int version) {
        this.version = version;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public void setCreatedAt(final Instant createdAt) {
        this.createdAt = createdAt;
    }

    public List<OrderLine> getLines() {
        return lines;
    }

    public void setLines(final List<OrderLine> lines) {
        this.lines = lines;
    }

    public List<String> getTags() {
        return tags;
    }

    public void setTags(final List<String> tags) {
        this.tags = tags;
    }
}
