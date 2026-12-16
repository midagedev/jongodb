package org.jongodb.benchmark.app;

import static org.springframework.data.mongodb.core.aggregation.Aggregation.group;
import static org.springframework.data.mongodb.core.aggregation.Aggregation.limit;
import static org.springframework.data.mongodb.core.aggregation.Aggregation.match;
import static org.springframework.data.mongodb.core.aggregation.Aggregation.newAggregation;
import static org.springframework.data.mongodb.core.aggregation.Aggregation.project;
import static org.springframework.data.mongodb.core.aggregation.Aggregation.sort;
import static org.springframework.data.mongodb.core.aggregation.Aggregation.unwind;
import static org.springframework.data.mongodb.core.query.Criteria.where;
import static org.springframework.data.mongodb.core.query.Query.query;

import java.util.List;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.FindAndModifyOptions;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.aggregation.Aggregation;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Service;

@Service
public class OrderService {
    private final MongoTemplate template;

    public OrderService(final MongoTemplate template) {
        this.template = template;
    }

    public boolean markStatus(final String orderNumber, final String status) {
        return template
                        .updateFirst(
                                query(where("orderNumber").is(orderNumber)),
                                new Update().set("status", status).inc("version", 1),
                                Order.class)
                        .getModifiedCount()
                == 1;
    }

    public long cancelAllFor(final String customerId) {
        return template
                .updateMulti(
                        query(where("customerId").is(customerId).and("status").is("NEW")),
                        new Update().set("status", "CANCELLED").inc("version", 1),
                        Order.class)
                .getModifiedCount();
    }

    public Order addTag(final String orderNumber, final String tag) {
        return template.findAndModify(
                query(where("orderNumber").is(orderNumber)),
                new Update().addToSet("tags", tag).inc("version", 1),
                FindAndModifyOptions.options().returnNew(true),
                Order.class);
    }

    public void addLine(final String orderNumber, final OrderLine line) {
        template.updateFirst(
                query(where("orderNumber").is(orderNumber)),
                new Update()
                        .push("lines", line)
                        .inc("totalCents", line.getUnitCents() * line.getQuantity())
                        .inc("version", 1),
                Order.class);
    }

    public void upsertCustomerCredit(final String customerId, final String email, final long deltaCents) {
        template.upsert(
                query(where("_id").is(customerId)),
                new Update()
                        .setOnInsert("email", email)
                        .setOnInsert("tier", "STANDARD")
                        .inc("creditCents", deltaCents),
                Customer.class);
    }

    public List<CustomerRevenue> revenueByCustomer(final String status, final int top) {
        final Aggregation aggregation = newAggregation(
                match(where("status").is(status)),
                group("customerId").sum("totalCents").as("revenueCents").count().as("orders"),
                sort(Sort.by(Sort.Order.desc("revenueCents"), Sort.Order.asc("_id"))),
                limit(top),
                project("revenueCents", "orders").and("_id").as("customerId"));
        return template.aggregate(aggregation, Order.class, CustomerRevenue.class).getMappedResults();
    }

    public List<SkuQuantity> quantityBySku() {
        final Aggregation aggregation = newAggregation(
                unwind("lines"),
                group("lines.sku").sum("lines.quantity").as("quantity"),
                sort(Sort.by(Sort.Order.desc("quantity"), Sort.Order.asc("_id"))),
                project("quantity").and("_id").as("sku"));
        return template.aggregate(aggregation, Order.class, SkuQuantity.class).getMappedResults();
    }

    public List<StatusCount> countByStatus() {
        final Aggregation aggregation = newAggregation(
                group("status").count().as("count").avg("totalCents").as("averageCents"),
                sort(Sort.by(Sort.Order.asc("_id"))),
                project("count", "averageCents").and("_id").as("status"));
        return template.aggregate(aggregation, Order.class, StatusCount.class).getMappedResults();
    }

    public record CustomerRevenue(String customerId, long revenueCents, long orders) {}

    public record SkuQuantity(String sku, long quantity) {}

    public record StatusCount(String status, long count, double averageCents) {}
}
