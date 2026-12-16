package org.jongodb.benchmark.app;

import java.time.Instant;
import java.util.List;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Two-collection write that must be atomic: debit the customer, then create the order. */
@Service
public class CheckoutService {
    private final OrderRepository orders;
    private final CustomerRepository customers;

    public CheckoutService(final OrderRepository orders, final CustomerRepository customers) {
        this.orders = orders;
        this.customers = customers;
    }

    @Transactional
    public Order checkout(final String customerId, final String orderNumber, final List<OrderLine> lines) {
        final Customer customer = customers.findById(customerId).orElseThrow();
        final Order order = new Order(orderNumber, customerId, "PAID", Instant.now(), lines, List.of());
        customer.setCreditCents(customer.getCreditCents() - order.getTotalCents());
        customers.save(customer);
        if (customer.getCreditCents() < 0) {
            throw new InsufficientCreditException(customerId);
        }
        return orders.save(order);
    }

    public static final class InsufficientCreditException extends RuntimeException {
        InsufficientCreditException(final String customerId) {
            super("insufficient credit for " + customerId);
        }
    }
}
