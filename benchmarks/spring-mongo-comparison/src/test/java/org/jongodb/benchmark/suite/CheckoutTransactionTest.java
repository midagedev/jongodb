package org.jongodb.benchmark.suite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.jongodb.benchmark.app.CheckoutService;
import org.jongodb.benchmark.app.CheckoutService.InsufficientCreditException;
import org.jongodb.benchmark.app.Customer;
import org.jongodb.benchmark.app.Order;
import org.jongodb.benchmark.app.OrderLine;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

class CheckoutTransactionTest extends AbstractMongoIntegrationTest {
    @Autowired
    CheckoutService checkout;

    @Test
    void commitsBothWrites() {
        customers.save(new Customer("c1", "c1@example.com", "One", "GOLD", 10_000));

        final Order order = checkout.checkout("c1", "ORD-TX-1", List.of(new OrderLine("sku-1", 2, 1_500)));

        assertThat(order.getId()).isNotNull();
        assertThat(orders.findByOrderNumber("ORD-TX-1")).isPresent();
        assertThat(customers.findById("c1").orElseThrow().getCreditCents()).isEqualTo(7_000);
    }

    @Test
    void rollsBackDebitWhenCheckoutFails() {
        customers.save(new Customer("c2", "c2@example.com", "Two", "STANDARD", 1_000));

        assertThatThrownBy(() -> checkout.checkout("c2", "ORD-TX-2", List.of(new OrderLine("sku-1", 2, 1_500))))
                .isInstanceOf(InsufficientCreditException.class);

        assertThat(orders.findByOrderNumber("ORD-TX-2")).isEmpty();
        assertThat(customers.findById("c2").orElseThrow().getCreditCents()).isEqualTo(1_000);
    }

    @Test
    void runsSeveralTransactionsInSequence() {
        customers.save(new Customer("c3", "c3@example.com", "Three", "GOLD", 5_000));
        for (int i = 0; i < 5; i++) {
            checkout.checkout("c3", "ORD-TX-3-" + i, List.of(new OrderLine("sku-" + i, 1, 500)));
        }
        assertThat(orders.findByCustomerId("c3")).hasSize(5);
        assertThat(customers.findById("c3").orElseThrow().getCreditCents()).isEqualTo(2_500);
    }
}
