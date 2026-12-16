package org.jongodb.benchmark.suite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.jongodb.benchmark.app.Customer;
import org.jongodb.benchmark.app.Order;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.index.IndexInfo;

class IndexConstraintTest extends AbstractMongoIntegrationTest {
    @Autowired
    MongoTemplate template;

    @Test
    void createsDeclaredIndexes() {
        final List<String> names = template.indexOps(Order.class).getIndexInfo().stream()
                .map(IndexInfo::getName)
                .toList();
        assertThat(names).contains("_id_", "orderNumber", "customerId", "customer_status");
    }

    @Test
    void rejectsDuplicateUniqueKeyOnInsert() {
        orders.save(order(1));
        assertThatThrownBy(() -> orders.save(order(1))).isInstanceOf(DuplicateKeyException.class);
        assertThat(orders.count()).isEqualTo(1);
    }

    @Test
    void rejectsDuplicateUniqueKeyOnUpdate() {
        customers.save(new Customer("a", "a@example.com", "A", "GOLD", 0));
        final Customer second = customers.save(new Customer("b", "b@example.com", "B", "GOLD", 0));
        second.setEmail("a@example.com");

        assertThatThrownBy(() -> customers.save(second)).isInstanceOf(DuplicateKeyException.class);
        assertThat(customers.findByEmail("b@example.com")).isPresent();
    }

    @Test
    void allowsSameValueAfterDelete() {
        final Order first = orders.save(order(7));
        orders.delete(first);
        assertThat(orders.save(order(7)).getId()).isNotNull();
    }

    @Test
    void sortsByDerivedQueryOnSecondCollection() {
        customers.saveAll(List.of(
                new Customer("1", "z@example.com", "Zed", "GOLD", 10),
                new Customer("2", "m@example.com", "Mia", "GOLD", 20),
                new Customer("3", "a@example.com", "Ann", "STANDARD", 30)));
        assertThat(customers.findByTierOrderByNameAsc("GOLD")).extracting(Customer::getName).containsExactly("Mia", "Zed");
    }
}
