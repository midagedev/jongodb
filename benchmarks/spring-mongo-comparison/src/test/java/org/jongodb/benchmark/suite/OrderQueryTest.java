package org.jongodb.benchmark.suite;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.jongodb.benchmark.app.Order;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;

class OrderQueryTest extends AbstractMongoIntegrationTest {
    @BeforeEach
    void seed() {
        seedOrders(200);
    }

    @Test
    void findsByIndexedField() {
        assertThat(orders.findByCustomerId("c3")).hasSize(20).allMatch(o -> o.getCustomerId().equals("c3"));
    }

    @Test
    void findsByCompoundCondition() {
        // customer c3 owns index 3, 13, 23, ...; CANCELLED is index % 4 == 3 -> 3, 23, 43, ...
        final List<Order> found = orders.findByCustomerIdAndStatus("c3", "CANCELLED");
        assertThat(found).hasSize(10).allMatch(o -> o.getStatus().equals("CANCELLED"));
    }

    @Test
    void findsWithInAndSort() {
        final List<Order> found =
                orders.findByStatusIn(List.of("NEW", "PAID"), Sort.by(Sort.Direction.DESC, "orderNumber"));
        assertThat(found).hasSize(100);
        assertThat(found.get(0).getOrderNumber()).isEqualTo("ORD-00197");
        assertThat(found).extracting(Order::getOrderNumber).isSortedAccordingTo((a, b) -> b.compareTo(a));
    }

    @Test
    void findsByNumericRange() {
        final List<Order> found = orders.findByTotalCentsBetween(2_000, 3_000);
        assertThat(found).isNotEmpty().allMatch(o -> o.getTotalCents() > 2_000 && o.getTotalCents() < 3_000);
    }

    @Test
    void findsByDateComparison() {
        assertThat(orders.findByCreatedAtAfter(BASE_TIME.plusSeconds(150 * 60L))).hasSize(49);
    }

    @Test
    void findsByArrayMembership() {
        assertThat(orders.findByTagsContaining("even")).hasSize(100);
        assertThat(orders.findByTagsContaining("t0")).hasSize(67);
    }

    @Test
    void findsByPrefixRegex() {
        assertThat(orders.findByOrderNumberStartingWith("ORD-0001")).hasSize(10);
    }

    @Test
    void pagesThroughResults() {
        final Page<Order> first = orders.findByStatus("PAID", PageRequest.of(0, 15, Sort.by("orderNumber")));
        final Page<Order> last = orders.findByStatus("PAID", PageRequest.of(3, 15, Sort.by("orderNumber")));

        assertThat(first.getTotalElements()).isEqualTo(50);
        assertThat(first.getTotalPages()).isEqualTo(4);
        assertThat(first.getContent()).hasSize(15);
        assertThat(first.getContent().get(0).getOrderNumber()).isEqualTo("ORD-00001");
        assertThat(last.getContent()).hasSize(5);
    }

    @Test
    void runsAnnotatedQueryOnNestedField() {
        final List<Order> found = orders.findBySkuWithMinimumTotal("sku-2", 3_000);
        assertThat(found).isNotEmpty().allSatisfy(o -> {
            assertThat(o.getTotalCents()).isGreaterThanOrEqualTo(3_000);
            assertThat(o.getLines()).anyMatch(line -> line.getSku().equals("sku-2"));
        });
    }

    @Test
    void countsByDerivedQuery() {
        assertThat(orders.countByStatus("NEW")).isEqualTo(50);
        assertThat(orders.count()).isEqualTo(200);
    }
}
