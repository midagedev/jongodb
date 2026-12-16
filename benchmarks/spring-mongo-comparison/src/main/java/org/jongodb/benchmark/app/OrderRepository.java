package org.jongodb.benchmark.app;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.repository.MongoRepository;
import org.springframework.data.mongodb.repository.Query;

public interface OrderRepository extends MongoRepository<Order, String> {
    Optional<Order> findByOrderNumber(String orderNumber);

    List<Order> findByCustomerId(String customerId);

    List<Order> findByCustomerIdAndStatus(String customerId, String status);

    List<Order> findByStatusIn(Collection<String> statuses, Sort sort);

    List<Order> findByTotalCentsBetween(long from, long to);

    List<Order> findByCreatedAtAfter(Instant instant);

    List<Order> findByTagsContaining(String tag);

    List<Order> findByOrderNumberStartingWith(String prefix);

    Page<Order> findByStatus(String status, Pageable pageable);

    long countByStatus(String status);

    boolean existsByOrderNumber(String orderNumber);

    long deleteByStatus(String status);

    @Query("{ 'lines.sku': ?0, 'totalCents': { $gte: ?1 } }")
    List<Order> findBySkuWithMinimumTotal(String sku, long minimumTotalCents);
}
