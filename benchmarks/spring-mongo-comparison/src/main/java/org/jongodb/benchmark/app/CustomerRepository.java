package org.jongodb.benchmark.app;

import java.util.List;
import java.util.Optional;
import org.springframework.data.mongodb.repository.MongoRepository;

public interface CustomerRepository extends MongoRepository<Customer, String> {
    Optional<Customer> findByEmail(String email);

    List<Customer> findByTierOrderByNameAsc(String tier);
}
