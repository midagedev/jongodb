package org.jongodb.benchmark.app;

import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;

/**
 * Small order-management service used as the system under test.
 *
 * <p>It is intentionally ordinary Spring Data MongoDB code: a repository, a template-based service,
 * and one transactional service.
 */
@SpringBootApplication
@EnableTransactionManagement
public class BenchApplication {
    @Bean
    MongoTransactionManager transactionManager(final MongoDatabaseFactory factory) {
        return new MongoTransactionManager(factory);
    }
}
