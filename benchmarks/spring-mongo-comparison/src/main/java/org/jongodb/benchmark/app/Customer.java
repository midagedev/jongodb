package org.jongodb.benchmark.app;

import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.index.Indexed;
import org.springframework.data.mongodb.core.mapping.Document;

@Document("customers")
public class Customer {
    @Id
    private String id;

    @Indexed(unique = true)
    private String email;

    private String name;
    private String tier;
    private long creditCents;

    public Customer() {}

    public Customer(final String id, final String email, final String name, final String tier, final long creditCents) {
        this.id = id;
        this.email = email;
        this.name = name;
        this.tier = tier;
        this.creditCents = creditCents;
    }

    public String getId() {
        return id;
    }

    public void setId(final String id) {
        this.id = id;
    }

    public String getEmail() {
        return email;
    }

    public void setEmail(final String email) {
        this.email = email;
    }

    public String getName() {
        return name;
    }

    public void setName(final String name) {
        this.name = name;
    }

    public String getTier() {
        return tier;
    }

    public void setTier(final String tier) {
        this.tier = tier;
    }

    public long getCreditCents() {
        return creditCents;
    }

    public void setCreditCents(final long creditCents) {
        this.creditCents = creditCents;
    }
}
