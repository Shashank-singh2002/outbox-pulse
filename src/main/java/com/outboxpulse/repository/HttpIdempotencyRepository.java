package com.outboxpulse.repository;

import com.outboxpulse.domain.HttpIdempotencyEntity;
import org.springframework.data.jpa.repository.JpaRepository;

/**
 * Spring Data JPA repository for {@link HttpIdempotencyEntity}.
 */
public interface HttpIdempotencyRepository extends JpaRepository<HttpIdempotencyEntity, String> {
}
