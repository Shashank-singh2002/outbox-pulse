package com.outboxpulse.repository;

import com.outboxpulse.domain.OrderEntity;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

/**
 * Spring Data JPA repository for {@link OrderEntity}.
 */
public interface OrderRepository extends JpaRepository<OrderEntity, UUID> {

    List<OrderEntity> findTop50ByOrderByCreatedAtDesc();
}
