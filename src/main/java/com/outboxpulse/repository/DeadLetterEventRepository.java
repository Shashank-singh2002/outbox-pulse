package com.outboxpulse.repository;

import com.outboxpulse.domain.DeadLetterEventEntity;
import com.outboxpulse.domain.DeadLetterStatus;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

/**
 * Spring Data JPA repository for {@link DeadLetterEventEntity}.
 */
public interface DeadLetterEventRepository extends JpaRepository<DeadLetterEventEntity, UUID> {

    List<DeadLetterEventEntity> findTop50ByOrderByReceivedAtDesc();

    long countByStatus(DeadLetterStatus status);
}
