package com.outboxpulse.repository;

import com.outboxpulse.domain.OutboxEventEntity;
import com.outboxpulse.domain.OutboxStatus;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

/**
 * Spring Data JPA repository for {@link OutboxEventEntity}.
 */
public interface OutboxEventRepository extends JpaRepository<OutboxEventEntity, UUID> {

    List<OutboxEventEntity> findByAggregateIdOrderByCreatedAtAsc(String aggregateId);

    List<OutboxEventEntity> findTop50ByOrderByCreatedAtDesc();

    List<OutboxEventEntity> findTop50ByStatusOrderByCreatedAtDesc(OutboxStatus status);

    long countByStatus(OutboxStatus status);

    @Query(value = """
            SELECT * FROM outbox_events
            WHERE status = 'PENDING'
              AND next_attempt_at <= :now
            ORDER BY created_at ASC
            LIMIT :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEventEntity> findPendingEventsForRelay(
            @Param("now") Instant now,
            @Param("batchSize") int batchSize);
}
