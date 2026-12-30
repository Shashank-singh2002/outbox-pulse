package com.outboxpulse.repository;

import com.outboxpulse.domain.ProcessedEventEntity;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

/**
 * Spring Data JPA repository for {@link ProcessedEventEntity}.
 */
public interface ProcessedEventRepository extends JpaRepository<ProcessedEventEntity, UUID> {

    List<ProcessedEventEntity> findByAggregateIdOrderByProcessedAtAsc(String aggregateId);
}
