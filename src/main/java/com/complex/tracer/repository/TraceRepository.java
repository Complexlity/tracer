package com.complex.tracer.repository;

import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import com.complex.tracer.models.TraceModel;

@Repository
public interface TraceRepository extends JpaRepository<TraceModel, UUID> {

    @Modifying
    @Query(value = "TRUNCATE TABLE traces CASCADE", nativeQuery = true)
    void truncateTraces();

    @Modifying
    @Query(value = """
            INSERT INTO traces (trace_id, start_time, end_time)
            VALUES (:traceId, :startTime, :endTime)
            ON CONFLICT (trace_id)
            DO UPDATE SET start_time = EXCLUDED.start_time, end_time = EXCLUDED.end_time
            """, nativeQuery = true)
    void upsertTrace(@Param("traceId") UUID traceId, @Param("startTime") long startTime,
            @Param("endTime") long endTime);

    @Modifying
    @Query(value = """
            UPDATE traces SET
                span_count = :spanCount,
                has_error = has_error OR :hasError,
                start_time = LEAST(start_time, :minStart),
                end_time = GREATEST(end_time, :maxEnd),
                root_service = COALESCE(root_service, :rootService)
            WHERE trace_id = :traceId
            """, nativeQuery = true)
    void updateTraceSummary(@Param("traceId") UUID traceId, @Param("spanCount") int spanCount,
            @Param("hasError") boolean hasError, @Param("minStart") long minStart,
            @Param("maxEnd") long maxEnd, @Param("rootService") String rootService);
}
