package com.complex.tracer.repository;

import java.util.List;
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

    /**
     * Selects up to {@code limit} expired trace ids in a stable order.
     * {@code FOR UPDATE SKIP LOCKED} locks the selected rows and skips any row
     * that ingestion is currently upserting, so eviction never waits on writers.
     */
    @Query(value = """
            SELECT trace_id FROM traces
            WHERE start_time < :cutoff
            ORDER BY trace_id
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<UUID> findExpiredTraceIds(@Param("cutoff") long cutoff, @Param("limit") int limit);

    //cascades delete to spans see @schema.sql
    @Modifying
    @Query(value = """
            DELETE FROM traces
            WHERE trace_id IN :ids
            """, nativeQuery = true)
    void deleteTraces(@Param("ids") List<UUID> ids);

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
                root_service = COALESCE(root_service, :rootService),
                root_operation = COALESCE(root_operation, :rootOperation)
            WHERE trace_id = :traceId
            """, nativeQuery = true)
    void updateTraceSummary(@Param("traceId") UUID traceId, @Param("spanCount") int spanCount,
            @Param("hasError") boolean hasError, @Param("minStart") long minStart,
            @Param("maxEnd") long maxEnd, @Param("rootService") String rootService,
            @Param("rootOperation") String rootOperation);

    /**
     * Returns the page of traces inside the rolling window, newest first.
     */
    @Query(value = """
            SELECT trace_id, root_service, root_operation, span_count, start_time, end_time, has_error
            FROM traces
            WHERE start_time >= :cutoff
            ORDER BY start_time DESC, trace_id
            LIMIT :limit OFFSET :offset
            """, nativeQuery = true)
    List<TraceModel> findTracesInWindow(@Param("cutoff") long cutoff, @Param("limit") int limit,
            @Param("offset") int offset);

    /**
     * Total number of traces in the window
     */
    @Query(value = """
            SELECT count(*) FROM traces
            WHERE start_time >= :cutoff
            """, nativeQuery = true)
    int countTracesInWindow(@Param("cutoff") long cutoff);

    /**
     * Returns a page of ALL traces (no rolling window filter), newest first.
     */
    @Query(value = """
            SELECT trace_id, root_service, root_operation, span_count, start_time, end_time, has_error
            FROM traces
            ORDER BY start_time DESC, trace_id
            LIMIT :limit OFFSET :offset
            """, nativeQuery = true)
    List<TraceModel> findAllTraces(@Param("limit") int limit, @Param("offset") int offset);

    /**
     * Total number of ALL traces (no rolling window filter).
     */
    @Query(value = """
            SELECT count(*) FROM traces
            """, nativeQuery = true)
    int countAllTraces();
}
