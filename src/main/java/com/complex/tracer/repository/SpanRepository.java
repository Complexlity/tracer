package com.complex.tracer.repository;

import java.util.List;
import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import com.complex.tracer.models.SpanModel;

public interface SpanRepository extends JpaRepository<SpanModel, SpanModel.SpanKey>, SpanIngestionRepository {

    /**
     * Used for order. I can also do 
     * List<SpanModel> findByTraceIdOrderByStartTimeAscSpanIdAsc(UUID traceId);
    which is supported by JPA. 
    findByTraceId alone will work but the order will not be predictable
     */
    @Query("SELECT s FROM SpanModel s WHERE s.traceId = :traceId ORDER BY s.startTime ASC, s.spanId ASC")
    List<SpanModel> findByTraceId(@Param("traceId") UUID traceId);
    

}
