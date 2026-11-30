package com.complex.tracer.models;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.IdClass;
import jakarta.persistence.Table;

@Entity
@Table(name = "spans")
@IdClass(SpanModel.SpanKey.class)
public class SpanModel {

    
    
    @Id
    @Column(name = "trace_id", nullable = false)
    private UUID traceId;
    
    @Id
    @Column(name = "span_id", nullable = false)
    private UUID spanId;
    
    @Column(name = "parent_span_id")
    private UUID parentSpanId;
    
    @Column(nullable = false)
    private String service;
    
    @Column(nullable = false)
    private String operation;
    
    @Column(name = "start_time", nullable = false)
    private long startTime;
    
    @Column(name = "end_time", nullable = false)
    private long endTime;
    
    @Column(nullable = false)
    private String status;
    //     CREATE TABLE IF NOT EXISTS spans (
    //     trace_id UUID NOT NULL REFERENCES traces(trace_id) ON DELETE CASCADE,
    //     span_id UUID NOT NULL,
    //     parent_span_id UUID,
    //     service TEXT NOT NULL,
    //     operation TEXT NOT NULL,
    //     start_time BIGINT NOT NULL,
    //     end_time BIGINT NOT NULL,
    //     status TEXT NOT NULL CHECK (status IN ('ok', 'error')),
    //     tags JSONB NOT NULL DEFAULT '{}',
    //     PRIMARY KEY (trace_id, span_id)
    // );

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(nullable = false, columnDefinition = "jsonb")
    private Map<String, String> tags = new HashMap<>();

    public SpanModel() {
    }

    public SpanModel(UUID traceId, UUID spanId, UUID parentSpanId, String service, String operation,
            long startTime, long endTime, String status, Map<String, String> tags) {
        this.traceId = traceId;
        this.spanId = spanId;
        this.parentSpanId = parentSpanId;
        this.service = service;
        this.operation = operation;
        this.startTime = startTime;
        this.endTime = endTime;
        this.status = status;
        setTags(tags);
    }

    public UUID getTraceId() {
        return traceId;
    }

    public void setTraceId(UUID traceId) {
        this.traceId = traceId;
    }

    public UUID getSpanId() {
        return spanId;
    }

    public void setSpanId(UUID spanId) {
        this.spanId = spanId;
    }

    public UUID getParentSpanId() {
        return parentSpanId;
    }

    public void setParentSpanId(UUID parentSpanId) {
        this.parentSpanId = parentSpanId;
    }

    public String getService() {
        return service;
    }

    public void setService(String service) {
        this.service = service;
    }

    public String getOperation() {
        return operation;
    }

    public void setOperation(String operation) {
        this.operation = operation;
    }

    public long getStartTime() {
        return startTime;
    }

    public void setStartTime(long startTime) {
        this.startTime = startTime;
    }

    public long getEndTime() {
        return endTime;
    }

    public void setEndTime(long endTime) {
        this.endTime = endTime;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    public Map<String, String> getTags() {
        return tags;
    }

    public void setTags(Map<String, String> tags) {
        this.tags = tags == null ? new HashMap<>() : new HashMap<>(tags);
    }

    public static class SpanKey implements Serializable {
        private UUID traceId;
        private UUID spanId;

        public SpanKey() {
        }

        public SpanKey(UUID traceId, UUID spanId) {
            this.traceId = traceId;
            this.spanId = spanId;
        }

        public UUID getTraceId() {
            return traceId;
        }

        public void setTraceId(UUID traceId) {
            this.traceId = traceId;
        }

        public UUID getSpanId() {
            return spanId;
        }

        public void setSpanId(UUID spanId) {
            this.spanId = spanId;
        }

        @Override
        public boolean equals(Object other) {
            if (this == other) {
                return true;
            }
            if (!(other instanceof SpanKey spanKey)) {
                return false;
            }
            return Objects.equals(traceId, spanKey.traceId)
                    && Objects.equals(spanId, spanKey.spanId);
        }

        @Override
        public int hashCode() {
            return Objects.hash(traceId, spanId);
        }
    }
}
