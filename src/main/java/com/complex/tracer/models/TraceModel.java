package com.complex.tracer.models;

import java.util.UUID;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "traces")
public class TraceModel {

    @Id
    @Column(name = "trace_id")
    private UUID traceId;

    @Column(name = "start_time", nullable = false)
    private long startTime;

    @Column(name = "end_time", nullable = false)
    private long endTime;

    @Column(name = "root_service")
    private String rootService;

    @Column(name = "root_operation")
    private String rootOperation;

    @Column(name = "span_count", nullable = false)
    private int spanCount;

    @Column(name = "has_error", nullable = false)
    private boolean hasError;

    public TraceModel() {
    }

    public TraceModel(UUID traceId, long startTime, long endTime, String rootService,
            String rootOperation, int spanCount, boolean hasError) {
        this.traceId = traceId;
        this.startTime = startTime;
        this.endTime = endTime;
        this.rootService = rootService;
        this.rootOperation = rootOperation;
        this.spanCount = spanCount;
        this.hasError = hasError;
    }

    public UUID getTraceId() {
        return traceId;
    }

    public void setTraceId(UUID traceId) {
        this.traceId = traceId;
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

    public String getRootService() {
        return rootService;
    }

    public void setRootService(String rootService) {
        this.rootService = rootService;
    }

    public String getRootOperation() {
        return rootOperation;
    }

    public void setRootOperation(String rootOperation) {
        this.rootOperation = rootOperation;
    }

    public int getSpanCount() {
        return spanCount;
    }

    public void setSpanCount(int spanCount) {
        this.spanCount = spanCount;
    }

    public boolean isHasError() {
        return hasError;
    }

    public void setHasError(boolean hasError) {
        this.hasError = hasError;
    }
}
