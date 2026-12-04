package com.complex.tracer.repository;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;

import com.complex.tracer.models.SpanModel;

import tools.jackson.databind.ObjectMapper;

public class SpanIngestionRepositoryImpl implements SpanIngestionRepository {

    private static final int INSERT_CHUNK_SIZE = 1_000;

    private static final String UPDATE_TRACE_SUMMARY_SQL = """
            UPDATE traces SET
                span_count = span_count + ?,
                has_error = has_error OR ?,
                start_time = LEAST(start_time, ?),
                end_time = GREATEST(end_time, ?),
                root_service = COALESCE(root_service, ?)
            WHERE trace_id = ?
            """;

    private final JdbcTemplate jdbcTemplate;
    private final TraceRepository traceRepository;
    private final ObjectMapper objectMapper;

    public SpanIngestionRepositoryImpl(JdbcTemplate jdbcTemplate, TraceRepository traceRepository,
            ObjectMapper objectMapper) {
        this.jdbcTemplate = jdbcTemplate;
        this.traceRepository = traceRepository;
        this.objectMapper = objectMapper;
    }

    @Override
    @Transactional
    public void clearIngestedData() {
        traceRepository.truncateTraces();
    }

    @Override
    @Transactional
    public void ingestSpans(List<SpanModel> spans) {
        if (spans.isEmpty()) {
            return;
        }

        // creates a map {traceId -> [...spans]}
        Map<UUID, List<SpanModel>> spansByTrace = new TreeMap<>();
        for (SpanModel span : spans) {
            spansByTrace.computeIfAbsent(span.getTraceId(), ignored -> new ArrayList<>()).add(span);
        }

        List<Object[]> traceBatchArgs = new ArrayList<>(spansByTrace.size());
        for (Map.Entry<UUID, List<SpanModel>> entry : spansByTrace.entrySet()) {
            List<SpanModel> traceSpans = entry.getValue();
            long minStart = traceSpans.stream().mapToLong(SpanModel::getStartTime).min().orElseThrow();
            long maxEnd = traceSpans.stream().mapToLong(SpanModel::getEndTime).max().orElseThrow();
            traceBatchArgs.add(new Object[]{entry.getKey(), minStart, maxEnd});
        }
        // batch upsert traces rather than one by one
        batchUpsertTraces(traceBatchArgs);

        // chunked insert of spans via JdbcTemplate
        List<InsertedSpan> insertedSpans = new ArrayList<>();
        for (int start = 0; start < spans.size(); start += INSERT_CHUNK_SIZE) {
            int end = Math.min(start + INSERT_CHUNK_SIZE, spans.size());
            insertedSpans.addAll(insertSpanChunk(spans.subList(start, end)));
        }

        Map<UUID, List<InsertedSpan>> insertedByTrace = new TreeMap<>();
        for (InsertedSpan span : insertedSpans) {
            insertedByTrace.computeIfAbsent(span.traceId(), ignored -> new ArrayList<>()).add(span);
        }

        List<Object[]> summaryBatchArgs = new ArrayList<>(insertedByTrace.size());
        for (Map.Entry<UUID, List<InsertedSpan>> entry : insertedByTrace.entrySet()) {
            List<InsertedSpan> traceSpans = entry.getValue();
            int spanCount = traceSpans.size();
            boolean hasError = traceSpans.stream().anyMatch(span -> "error".equals(span.status()));
            long minStart = traceSpans.stream().mapToLong(InsertedSpan::startTime).min().orElseThrow();
            long maxEnd = traceSpans.stream().mapToLong(InsertedSpan::endTime).max().orElseThrow();
            String rootService = traceSpans.stream()
            .filter(span -> span.parentSpanId() == null)
            .map(InsertedSpan::service)
            .findFirst()
            .orElse(null);
            String rootOperation = traceSpans.stream()
            .filter(span -> span.parentSpanId() == null)
            .map(InsertedSpan::operation)
            .findFirst()
            .orElse(null);
            
            summaryBatchArgs.add(new Object[]{
                spanCount, hasError, minStart, maxEnd, rootService, rootOperation, entry.getKey()
            });
        }
        // batch update trace summary from the inserted spans 
        batchUpdateTraceSummary(summaryBatchArgs);
    }

    private void batchUpsertTraces(List<Object[]> batchArgs) {
        if (batchArgs.isEmpty()) {
            return;
        }
        jdbcTemplate.batchUpdate(
                """
                INSERT INTO traces (trace_id, start_time, end_time)
                VALUES (?, ?, ?)
                ON CONFLICT (trace_id)
                DO UPDATE SET start_time = EXCLUDED.start_time, end_time = EXCLUDED.end_time
                """,
                new BatchPreparedStatementSetter() {
                    @Override
                    public void setValues(PreparedStatement ps, int i) throws SQLException {
                        Object[] arg = batchArgs.get(i);
                        ps.setObject(1, arg[0]);
                        ps.setLong(2, (Long) arg[1]);
                        ps.setLong(3, (Long) arg[2]);
                    }

                    @Override
                    public int getBatchSize() {
                        return batchArgs.size();
                    }
                });
    }

    private void batchUpdateTraceSummary(List<Object[]> batchArgs) {
        if (batchArgs.isEmpty()) {
            return;
        }
        jdbcTemplate.batchUpdate(
                """
                UPDATE traces SET
                    span_count = ?,
                    has_error = has_error OR ?,
                    start_time = LEAST(start_time, ?),
                    end_time = GREATEST(end_time, ?),
                    root_service = COALESCE(root_service, ?),
                    root_operation = COALESCE(root_operation, ?)
                WHERE trace_id = ?
                """,
                new BatchPreparedStatementSetter() {
                    @Override
                    public void setValues(PreparedStatement ps, int i) throws SQLException {
                        Object[] arg = batchArgs.get(i);
                        ps.setInt(1, (Integer) arg[0]);
                        ps.setBoolean(2, (Boolean) arg[1]);
                        ps.setLong(3, (Long) arg[2]);
                        ps.setLong(4, (Long) arg[3]);
                        ps.setString(5, (String) arg[4]);
                        ps.setString(6, (String) arg[5]);
                        ps.setObject(7, arg[6]);
                    }

                    @Override
                    public int getBatchSize() {
                        return batchArgs.size();
                    }
                });
    }

    private List<InsertedSpan> insertSpanChunk(List<SpanModel> spans) {   
        String values = String.join(", ", Collections.nCopies(
                spans.size(),
                "(?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS jsonb))"));
        String sql = """
                INSERT INTO spans (
                    trace_id, span_id, parent_span_id, service, operation,
                    start_time, end_time, status, tags
                )
                VALUES %s
                ON CONFLICT (trace_id, span_id) DO NOTHING
                RETURNING trace_id, parent_span_id, service, operation, start_time, end_time, status
                """.formatted(values);

        //used to improve batching the save rather tahn one by one save which saveAll() or EntityManager.merge() does. 
        return jdbcTemplate.query(connection -> {
            PreparedStatement statement = connection.prepareStatement(sql);
            int index = 1;
            for (SpanModel span : spans) {
                statement.setObject(index++, span.getTraceId());
                statement.setObject(index++, span.getSpanId());
                statement.setObject(index++, span.getParentSpanId());
                statement.setString(index++, span.getService());
                statement.setString(index++, span.getOperation());
                statement.setLong(index++, span.getStartTime());
                statement.setLong(index++, span.getEndTime());
                statement.setString(index++, span.getStatus());
                statement.setString(index++, objectMapper.writeValueAsString(span.getTags()));
            }
            return statement;
        }, this::readInsertedSpans);
    }

    private List<InsertedSpan> readInsertedSpans(ResultSet resultSet) throws SQLException {
        List<InsertedSpan> spans = new ArrayList<>();
        while (resultSet.next()) {
            spans.add(new InsertedSpan(
                    resultSet.getObject("trace_id", UUID.class),
                    resultSet.getObject("parent_span_id", UUID.class),
                    resultSet.getString("service"),
                    resultSet.getString("operation"),
                    resultSet.getLong("start_time"),
                    resultSet.getLong("end_time"),
                    resultSet.getString("status")));
        }
        return spans;
    }

    private record InsertedSpan(
            UUID traceId,
            UUID parentSpanId,
            String service,
            String operation,
            long startTime,
            long endTime,
            String status) {
    }
}
