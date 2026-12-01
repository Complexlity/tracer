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

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;

import com.complex.tracer.models.SpanModel;

import tools.jackson.databind.ObjectMapper;

public class SpanIngestionRepositoryImpl implements SpanIngestionRepository {

    private static final int INSERT_CHUNK_SIZE = 1_000;

    private static final String UPSERT_TRACE_SQL = """
            INSERT INTO traces (trace_id, start_time, end_time)
            VALUES (?, ?, ?)
            ON CONFLICT (trace_id)
            DO UPDATE SET trace_id = EXCLUDED.trace_id
            """;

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
    private final ObjectMapper objectMapper;

    public SpanIngestionRepositoryImpl(JdbcTemplate jdbcTemplate, ObjectMapper objectMapper) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
    }

    @Override
    @Transactional
    public void clearIngestedData() {
        jdbcTemplate.execute("TRUNCATE TABLE traces CASCADE");
    }

    @Override
    @Transactional
    public void ingestSpans(List<SpanModel> spans) {
        if (spans.isEmpty()) {
            return;
        }

        // creates a map {tracedId -> [...spans]}
        Map<UUID, List<SpanModel>> spansByTrace = new TreeMap<>();
        for (SpanModel span : spans) {
            spansByTrace.computeIfAbsent(span.getTraceId(), ignored -> new ArrayList<>()).add(span);
        }

        //get the min start and max end from all the spans 
        for (Map.Entry<UUID, List<SpanModel>> entry : spansByTrace.entrySet()) {
            long minStart = entry.getValue().stream().mapToLong(SpanModel::getStartTime).min().orElseThrow();
            long maxEnd = entry.getValue().stream().mapToLong(SpanModel::getEndTime).max().orElseThrow();
            jdbcTemplate.update(UPSERT_TRACE_SQL, entry.getKey(), minStart, maxEnd);
        }

        List<InsertedSpan> insertedSpans = new ArrayList<>();
        // Chunk the insertion of the spans. We insert by spans not by traceId. We could insert by traceid too like.
        //loop trhough spansByTrace and chunk then insert that way. That also works
        for (int start = 0; start < spans.size(); start += INSERT_CHUNK_SIZE) {
            int end = Math.min(start + INSERT_CHUNK_SIZE, spans.size());
            insertedSpans.addAll(insertSpanChunk(spans.subList(start, end)));
        }

        Map<UUID, List<InsertedSpan>> insertedByTrace = new TreeMap<>();
        //Get the insertted by traceId. Different from the first time because this is for only the list of inserted.
        for (InsertedSpan span : insertedSpans) {
            insertedByTrace.computeIfAbsent(span.traceId(), ignored -> new ArrayList<>()).add(span);
        }

        //from the inserted map by traceId `{tracedId: [...inserttedspans]}`, get more info needed for the traceId.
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

            //update the table with the full traceId info
            jdbcTemplate.update(
                    UPDATE_TRACE_SUMMARY_SQL,
                    spanCount,
                    hasError,
                    minStart,
                    maxEnd,
                    rootService,
                    entry.getKey());
        }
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
                RETURNING trace_id, parent_span_id, service, start_time, end_time, status
                """.formatted(values);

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
            long startTime,
            long endTime,
            String status) {
    }
}
