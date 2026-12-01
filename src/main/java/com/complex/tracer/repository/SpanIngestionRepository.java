package com.complex.tracer.repository;

import java.util.List;

import com.complex.tracer.models.SpanModel;

import org.springframework.transaction.annotation.Transactional;

public interface SpanIngestionRepository {
    @Transactional
    void ingestSpans(List<SpanModel> spans);

    @Transactional
    void clearIngestedData();
}
