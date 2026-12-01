package com.complex.tracer.repository;

import org.springframework.data.jpa.repository.JpaRepository;

import com.complex.tracer.models.SpanModel;

public interface SpanRepository extends JpaRepository<SpanModel, SpanModel.SpanKey>, SpanIngestionRepository {

}
