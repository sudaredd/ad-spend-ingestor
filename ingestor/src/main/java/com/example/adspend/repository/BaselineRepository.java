package com.example.adspend.repository;

import com.example.adspend.model.BaselineEntity;
import org.springframework.data.cassandra.repository.CassandraRepository;
import org.springframework.data.cassandra.repository.Query;
import org.springframework.stereotype.Repository;

@Repository
public interface BaselineRepository extends CassandraRepository<BaselineEntity, String> {

  @Query("INSERT INTO baseline (client_id, avg_cpc) VALUES (?0, ?1) USING TTL 2592000")
  void saveWithTTL(String clientId, double avgCpc);
}
