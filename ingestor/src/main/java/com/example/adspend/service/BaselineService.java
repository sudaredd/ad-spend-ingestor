package com.example.adspend.service;

import com.example.adspend.model.AdTick;
import com.example.adspend.repository.BaselineRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class BaselineService {

  private static final Logger logger = LoggerFactory.getLogger(BaselineService.class);

  private final BaselineRepository baselineRepository;

  public BaselineService(BaselineRepository baselineRepository) {
    this.baselineRepository = baselineRepository;
  }

  public void updateBaseline(AdTick tick) {
    String clientId = tick.clientId();
    long spendMicros = tick.spendMicros();

    // Convert micros to dollars (or simple double representation)
    double spend = spendMicros / 1_000_000.0;

    baselineRepository.saveWithTTL(clientId, spend);
    logger.debug("Updated baseline for client {} with spend {} (TTL 30 days)", clientId, spend);
  }
}
