package com.example.adspend.scheduler;

import com.example.adspend.model.AdTick;
import com.example.adspend.service.AdService;
import com.example.adspend.service.BaselineService;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class IngestionScheduler {

  private static final Logger logger = LoggerFactory.getLogger(IngestionScheduler.class);

  private final AdService adService;
  private final KafkaTemplate<String, Object> kafkaTemplate;
  private final BaselineService baselineService;

  @Value("${app.kafka.topic}")
  private String topic;

  public IngestionScheduler(
      AdService adService,
      KafkaTemplate<String, Object> kafkaTemplate,
      BaselineService baselineService) {
    this.adService = adService;
    this.kafkaTemplate = kafkaTemplate;
    this.baselineService = baselineService;
  }

  @Scheduled(fixedRateString = "${app.scheduler.rate}")
  public void ingestAdTicks() {
    logger.info("Starting scheduled ingestion of AdTicks...");
    try {
      List<AdTick> ticks = adService.fetchAdTicks();

      if (ticks.isEmpty()) {
        logger.info("No AdTicks fetched.");
        return;
      }

      for (AdTick tick : ticks) {
        String key = tick.clientId(); // Assuming clientId() is the method to get the client ID

        // Dual-Write: Update Baseline (Cassandra) first
        try {
          baselineService.updateBaseline(tick);
        } catch (Exception e) {
          logger.error(
              "Failed to update baseline for client {}. Proceeding to Kafka publish.", key, e);
        }

        // Then Publish to Kafka
        logger.info("Publishing AdTick to Kafka topic: {}, key: {}", topic, key);
        kafkaTemplate.send(topic, key, tick);
      }
    } catch (Exception e) {
      logger.error("Error during ingestion cycle", e);
    }
  }
}
