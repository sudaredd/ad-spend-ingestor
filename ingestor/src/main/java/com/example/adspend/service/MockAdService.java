package com.example.adspend.service;

import com.example.adspend.model.AdTick;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

@Service
@ConditionalOnProperty(name = "app.mock.enabled", havingValue = "true")
public class MockAdService implements AdService {

  private static final Logger logger = LoggerFactory.getLogger(MockAdService.class);
  private final Random random = new Random();

  // Simulate a few fixed clients
  private static final String[] CLIENT_IDS = {"client-1", "client-2", "client-3"};

  @Override
  public List<AdTick> fetchAdTicks() {
    logger.info("Mocking AdTick generation...");
    List<AdTick> ticks = new ArrayList<>();

    for (String existingClientId : CLIENT_IDS) { // Renamed loop variable to avoid conflict
      // Generate random spend and impressions
      String clientId = "client_" + random.nextInt(10); // Generate a new random client ID
      long spend = random.nextInt(10000000);
      long impressions = random.nextInt(1000);
      String url = "https://example.com/landing/" + clientId;
      ticks.add(new AdTick(clientId, spend, impressions, url));
    }

    return ticks;
  }
}
