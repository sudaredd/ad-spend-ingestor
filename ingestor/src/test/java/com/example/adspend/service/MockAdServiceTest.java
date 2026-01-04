package com.example.adspend.service;

import static org.junit.jupiter.api.Assertions.*;

import com.example.adspend.model.AdTick;
import java.util.List;
import org.junit.jupiter.api.Test;

class MockAdServiceTest {

  @Test
  void testMockDataGeneration() {
    MockAdService service = new MockAdService();
    List<AdTick> ticks = service.fetchAdTicks();

    assertNotNull(ticks);
    assertEquals(3, ticks.size(), "Should generate 3 mock ticks");

    for (AdTick tick : ticks) {
      assertNotNull(tick.clientId());
      assertTrue(tick.spendMicros() >= 1_000_000);
      assertTrue(tick.spendMicros() <= 10_000_000);
    }
  }
}
