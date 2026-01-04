package com.example.adspend.service;

import com.example.adspend.model.AdTick;
import java.util.List;

public interface AdService {
  /**
   * Polls ad data.
   *
   * @return List of AdTicks retrieved from the source.
   */
  List<AdTick> fetchAdTicks();
}
