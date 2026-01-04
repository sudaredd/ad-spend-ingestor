package com.example.adspend.model;

/**
 * Represents a single tick of ad spend data for a client.
 *
 * @param clientId The unique identifier for the customer (used as Kafka Key).
 * @param spendMicros The ad spend in micros (1/1,000,000 of a unit).
 * @param impressions The number of impressions.
 */
public record AdTick(String clientId, long spendMicros, long impressions, String landingPageUrl) {}
