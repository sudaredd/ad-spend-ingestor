package com.example.adspend.model;

import org.springframework.data.cassandra.core.mapping.Column;
import org.springframework.data.cassandra.core.mapping.PrimaryKey;
import org.springframework.data.cassandra.core.mapping.Table;

@Table("baseline")
public class BaselineEntity {

  @PrimaryKey("client_id")
  private String clientId;

  @Column("avg_cpc")
  private double avgCpc;

  public BaselineEntity() {}

  public BaselineEntity(String clientId, double avgCpc) {
    this.clientId = clientId;
    this.avgCpc = avgCpc;
  }

  public String getClientId() {
    return clientId;
  }

  public void setClientId(String clientId) {
    this.clientId = clientId;
  }

  public double getAvgCpc() {
    return avgCpc;
  }

  public void setAvgCpc(double avgCpc) {
    this.avgCpc = avgCpc;
  }
}
