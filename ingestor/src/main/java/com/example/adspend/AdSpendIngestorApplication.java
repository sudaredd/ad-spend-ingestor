package com.example.adspend;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class AdSpendIngestorApplication {

  public static void main(String[] args) {
    SpringApplication.run(AdSpendIngestorApplication.class, args);
  }
}
