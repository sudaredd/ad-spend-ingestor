package com.example.watchman;

import java.util.concurrent.TimeoutException;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.OutputMode;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.StreamingQueryException;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import static org.apache.spark.sql.functions.*;

public class WatchmanApp {

    public static void main(String[] args) throws TimeoutException, StreamingQueryException {
        // 1. Initialize Spark Session
        SparkSession spark = SparkSession.builder()
                .appName("AdSpendWatchman")
                .master("local[*]") // Run locally for dev
                .config("spark.cassandra.connection.host", "localhost")
                .config("spark.cassandra.connection.port", "9042")
                .getOrCreate();

        spark.sparkContext().setLogLevel("WARN");

        // 2. Define Schema for raw-ad-metrics
        StructType adTickSchema = new StructType()
                .add("clientId", DataTypes.StringType)
                .add("spendMicros", DataTypes.LongType)
                .add("impressions", DataTypes.LongType)
                .add("landingPageUrl", DataTypes.StringType);

        // 3. Read Stream from Kafka
        Dataset<Row> rawStream = spark.readStream()
                .format("kafka")
                .option("kafka.bootstrap.servers", "localhost:9092")
                .option("subscribe", "raw-ad-metrics")
                .option("startingOffsets", "latest")
                .load();

        // 4. Parse JSON
        Dataset<Row> adTicks = rawStream
                .select(from_json(col("value").cast("string"), adTickSchema).as("data"))
                .select("data.*")
                .withColumn("current_cpc",
                        when(col("impressions").gt(0),
                                col("spendMicros").divide(1000000.0).divide(col("impressions")))
                                .otherwise(0.0));

        // 5. Read Baseline from Cassandra (Batch Lookup per Micro-batch would be ideal,
        // but for simplicity in structured streaming without a complex custom source,
        // we can load it as a static DF or use mapped join.
        // Standard Stream-Static join is supported.)
        Dataset<Row> baselineDf = spark.read()
                .format("org.apache.spark.sql.cassandra")
                .option("keyspace", "ad_guardrail")
                .option("table", "baseline")
                .load()
                .withColumnRenamed("client_id", "b_client_id")
                .withColumnRenamed("avg_cpc", "baseline_avg_cpc");

        // 6. Join Stream with Static Baseline
        Dataset<Row> joinedStream = adTicks.join(
                baselineDf,
                adTicks.col("clientId").equalTo(baselineDf.col("b_client_id")),
                "inner" // Only monitor known clients
        );

        // 7. Detect Anomalies and Prepare Output
        Dataset<Row> anomalies = joinedStream
                .filter(col("current_cpc").gt(col("baseline_avg_cpc").multiply(1.5)))
                .select(
                        col("clientId"),
                        col("current_cpc"),
                        col("baseline_avg_cpc"),
                        lit("High CPC Detected").as("alert_reason"),
                        col("landingPageUrl").as("url"));

        // 8. Prepare Output for Kafka (Needs 'key' and 'value')
        Dataset<Row> kafkaOutput = anomalies.select(
                col("clientId").as("key"),
                to_json(struct(col("clientId"), col("current_cpc"), col("baseline_avg_cpc"), col("alert_reason"),
                        col("url")))
                        .as("value"));

        // 9. Write Stream to Kafka
        StreamingQuery query = kafkaOutput.writeStream()
                .format("kafka")
                .option("kafka.bootstrap.servers", "localhost:9092")
                .option("topic", "anomaly-alerts")
                .option("checkpointLocation", "/tmp/watchman/checkpoints")
                .outputMode(OutputMode.Append())
                .start();

        query.awaitTermination();
    }
}
