package com.speech.streaming;

import com.datastax.spark.connector.japi.CassandraJavaUtil;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import org.apache.spark.sql.*;
import org.apache.spark.sql.avro.functions;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.apache.spark.sql.types.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeoutException;

import static org.apache.spark.sql.functions.*;

/**
 * Spark Structured Streaming processor for Lambda Architecture
 * Speed Layer: Real-time processing to Cassandra
 * Batch Layer: Historical data to HDFS in Parquet format
 */
public class SpeechStreamingProcessor {
        private static final Logger logger = LoggerFactory.getLogger(SpeechStreamingProcessor.class);

        // Configuration
        private static final String KAFKA_BOOTSTRAP_SERVERS = "kafka:29092";
        private static final String SCHEMA_REGISTRY_URL = "http://schema-registry:8081";
        private static final String KAFKA_TOPIC = "speech-utterances";
        private static final String CASSANDRA_HOST = "cassandra";
        private static final String CASSANDRA_KEYSPACE = "speech_analytics";
        private static final String HDFS_PATH = "hdfs://namenode:9000/speech-data";
        private static final String CHECKPOINT_DIR = "hdfs://namenode:9000/checkpoints";

        public static void main(String[] args) throws Exception {
                String separator = new String(new char[80]).replace('\0', '=');
                logger.info(separator);
                logger.info("Speech Analytics - Spark Structured Streaming Processor");
                logger.info("Lambda Architecture - Speed + Batch Layers");
                logger.info(separator);

                // Create Spark Session
                SparkSession spark = SparkSession.builder()
                                .appName("Speech Analytics Streaming")
                                .config("spark.cassandra.connection.host", CASSANDRA_HOST)
                                .config("spark.cassandra.connection.port", "9042")
                                .config("spark.sql.streaming.checkpointLocation", CHECKPOINT_DIR)
                                .config("spark.sql.shuffle.partitions", "4")
                                .config("spark.streaming.stopGracefullyOnShutdown", "true")
                                .getOrCreate();

                spark.sparkContext().setLogLevel("WARN");

                try {
                        // Read from Kafka
                        Dataset<Row> kafkaStream = readFromKafka(spark);

                        // Deserialize Avro
                        Dataset<Row> speechData = deserializeAvro(kafkaStream, spark);

                        // Process Speed Layer (Cassandra)
                        StreamingQuery speedQuery = processSpeedLayer(speechData);

                        // Process Speed Layer Windowed Metrics
                        StreamingQuery metricsQuery = processWindowedMetrics(speechData);

                        // Process Batch Layer (HDFS)
                        StreamingQuery batchQuery = processBatchLayer(speechData);

                        logger.info("Streaming queries started successfully");
                        logger.info("Speed Layer: Writing to Cassandra (utterances + speech_metrics)");
                        logger.info("Batch Layer: Writing to HDFS (Parquet)");

                        // Wait for termination
                        speedQuery.awaitTermination();
                        metricsQuery.awaitTermination();
                        batchQuery.awaitTermination();

                } catch (Exception e) {
                        logger.error("Error in streaming application", e);
                        throw e;
                } finally {
                        spark.stop();
                }
        }

        /**
         * Read stream from Kafka
         */
        private static Dataset<Row> readFromKafka(SparkSession spark) {
                logger.info("Connecting to Kafka: {}", KAFKA_BOOTSTRAP_SERVERS);
                logger.info("Topic: {}", KAFKA_TOPIC);

                return spark
                                .readStream()
                                .format("kafka")
                                .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
                                .option("subscribe", KAFKA_TOPIC)
                                .option("startingOffsets", "earliest")
                                .option("failOnDataLoss", "false")
                                .load();
        }

        /**
         * Deserialize Avro from Kafka value
         */
        private static Dataset<Row> deserializeAvro(Dataset<Row> kafkaStream, SparkSession spark) {
                logger.info("Deserializing Avro messages from Schema Registry");

                // Get the actual Avro schema JSON from the generated class
                String avroSchemaJson = com.speech.model.avro.SpeechUtterance.SCHEMA$.toString();
                logger.info("Using Avro schema from SpeechUtterance class");

                // Extract value and deserialize
                // Note: Confluent wire format has 5-byte header (magic byte + schema ID)
                // We need to skip it using substring(value, 6, length(value)-5)
                Dataset<Row> deserialized = kafkaStream
                                .selectExpr("CAST(key AS STRING) as key",
                                                "substring(value, 6, length(value)-5) as avro_value")
                                .select(
                                                col("key"),
                                                functions.from_avro(col("avro_value"), avroSchemaJson).alias("data"))
                                .select("key", "data.*");

                // Add processing timestamp
                return deserialized.withColumn("processing_time", current_timestamp());
        }

        /**
         * Speed Layer: Write to Cassandra in real-time
         */
        private static StreamingQuery processSpeedLayer(Dataset<Row> speechData) throws TimeoutException {
                logger.info("Configuring Speed Layer: Cassandra writes");

                // Flatten the data for Cassandra
                Dataset<Row> flattenedData = speechData
                                .withColumn("mean_pitch", col("pitchStats.mean"))
                                .withColumn("pitch_std", col("pitchStats.std"))
                                .withColumn("audio_file", col("audioFilePath"))
                                .withColumnRenamed("utteranceId", "utterance_id")
                                .withColumnRenamed("durationSeconds", "duration_seconds")
                                .withColumnRenamed("numPhonemes", "num_phonemes")
                                .withColumnRenamed("speakingRate", "speaking_rate")
                                .withColumnRenamed("sustainabilityKeywords", "sustainability_keywords")
                                .withColumn("timestamp", to_timestamp(col("timestamp").divide(1000)))
                                .select(
                                                "utterance_id",
                                                "text",
                                                "speaker",
                                                "duration_seconds",
                                                "num_phonemes",
                                                "speaking_rate",
                                                "mean_pitch",
                                                "pitch_std",
                                                "timestamp",
                                                "audio_file",
                                                "sustainability_keywords");

                // Write to Cassandra
                return flattenedData
                                .writeStream()
                                .outputMode("append")
                                .foreachBatch((batchDF, batchId) -> {
                                        logger.info("Speed Layer: Processing batch {}", batchId);
                                        batchDF.write()
                                                        .format("org.apache.spark.sql.cassandra")
                                                        .option("keyspace", CASSANDRA_KEYSPACE)
                                                        .option("table", "utterances")
                                                        .mode(SaveMode.Append)
                                                        .save();
                                        logger.info("Speed Layer: Batch {} written to Cassandra", batchId);
                                })
                                .option("checkpointLocation", CHECKPOINT_DIR + "/speed-layer")
                                .trigger(Trigger.ProcessingTime("10 seconds"))
                                .start();
        }

        /**
         * Speed Layer: Compute windowed aggregations and write to speech_metrics
         */
        private static StreamingQuery processWindowedMetrics(Dataset<Row> speechData) throws TimeoutException {
                logger.info("Configuring Speed Layer: Windowed Metrics");

                // Add event time column (convert timestamp from milliseconds to timestamp)
                Dataset<Row> dataWithEventTime = speechData
                                .withColumn("event_time", to_timestamp(col("timestamp").divide(1000)));

                // Define window (5-minute tumbling window, 1-minute sliding)
                Dataset<Row> windowedMetrics = dataWithEventTime
                                .withWatermark("event_time", "10 minutes") // Handle late data
                                .groupBy(
                                                window(col("event_time"), "5 minutes", "1 minute"))
                                .agg(
                                                avg("durationSeconds").alias("avg_duration"),
                                                avg("speakingRate").alias("avg_speaking_rate"),
                                                avg("pitchStats.mean").alias("avg_pitch"),
                                                count("utteranceId").alias("total_utterances"))
                                .select(
                                                concat(lit("window_"),
                                                                date_format(col("window.start"), "yyyyMMdd_HHmmss"))
                                                                .alias("metric_id"),
                                                col("window.start").alias("window_start"),
                                                col("window.end").alias("window_end"),
                                                col("avg_duration"),
                                                col("avg_speaking_rate"),
                                                col("avg_pitch"),
                                                col("total_utterances").cast(DataTypes.IntegerType),
                                                current_timestamp().alias("timestamp"));

                // Write to Cassandra speech_metrics table
                return windowedMetrics
                                .writeStream()
                                .outputMode("update") // Use update mode for aggregations
                                .foreachBatch((batchDF, batchId) -> {
                                        logger.info("Speed Layer Metrics: Processing batch {}", batchId);
                                        batchDF.write()
                                                        .format("org.apache.spark.sql.cassandra")
                                                        .option("keyspace", CASSANDRA_KEYSPACE)
                                                        .option("table", "speech_metrics")
                                                        .mode(SaveMode.Append)
                                                        .save();
                                        logger.info("Speed Layer Metrics: Batch {} written to Cassandra", batchId);
                                })
                                .option("checkpointLocation", CHECKPOINT_DIR + "/speed-layer-metrics")
                                .trigger(Trigger.ProcessingTime("30 seconds"))
                                .start();
        }

        /**
         * Batch Layer: Write to HDFS in Parquet format
         */
        private static StreamingQuery processBatchLayer(Dataset<Row> speechData) throws TimeoutException {
                logger.info("Configuring Batch Layer: HDFS writes (Parquet)");

                // Write complete data to HDFS
                return speechData
                                .writeStream()
                                .outputMode("append")
                                .format("parquet")
                                .option("path", HDFS_PATH)
                                .option("checkpointLocation", CHECKPOINT_DIR + "/batch-layer")
                                .partitionBy("speaker") // Partition by speaker for efficient querying
                                .trigger(Trigger.ProcessingTime("30 seconds"))
                                .start();
        }
}
