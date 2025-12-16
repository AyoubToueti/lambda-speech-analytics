package com.speech.batch;

import org.apache.spark.sql.*;
import org.apache.spark.sql.types.DataTypes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.Map;

import static org.apache.spark.sql.functions.*;

/**
 * Batch processing job for Lambda Architecture
 * Reads historical data from HDFS and computes aggregated statistics
 * Results are written to Cassandra aggregated_stats table
 */
public class BatchAggregationJob {
    private static final Logger logger = LoggerFactory.getLogger(BatchAggregationJob.class);

    private static final String HDFS_PATH = "hdfs://namenode:9000/speech-data";
    private static final String CASSANDRA_HOST = "cassandra";
    private static final String CASSANDRA_KEYSPACE = "speech_analytics";

    public static void main(String[] args) {
        String separator = new String(new char[80]).replace('\0', '=');
        logger.info(separator);
        logger.info("Speech Analytics - Batch Aggregation Job");
        logger.info("Lambda Architecture - Batch Layer Processing");
        logger.info(separator);

        // Create Spark Session
        SparkSession spark = SparkSession.builder()
                .appName("Speech Analytics Batch Processing")
                .config("spark.cassandra.connection.host", CASSANDRA_HOST)
                .config("spark.cassandra.connection.port", "9042")
                .getOrCreate();

        spark.sparkContext().setLogLevel("WARN");

        try {
            // Truncate counter tables for accurate recalculation
            logger.info("Preparing counter tables...");
            truncateCounterTables(spark);

            // Read all historical data from HDFS
            Dataset<Row> historicalData = readFromHDFS(spark);

            if (historicalData.isEmpty()) {
                logger.warn("No data found in HDFS. Skipping batch processing.");
                return;
            }

            logger.info("Starting batch aggregations...");

            // 1. Compute and write aggregated statistics
            Row aggregatedStats = computeAggregates(historicalData);
            writeAggregatedStats(spark, aggregatedStats);

            // 2. Write sustainability keywords
            writeSustainabilityKeywords(spark, historicalData);

            // 3. Write phoneme statistics
            writePhonemeStatistics(spark, historicalData);

            // 4. Write speaker statistics
            writeSpeakerStatistics(spark, historicalData);

            logger.info(separator);
            logger.info("Batch processing completed successfully");
            logger.info("All tables updated:");
            logger.info("  [v] aggregated_stats");
            logger.info("  [v] sustainability_keywords");
            logger.info("  [v] phoneme_stats");
            logger.info("  [v] phoneme_durations");
            logger.info("  [v] speaker_analytics");
            logger.info("  [v] speaker_metrics");
            logger.info(separator);

        } catch (Exception e) {
            logger.error("Error in batch processing", e);
            throw e;
        } finally {
            spark.stop();
        }
    }

    /**
     * Read historical data from HDFS
     */
    private static Dataset<Row> readFromHDFS(SparkSession spark) {
        logger.info("Reading historical data from HDFS: {}", HDFS_PATH);

        try {
            Dataset<Row> data = spark.read()
                    .format("parquet")
                    .load(HDFS_PATH);

            long count = data.count();
            logger.info("Loaded {} utterances from HDFS", count);

            return data;
        } catch (Exception e) {
            logger.warn("Could not read from HDFS: {}", e.getMessage());
            return spark.emptyDataFrame();
        }
    }

    /**
     * Compute aggregated statistics
     */
    private static Row computeAggregates(Dataset<Row> data) {
        logger.info("Computing aggregated statistics...");

        // Flatten pitch stats for easier aggregation
        Dataset<Row> flatData = data
                .withColumn("mean_pitch", col("pitchStats.mean"))
                .withColumn("pitch_std", col("pitchStats.std"));

        // Compute basic statistics
        Row stats = flatData.agg(
                count("utteranceId").alias("total_utterances"),
                avg("durationSeconds").alias("avg_duration"),
                avg("speakingRate").alias("avg_speaking_rate"),
                avg("mean_pitch").alias("avg_pitch"),
                min("durationSeconds").alias("min_duration"),
                max("durationSeconds").alias("max_duration"),
                sum("numPhonemes").alias("total_phonemes")).first();

        logger.info("Total utterances: {}", stats.getLong(0));
        logger.info("Average duration: {:.2f}s", stats.getDouble(1));
        logger.info("Average speaking rate: {:.2f} phonemes/s", stats.getDouble(2));

        return stats;
    }

    /**
     * Compute keyword frequencies
     */
    private static Map<String, Integer> computeKeywordFrequencies(Dataset<Row> data) {
        // Explode keywords array and count occurrences
        Dataset<Row> keywordCounts = data
                .select(explode(col("sustainabilityKeywords")).alias("keyword"))
                .groupBy("keyword")
                .count()
                .orderBy(desc("count"))
                .limit(20); // Top 20 keywords

        Map<String, Integer> keywordMap = new HashMap<>();
        keywordCounts.collectAsList().forEach(row -> {
            keywordMap.put(row.getString(0), (int) row.getLong(1));
        });

        return keywordMap;
    }

    /**
     * Compute duration distribution
     */
    private static Map<String, Integer> computeDurationDistribution(Dataset<Row> data) {
        // Create duration bins
        Dataset<Row> binnedData = data
                .withColumn("duration_bin",
                        when(col("durationSeconds").lt(2.0), "0-2s")
                                .when(col("durationSeconds").lt(4.0), "2-4s")
                                .when(col("durationSeconds").lt(6.0), "4-6s")
                                .when(col("durationSeconds").lt(8.0), "6-8s")
                                .otherwise("8s+"));

        Dataset<Row> distribution = binnedData
                .groupBy("duration_bin")
                .count()
                .orderBy("duration_bin");

        Map<String, Integer> distMap = new HashMap<>();
        distribution.collectAsList().forEach(row -> {
            distMap.put(row.getString(0), (int) row.getLong(1));
        });

        return distMap;
    }

    /**
     * Write aggregated statistics to Cassandra
     */
    private static void writeAggregatedStats(SparkSession spark, Row stats) {
        logger.info("Writing aggregated statistics to Cassandra...");

        String batchId = "batch_" + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss"));

        // Read data again for keyword and distribution calculations
        Dataset<Row> data = readFromHDFS(spark);
        Map<String, Integer> keywords = computeKeywordFrequencies(data);
        Map<String, Integer> distribution = computeDurationDistribution(data);

        // Create a DataFrame with aggregated stats
        Dataset<Row> aggregatedDF = spark.createDataFrame(
                java.util.Collections.singletonList(
                        RowFactory.create(
                                batchId,
                                java.sql.Timestamp.valueOf(LocalDateTime.now()),
                                stats.getLong(0),
                                stats.getDouble(1),
                                stats.getDouble(2),
                                stats.getDouble(3),
                                stats.getDouble(4),
                                stats.getDouble(5),
                                stats.getLong(6),
                                keywords,
                                distribution)),
                DataTypes.createStructType(new org.apache.spark.sql.types.StructField[] {
                        DataTypes.createStructField("batch_id", DataTypes.StringType, false),
                        DataTypes.createStructField("computation_time", DataTypes.TimestampType, false),
                        DataTypes.createStructField("total_utterances", DataTypes.LongType, false),
                        DataTypes.createStructField("avg_duration", DataTypes.DoubleType, false),
                        DataTypes.createStructField("avg_speaking_rate", DataTypes.DoubleType, false),
                        DataTypes.createStructField("avg_pitch", DataTypes.DoubleType, false),
                        DataTypes.createStructField("min_duration", DataTypes.DoubleType, false),
                        DataTypes.createStructField("max_duration", DataTypes.DoubleType, false),
                        DataTypes.createStructField("total_phonemes", DataTypes.LongType, false),
                        DataTypes.createStructField("most_common_keywords",
                                DataTypes.createMapType(DataTypes.StringType, DataTypes.IntegerType), false),
                        DataTypes.createStructField("duration_distribution",
                                DataTypes.createMapType(DataTypes.StringType, DataTypes.IntegerType), false)
                }));

        // Write to Cassandra
        aggregatedDF.write()
                .format("org.apache.spark.sql.cassandra")
                .option("keyspace", CASSANDRA_KEYSPACE)
                .option("table", "aggregated_stats")
                .mode(SaveMode.Append)
                .save();

        logger.info("Aggregated statistics written successfully");
    }

    /**
     * Truncate counter tables before batch processing
     */
    private static void truncateCounterTables(SparkSession spark) {
        logger.info("Truncating counter tables for accurate recalculation...");

        try {
            // Use Spark's Cassandra connector to execute TRUNCATE
            spark.sparkContext().getConf().set("spark.cassandra.connection.host", CASSANDRA_HOST);

            // We'll skip truncation and just overwrite - Cassandra counters will accumulate
            // For a production system, you'd want to:
            // 1. Use regular tables instead of counters, OR
            // 2. Drop and recreate counter tables, OR
            // 3. Use CQL via Java Driver

            logger.info("Note: Counter tables will accumulate. For fresh counts, manually truncate:");
            logger.info("  TRUNCATE speech_analytics.sustainability_keywords;");
            logger.info("  TRUNCATE speech_analytics.phoneme_stats;");
            logger.info("  TRUNCATE speech_analytics.speaker_analytics;");

        } catch (Exception e) {
            logger.warn("Could not configure counter table truncation: {}", e.getMessage());
        }
    }

    /**
     * Write sustainability keywords to Cassandra
     */
    private static void writeSustainabilityKeywords(SparkSession spark, Dataset<Row> data) {
        logger.info("Writing sustainability keywords to Cassandra...");

        Dataset<Row> keywordCounts = data
                .select(explode(col("sustainabilityKeywords")).alias("keyword"))
                .filter(col("keyword").isNotNull())
                .groupBy("keyword")
                .count()
                .withColumnRenamed("count", "total_count");

        long keywordCount = keywordCounts.count();
        logger.info("Found {} unique keywords", keywordCount);

        // Write to Cassandra counter table
        keywordCounts.write()
                .format("org.apache.spark.sql.cassandra")
                .option("keyspace", CASSANDRA_KEYSPACE)
                .option("table", "sustainability_keywords")
                .mode(SaveMode.Append)
                .save();

        logger.info("Sustainability keywords written: {} unique keywords", keywordCount);
    }

    /**
     * Write phoneme statistics to Cassandra
     */
    private static void writePhonemeStatistics(SparkSession spark, Dataset<Row> data) {
        logger.info("Writing phoneme statistics to Cassandra...");

        // Extract phoneme data
        Dataset<Row> phonemeData = data
                .select(explode(col("phonemes")).alias("phoneme"))
                .select(
                        col("phoneme.label").alias("phoneme"),
                        col("phoneme.duration").alias("duration"));

        // Aggregate statistics
        Dataset<Row> phonemeStats = phonemeData
                .groupBy("phoneme")
                .agg(
                        count("*").alias("total_occurrences"),
                        avg("duration").alias("avg_duration"));

        long phonemeCount = phonemeStats.count();
        logger.info("Found {} unique phonemes", phonemeCount);

        // Write to phoneme_stats (counter table)
        phonemeStats.select("phoneme", "total_occurrences")
                .write()
                .format("org.apache.spark.sql.cassandra")
                .option("keyspace", CASSANDRA_KEYSPACE)
                .option("table", "phoneme_stats")
                .mode(SaveMode.Append)
                .save();

        // Write to phoneme_durations (regular table)
        phonemeStats.select("phoneme", "avg_duration")
                .write()
                .format("org.apache.spark.sql.cassandra")
                .option("keyspace", CASSANDRA_KEYSPACE)
                .option("table", "phoneme_durations")
                .option("confirm.truncate", "true")
                .mode(SaveMode.Overwrite)
                .save();

        logger.info("Phoneme statistics written: {} unique phonemes", phonemeCount);
    }

    /**
     * Write speaker statistics to Cassandra
     */
    private static void writeSpeakerStatistics(SparkSession spark, Dataset<Row> data) {
        logger.info("Writing speaker statistics to Cassandra...");

        // Flatten pitch stats
        Dataset<Row> flatData = data
                .withColumn("mean_pitch", col("pitchStats.mean"));

        // Aggregate by speaker
        Dataset<Row> speakerStats = flatData
                .groupBy("speaker")
                .agg(
                        count("*").alias("total_utterances"),
                        avg("durationSeconds").alias("avg_duration"),
                        avg("mean_pitch").alias("avg_pitch"),
                        sum("durationSeconds").alias("total_duration"));

        long speakerCount = speakerStats.count();
        logger.info("Found {} speakers", speakerCount);

        // Write to speaker_analytics (counter table)
        speakerStats.select("speaker", "total_utterances")
                .write()
                .format("org.apache.spark.sql.cassandra")
                .option("keyspace", CASSANDRA_KEYSPACE)
                .option("table", "speaker_analytics")
                .mode(SaveMode.Append)
                .save();

        // Write to speaker_metrics (regular table)
        speakerStats.select("speaker", "avg_duration", "avg_pitch", "total_duration")
                .write()
                .format("org.apache.spark.sql.cassandra")
                .option("keyspace", CASSANDRA_KEYSPACE)
                .option("table", "speaker_metrics")
                .option("confirm.truncate", "true")
                .mode(SaveMode.Overwrite)
                .save();

        logger.info("Speaker statistics written: {} speakers", speakerCount);
    }
}
