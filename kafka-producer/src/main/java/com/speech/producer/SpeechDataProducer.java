package com.speech.producer;

import com.speech.model.avro.*;
import com.speech.parser.ArcticDataParser;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.*;
import java.util.stream.Collectors;

/**
 * Kafka Producer for streaming CMU Arctic speech data
 * Implements continuous loop streaming with configurable delays
 */
public class SpeechDataProducer {
    private static final Logger logger = LoggerFactory.getLogger(SpeechDataProducer.class);

    private static final String TOPIC_NAME = "speech-utterances";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String SCHEMA_REGISTRY_URL = "http://localhost:8081";
    private static final long DELAY_MS = 2500; // 2.5 seconds between messages

    private final KafkaProducer<String, SpeechUtterance> producer;
    private final ArcticDataParser parser;

    public SpeechDataProducer(String dataDirectory) throws IOException {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
        props.put("schema.registry.url", SCHEMA_REGISTRY_URL);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");

        this.producer = new KafkaProducer<>(props);
        this.parser = new ArcticDataParser(dataDirectory);

        logger.info("Speech Data Producer initialized");
        logger.info("Bootstrap servers: {}", BOOTSTRAP_SERVERS);
        logger.info("Schema Registry: {}", SCHEMA_REGISTRY_URL);
        logger.info("Topic: {}", TOPIC_NAME);
    }

    /**
     * Stream all utterances in a continuous loop
     */
    public void streamData() {
        List<String> utteranceIds = parser.getAllUtteranceIds();
        Collections.sort(utteranceIds);

        logger.info("Starting continuous streaming of {} utterances", utteranceIds.size());
        logger.info("Delay between messages: {} ms", DELAY_MS);

        int messageCount = 0;

        while (true) {
            for (String utteranceId : utteranceIds) {
                try {
                    SpeechUtterance utterance = createUtterance(utteranceId);
                    sendMessage(utteranceId, utterance);
                    messageCount++;

                    if (messageCount % 50 == 0) {
                        logger.info("Sent {} messages. Current: {}", messageCount, utteranceId);
                    }

                    Thread.sleep(DELAY_MS);

                } catch (Exception e) {
                    logger.error("Error processing utterance {}: {}", utteranceId, e.getMessage(), e);
                }
            }

            logger.info("Completed one full cycle. Restarting from beginning...");
        }
    }

    /**
     * Create SpeechUtterance Avro record from parsed data
     */
    private SpeechUtterance createUtterance(String utteranceId) throws IOException {
        // Parse all data sources
        String text = parser.getTranscription(utteranceId);
        List<ArcticDataParser.PhonemeData> phonemeList = parser.parsePhonemes(utteranceId);
        ArcticDataParser.PitchStatistics pitchStats = parser.parsePitchMarks(utteranceId);
        List<Double> mfccFeatures = parser.parseMFCC(utteranceId);
        List<String> keywords = parser.extractSustainabilityKeywords(text);

        // Calculate derived metrics
        double duration = phonemeList.isEmpty() ? 0.0 : phonemeList.get(phonemeList.size() - 1).getTimestamp();
        int numPhonemes = phonemeList.size();
        double speakingRate = duration > 0 ? numPhonemes / duration : 0.0;

        // Convert phonemes to Avro records
        List<Phoneme> avroPhonemes = phonemeList.stream()
                .map(p -> Phoneme.newBuilder()
                        .setLabel(p.getLabel())
                        .setTimestamp(p.getTimestamp())
                        .setDuration(p.getDuration())
                        .build())
                .collect(Collectors.toList());

        // Create pitch statistics record
        PitchStatistics avroPitchStats = PitchStatistics.newBuilder()
                .setMean(pitchStats.getMean())
                .setStd(pitchStats.getStd())
                .setMin(pitchStats.getMin())
                .setMax(pitchStats.getMax())
                .setNumPitchMarks(pitchStats.getNumPitchMarks())
                .build();

        // Convert keywords to CharSequence (required by Avro)
        List<CharSequence> avroKeywords = new ArrayList<>(keywords);

        // Create metadata (Avro requires Map<CharSequence, CharSequence>)
        Map<CharSequence, CharSequence> metadata = new HashMap<>();
        metadata.put("dataset", "CMU_ARCTIC");
        metadata.put("language", "en-US");
        metadata.put("gender", "female");
        metadata.put("context", "environmental_reporting");

        // Build the complete utterance record
        return SpeechUtterance.newBuilder()
                .setUtteranceId(utteranceId)
                .setText(text)
                .setSpeaker("CLB")
                .setDurationSeconds(duration)
                .setNumPhonemes(numPhonemes)
                .setSpeakingRate(speakingRate)
                .setPhonemes(avroPhonemes)
                .setPitchStats(avroPitchStats)
                .setMfccFeatures(mfccFeatures)
                .setSustainabilityKeywords(avroKeywords)
                .setAudioFilePath("wav/" + utteranceId + ".wav")
                .setTimestamp(System.currentTimeMillis())
                .setMetadata(metadata)
                .build();
    }

    /**
     * Send message to Kafka
     */
    private void sendMessage(String key, SpeechUtterance value) {
        ProducerRecord<String, SpeechUtterance> record = new ProducerRecord<>(TOPIC_NAME, key, value);

        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                logger.error("Error sending message {}: {}", key, exception.getMessage());
            } else {
                logger.debug("Sent message {} to partition {} at offset {}",
                        key, metadata.partition(), metadata.offset());
            }
        });
    }

    /**
     * Close producer gracefully
     */
    public void close() {
        logger.info("Closing Kafka producer...");
        producer.flush();
        producer.close();
    }

    /**
     * Main method
     */
    public static void main(String[] args) {
        String dataDirectory = args.length > 0 ? args[0] : "../data/cmu_us_clb_arctic";

        logger.info("=".repeat(80));
        logger.info("Speech Analytics - Kafka Producer");
        logger.info("Lambda Architecture for Sustainable Development");
        logger.info("=".repeat(80));
        logger.info("Data directory: {}", dataDirectory);

        try {
            SpeechDataProducer producer = new SpeechDataProducer(dataDirectory);

            // Add shutdown hook
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                logger.info("Shutdown signal received");
                producer.close();
            }));

            // Start streaming
            producer.streamData();

        } catch (Exception e) {
            logger.error("Fatal error in producer: {}", e.getMessage(), e);
            System.exit(1);
        }
    }
}
