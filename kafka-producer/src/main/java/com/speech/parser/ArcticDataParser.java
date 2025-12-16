package com.speech.parser;

import org.apache.commons.io.FileUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Parser for CMU Arctic speech dataset files
 * Extracts multi-modal features from lab, pm, mcep, and txt files
 */
public class ArcticDataParser {
    private static final Logger logger = LoggerFactory.getLogger(ArcticDataParser.class);

    private final String dataDirectory;
    private final Map<String, String> transcriptions;

    // Sustainability keywords for environmental reporting context
    private static final Set<String> SUSTAINABILITY_KEYWORDS = new HashSet<>(Arrays.asList(
            "nature", "natural", "environment", "environmental", "climate", "weather",
            "energy", "power", "oil", "gas", "fuel", "coal", "renewable",
            "water", "air", "wind", "solar", "forest", "tree", "trees",
            "conservation", "preserve", "protect", "sustainable", "green",
            "pollution", "waste", "recycle", "carbon", "emission",
            "earth", "planet", "global", "resource", "resources",
            "wild", "wilderness", "animal", "animals", "species",
            "temperature", "heat", "cold", "ice", "snow", "rain"));

    public ArcticDataParser(String dataDirectory) throws IOException {
        this.dataDirectory = dataDirectory;
        this.transcriptions = loadTranscriptions();
        logger.info("Loaded {} transcriptions from Arctic dataset", transcriptions.size());
    }

    /**
     * Load transcriptions from etc/txt.done.data file
     */
    private Map<String, String> loadTranscriptions() throws IOException {
        Map<String, String> transcriptions = new HashMap<>();
        File txtFile = new File(dataDirectory, "etc/txt.done.data");

        if (!txtFile.exists()) {
            logger.warn("Transcription file not found: {}", txtFile.getAbsolutePath());
            return transcriptions;
        }

        String content = FileUtils.readFileToString(txtFile, StandardCharsets.UTF_8);
        Pattern pattern = Pattern.compile("\\(\\s*(arctic_[ab]\\d+)\\s+\"([^\"]+)\"\\s*\\)");
        Matcher matcher = pattern.matcher(content);

        while (matcher.find()) {
            String id = matcher.group(1);
            String text = matcher.group(2);
            transcriptions.put(id, text);
        }

        return transcriptions;
    }

    /**
     * Parse phoneme data from .lab file
     */
    public List<PhonemeData> parsePhonemes(String utteranceId) throws IOException {
        File labFile = new File(dataDirectory, "lab/" + utteranceId + ".lab");
        List<PhonemeData> phonemes = new ArrayList<>();

        if (!labFile.exists()) {
            logger.warn("Lab file not found for: {}", utteranceId);
            return phonemes;
        }

        List<String> lines = FileUtils.readLines(labFile, StandardCharsets.UTF_8);
        PhonemeData previousPhoneme = null;

        for (String line : lines) {
            line = line.trim();
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }

            String[] parts = line.split("\\s+");
            if (parts.length >= 3) {
                double timestamp = Double.parseDouble(parts[0]);
                String label = parts[2];

                PhonemeData phoneme = new PhonemeData(label, timestamp, 0.0);

                // Calculate duration based on previous phoneme
                if (previousPhoneme != null) {
                    previousPhoneme.setDuration(timestamp - previousPhoneme.getTimestamp());
                }

                phonemes.add(phoneme);
                previousPhoneme = phoneme;
            }
        }

        return phonemes;
    }

    /**
     * Parse pitch marks from .pm file
     */
    public PitchStatistics parsePitchMarks(String utteranceId) throws IOException {
        File pmFile = new File(dataDirectory, "pm/" + utteranceId + ".pm");

        if (!pmFile.exists()) {
            logger.warn("Pitch mark file not found for: {}", utteranceId);
            return new PitchStatistics(0, 0, 0, 0, 0);
        }

        List<String> lines = FileUtils.readLines(pmFile, StandardCharsets.UTF_8);
        List<Double> pitchPeriods = new ArrayList<>();

        boolean dataStarted = false;
        Double previousTime = null;

        for (String line : lines) {
            line = line.trim();

            if (line.equals("EST_Header_End")) {
                dataStarted = true;
                continue;
            }

            if (dataStarted && !line.isEmpty()) {
                String[] parts = line.split("\\s+");
                if (parts.length >= 1) {
                    try {
                        double time = Double.parseDouble(parts[0]);

                        if (previousTime != null) {
                            double period = time - previousTime;
                            if (period > 0 && period < 0.02) { // Filter outliers
                                double frequency = 1.0 / period;
                                pitchPeriods.add(frequency);
                            }
                        }

                        previousTime = time;
                    } catch (NumberFormatException e) {
                        // Skip invalid lines
                    }
                }
            }
        }

        if (pitchPeriods.isEmpty()) {
            return new PitchStatistics(0, 0, 0, 0, 0);
        }

        double mean = pitchPeriods.stream().mapToDouble(Double::doubleValue).average().orElse(0);
        double variance = pitchPeriods.stream()
                .mapToDouble(p -> Math.pow(p - mean, 2))
                .average()
                .orElse(0);
        double std = Math.sqrt(variance);
        double min = pitchPeriods.stream().mapToDouble(Double::doubleValue).min().orElse(0);
        double max = pitchPeriods.stream().mapToDouble(Double::doubleValue).max().orElse(0);

        return new PitchStatistics(mean, std, min, max, pitchPeriods.size());
    }

    /**
     * Parse MFCC features from .mcep file (simplified - read first few
     * coefficients)
     */
    public List<Double> parseMFCC(String utteranceId) throws IOException {
        File mcepFile = new File(dataDirectory, "mcep/" + utteranceId + ".mcep");
        List<Double> mfccFeatures = new ArrayList<>();

        if (!mcepFile.exists()) {
            logger.warn("MCEP file not found for: {}", utteranceId);
            return mfccFeatures;
        }

        // MCEP files are binary - for simplicity, we'll return placeholder values
        // In production, you'd use proper binary parsing
        for (int i = 0; i < 13; i++) {
            mfccFeatures.add(0.0);
        }

        return mfccFeatures;
    }

    /**
     * Extract sustainability keywords from text
     */
    public List<String> extractSustainabilityKeywords(String text) {
        if (text == null || text.isEmpty()) {
            return Collections.emptyList();
        }

        String lowerText = text.toLowerCase();
        return SUSTAINABILITY_KEYWORDS.stream()
                .filter(lowerText::contains)
                .collect(Collectors.toList());
    }

    /**
     * Get all utterance IDs
     */
    public List<String> getAllUtteranceIds() {
        return new ArrayList<>(transcriptions.keySet());
    }

    /**
     * Get transcription for utterance
     */
    public String getTranscription(String utteranceId) {
        return transcriptions.getOrDefault(utteranceId, "");
    }

    /**
     * Data classes
     */
    public static class PhonemeData {
        private final String label;
        private final double timestamp;
        private double duration;

        public PhonemeData(String label, double timestamp, double duration) {
            this.label = label;
            this.timestamp = timestamp;
            this.duration = duration;
        }

        public String getLabel() {
            return label;
        }

        public double getTimestamp() {
            return timestamp;
        }

        public double getDuration() {
            return duration;
        }

        public void setDuration(double duration) {
            this.duration = duration;
        }
    }

    public static class PitchStatistics {
        private final double mean;
        private final double std;
        private final double min;
        private final double max;
        private final int numPitchMarks;

        public PitchStatistics(double mean, double std, double min, double max, int numPitchMarks) {
            this.mean = mean;
            this.std = std;
            this.min = min;
            this.max = max;
            this.numPitchMarks = numPitchMarks;
        }

        public double getMean() {
            return mean;
        }

        public double getStd() {
            return std;
        }

        public double getMin() {
            return min;
        }

        public double getMax() {
            return max;
        }

        public int getNumPitchMarks() {
            return numPitchMarks;
        }
    }
}
