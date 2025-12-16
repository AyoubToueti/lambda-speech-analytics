-- Create keyspace for speech analytics
CREATE KEYSPACE IF NOT EXISTS speech_analytics
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

USE speech_analytics;

-- Speed Layer: Individual utterances in real-time
CREATE TABLE IF NOT EXISTS utterances (
    utterance_id text PRIMARY KEY,
    text text,
    speaker text,
    duration_seconds double,
    num_phonemes int,
    speaking_rate double,
    mean_pitch double,
    pitch_std double,
    timestamp timestamp,
    audio_file text,
    sustainability_keywords list<text>
);

-- Speed Layer: Real-time speech metrics (sliding window)
CREATE TABLE IF NOT EXISTS speech_metrics (
    metric_id text,
    window_start timestamp,
    window_end timestamp,
    avg_duration double,
    avg_speaking_rate double,
    avg_pitch double,
    total_utterances int,
    timestamp timestamp,
    PRIMARY KEY (metric_id, timestamp)
) WITH CLUSTERING ORDER BY (timestamp DESC);

-- Batch Layer: Aggregated statistics computed from HDFS
CREATE TABLE IF NOT EXISTS aggregated_stats (
    batch_id text PRIMARY KEY,
    computation_time timestamp,
    total_utterances bigint,
    avg_duration double,
    avg_speaking_rate double,
    avg_pitch double,
    min_duration double,
    max_duration double,
    total_phonemes bigint,
    most_common_keywords map<text, int>,
    duration_distribution map<text, int>
);

-- Sustainability keyword tracking
CREATE TABLE IF NOT EXISTS sustainability_keywords (
    keyword text PRIMARY KEY,
    total_count counter
);

-- Phoneme statistics (for linguistic analysis)
CREATE TABLE IF NOT EXISTS phoneme_stats (
    phoneme text PRIMARY KEY,
    total_occurrences counter
);

-- Phoneme duration averages (separate from counters)
CREATE TABLE IF NOT EXISTS phoneme_durations (
    phoneme text PRIMARY KEY,
    avg_duration double
);

-- Speaker analytics (counters only)
CREATE TABLE IF NOT EXISTS speaker_analytics (
    speaker text PRIMARY KEY,
    total_utterances counter
);

-- Speaker metrics (non-counter columns)
CREATE TABLE IF NOT EXISTS speaker_metrics (
    speaker text PRIMARY KEY,
    avg_duration double,
    avg_pitch double,
    total_duration double
);
