-- Query F: Tempo Distribution by Release Decade
-- Database: spotify_analytics (Amazon Athena / Trino SQL)

WITH decade_tracks AS (
    SELECT
        f.track_id,
        f.release_year,
        CAST((f.release_year / 10) * 10 AS VARCHAR) || 's' AS release_decade,
        f.tempo,
        f.energy,
        f.danceability,
        f.popularity,
        CASE
            WHEN f.tempo < 90 THEN 'Slow (<90 BPM)'
            WHEN f.tempo < 120 THEN 'Moderate (90-119 BPM)'
            WHEN f.tempo < 140 THEN 'Upbeat (120-139 BPM)'
            ELSE 'Fast (140+ BPM)'
        END AS tempo_band
    FROM spotify_analytics.fact_listening_features AS f
    WHERE f.release_year IS NOT NULL
)
SELECT
    release_decade,
    tempo_band,
    COUNT(DISTINCT track_id) AS track_count,
    ROUND(AVG(tempo), 2) AS avg_tempo_bpm,
    ROUND(MIN(tempo), 2) AS min_tempo_bpm,
    ROUND(APPROX_PERCENTILE(tempo, 0.5), 2) AS median_tempo_bpm,
    ROUND(MAX(tempo), 2) AS max_tempo_bpm,
    ROUND(AVG(energy), 4) AS avg_energy,
    ROUND(AVG(danceability), 4) AS avg_danceability,
    ROUND(AVG(popularity), 2) AS avg_popularity
FROM decade_tracks
GROUP BY
    release_decade,
    tempo_band
ORDER BY
    release_decade DESC,
    avg_tempo_bpm ASC;
