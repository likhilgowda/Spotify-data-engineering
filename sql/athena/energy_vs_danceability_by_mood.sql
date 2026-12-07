-- Query D: Energy vs Danceability Grouped by Mood and Energy Category
-- Database: spotify_analytics (Amazon Athena / Trino SQL)

SELECT
    f.mood,
    f.energy_category,
    COUNT(DISTINCT f.track_id) AS track_count,
    ROUND(AVG(f.energy), 4) AS avg_energy,
    ROUND(AVG(f.danceability), 4) AS avg_danceability,
    ROUND(AVG(f.valence), 4) AS avg_valence,
    ROUND(AVG(f.tempo), 2) AS avg_tempo_bpm,
    ROUND(AVG(f.popularity), 2) AS avg_popularity,
    SUM(CASE WHEN f.is_hit THEN 1 ELSE 0 END) AS hit_tracks
FROM spotify_analytics.fact_listening_features AS f
GROUP BY
    f.mood,
    f.energy_category
ORDER BY
    track_count DESC,
    avg_popularity DESC;
