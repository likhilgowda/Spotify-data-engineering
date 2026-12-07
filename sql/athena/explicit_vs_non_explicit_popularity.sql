-- Query E: Explicit vs Non-Explicit Track Popularity and Audio Profile
-- Database: spotify_analytics (Amazon Athena / Trino SQL)

SELECT
    CASE WHEN t.explicit THEN 'Explicit' ELSE 'Non-Explicit' END AS content_rating,
    t.explicit,
    COUNT(DISTINCT f.track_id) AS track_count,
    ROUND(100.0 * COUNT(DISTINCT f.track_id) / SUM(COUNT(DISTINCT f.track_id)) OVER (), 2) AS pct_of_playlist,
    ROUND(AVG(f.popularity), 2) AS avg_popularity,
    APPROX_PERCENTILE(f.popularity, 0.5) AS median_popularity,
    MAX(f.popularity) AS max_popularity,
    ROUND(AVG(f.duration_min), 2) AS avg_duration_min,
    ROUND(AVG(f.speechiness), 4) AS avg_speechiness,
    ROUND(AVG(f.energy), 4) AS avg_energy
FROM spotify_analytics.fact_listening_features AS f
INNER JOIN spotify_analytics.dim_track AS t
    ON f.track_id = t.track_id
GROUP BY
    t.explicit
ORDER BY
    avg_popularity DESC;
