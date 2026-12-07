-- Query A: Top 10 Most Popular Tracks
-- Database: spotify_analytics (Amazon Athena / Trino SQL)

SELECT
    t.track_id,
    t.track_name,
    ARRAY_JOIN(ARRAY_AGG(DISTINCT a.artist_name), ', ') AS artist_names,
    al.album_name,
    al.release_date,
    f.popularity,
    ROUND(f.duration_min, 2) AS duration_min,
    t.explicit,
    f.energy_category,
    f.mood,
    f.is_hit
FROM spotify_analytics.fact_listening_features AS f
INNER JOIN spotify_analytics.dim_track AS t
    ON f.track_id = t.track_id
INNER JOIN spotify_analytics.dim_album AS al
    ON f.album_id = al.album_id
LEFT JOIN spotify_analytics.track_artist_bridge AS b
    ON f.track_id = b.track_id
LEFT JOIN spotify_analytics.dim_artist AS a
    ON b.artist_id = a.artist_id
GROUP BY
    t.track_id,
    t.track_name,
    al.album_name,
    al.release_date,
    f.popularity,
    f.duration_min,
    t.explicit,
    f.energy_category,
    f.mood,
    f.is_hit
ORDER BY
    f.popularity DESC,
    t.track_name ASC
LIMIT 10;
