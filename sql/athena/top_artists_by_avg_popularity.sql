-- Query B: Top Artists by Average Track Popularity
-- Database: spotify_analytics (Amazon Athena / Trino SQL)

SELECT
    a.artist_id,
    a.artist_name,
    a.followers_total,
    a.popularity AS artist_profile_popularity,
    COUNT(DISTINCT f.track_id) AS chart_track_count,
    ROUND(AVG(f.popularity), 2) AS avg_track_popularity,
    MAX(f.popularity) AS peak_track_popularity,
    SUM(CASE WHEN f.is_hit THEN 1 ELSE 0 END) AS hit_track_count
FROM spotify_analytics.dim_artist AS a
INNER JOIN spotify_analytics.track_artist_bridge AS b
    ON a.artist_id = b.artist_id
INNER JOIN spotify_analytics.fact_listening_features AS f
    ON b.track_id = f.track_id
GROUP BY
    a.artist_id,
    a.artist_name,
    a.followers_total,
    a.popularity
ORDER BY
    avg_track_popularity DESC,
    a.followers_total DESC
LIMIT 20;
