-- Query C: Average Audio Features by Artist Genre
-- Database: spotify_analytics (Amazon Athena / Trino SQL)

WITH artist_genres AS (
    SELECT
        a.artist_id,
        LOWER(TRIM(genre)) AS genre
    FROM spotify_analytics.dim_artist AS a
    CROSS JOIN UNNEST(a.genres) AS t(genre)
    WHERE TRIM(genre) <> ''
)
SELECT
    ag.genre,
    COUNT(DISTINCT f.track_id) AS track_count,
    ROUND(AVG(f.danceability), 4) AS avg_danceability,
    ROUND(AVG(f.energy), 4) AS avg_energy,
    ROUND(AVG(f.valence), 4) AS avg_valence,
    ROUND(AVG(f.tempo), 2) AS avg_tempo_bpm,
    ROUND(AVG(f.loudness), 2) AS avg_loudness_db,
    ROUND(AVG(f.acousticness), 4) AS avg_acousticness,
    ROUND(AVG(f.speechiness), 4) AS avg_speechiness,
    ROUND(AVG(f.popularity), 2) AS avg_popularity
FROM artist_genres AS ag
INNER JOIN spotify_analytics.track_artist_bridge AS b
    ON ag.artist_id = b.artist_id
INNER JOIN spotify_analytics.fact_listening_features AS f
    ON b.track_id = f.track_id
GROUP BY
    ag.genre
HAVING COUNT(DISTINCT f.track_id) >= 1
ORDER BY
    track_count DESC,
    avg_popularity DESC;
