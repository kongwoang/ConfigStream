CREATE SCHEMA hive.terrads;

CREATE TABLE hive.terrads.profiles (
    repo_id BIGINT, assets BIGINT, depth DOUBLE, mean_bytes DOUBLE, prediction INTEGER
) WITH (format = 'PARQUET', external_location = 'local:///profiles/');

SELECT prediction, count(*) AS repositories, round(avg(assets), 2) AS files,
       round(avg(depth), 2) AS versions_per_file, round(avg(mean_bytes), 2) AS bytes_per_version
FROM hive.terrads.profiles
GROUP BY prediction
ORDER BY files;

SELECT count(*), count(DISTINCT repo_id), sum(assets)
FROM hive.terrads.profiles;
