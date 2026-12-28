WITH hours AS (
    SELECT GENERATE_SERIES(0, 23)::smallint AS time_id
)

SELECT
    time_id,
    MAKE_TIME(time_id, 0, 0)::time AS time_string,
    CASE
        WHEN time_id BETWEEN 0 AND 5 THEN 'night'
        WHEN time_id BETWEEN 6 AND 11 THEN 'morning'
        WHEN time_id BETWEEN 12 AND 17 THEN 'afternoon'
        ELSE 'evening'
    END::text AS part_of_date
FROM hours
ORDER BY time_id
