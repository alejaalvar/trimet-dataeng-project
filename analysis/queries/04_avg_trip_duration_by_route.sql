-- Question: What is the average duration (in minutes) of a trip on each route?
-- Tables:   stopevent JOIN breadcrumb (stopevent.trip_number = breadcrumb.trip_id)
-- Notes:    Trip duration is the time between a trip's first and last
--           breadcrumb. Stop events supply the trip-to-route mapping.

WITH unique_trips AS (
    -- Deduplicate trips to get a 1:1 mapping of trip to route
    SELECT route_number, trip_number
    FROM stopevent
    GROUP BY route_number, trip_number
),
trip_durations AS (
    -- Duration of each individual trip
    SELECT trip_id,
           EXTRACT(EPOCH FROM (MAX(timestamp) - MIN(timestamp))) / 60.0 AS duration_minutes
    FROM breadcrumb
    GROUP BY trip_id
)
SELECT ut.route_number,
       AVG(td.duration_minutes)        AS avg_duration_minutes,
       COUNT(DISTINCT ut.trip_number)  AS total_trips
FROM unique_trips ut
JOIN trip_durations td ON ut.trip_number = td.trip_id
GROUP BY ut.route_number
ORDER BY avg_duration_minutes DESC;
