-- Question: Which 10 routes carry the most passengers at their peak?
-- Tables:   stopevent
-- Notes:    For each trip, take the highest estimated_load reached, then
--           average those peaks per route.

SELECT route_number,
       AVG(max_trip_load)  AS avg_max_passenger_load,
       COUNT(trip_number)  AS total_trips
FROM (
    SELECT route_number,
           trip_number,
           MAX(estimated_load) AS max_trip_load
    FROM stopevent
    GROUP BY route_number, trip_number
) trip_loads
GROUP BY route_number
ORDER BY avg_max_passenger_load DESC
LIMIT 10;
