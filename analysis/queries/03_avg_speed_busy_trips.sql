-- Question: For each route, what is the average bus speed (m/s) on trips that
--           had at least 10 total passenger boardings?
-- Tables:   stopevent JOIN breadcrumb (stopevent.trip_number = breadcrumb.trip_id)
-- Notes:    Qualifying trips are found first from stop events, then their
--           breadcrumb speeds are averaged per route.

WITH qualifying_trips AS (
    SELECT route_number, trip_number
    FROM stopevent
    GROUP BY route_number, trip_number
    HAVING SUM(ons) >= 10
)
SELECT
    qt.route_number,
    AVG(bc.speed)                   AS avg_velocity,
    COUNT(DISTINCT qt.trip_number)  AS num_trips
FROM qualifying_trips qt
JOIN breadcrumb bc ON qt.trip_number = bc.trip_id
GROUP BY qt.route_number
ORDER BY avg_velocity DESC;
