-- Map:   Route 75 Trip (images/trip_route_map.png)
-- Goal:  Find a Route 75 trip with more than 20 boardings that reached a speed
--        above 10 m/s, then fetch its breadcrumb trail and its stops.
-- Tables: breadcrumb JOIN stopevent (breadcrumb.trip_id = stopevent.trip_number)

-- 1. Pick a qualifying trip
SELECT bc.trip_id AS trip_number
FROM breadcrumb bc
JOIN stopevent se ON bc.trip_id = se.trip_number
WHERE se.route_number = 75
GROUP BY bc.trip_id
HAVING SUM(se.ons) > 20
   AND MAX(bc.speed) > 10
LIMIT 1;

-- 2. Its GPS trail (drawn as the blue line and speed-colored points)
SELECT latitude, longitude, speed, timestamp
FROM breadcrumb
WHERE trip_id = :trip_number
ORDER BY timestamp;

-- 3. Its stops (drawn as red bus markers with ons/offs popups)
SELECT gps_latitude, gps_longitude, location_id, ons, offs, arrive_time
FROM stopevent
WHERE trip_number = :trip_number
ORDER BY arrive_time;
