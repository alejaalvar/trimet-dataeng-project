-- Map:   Busiest Stops (images/busiest_stops_folium_map.png)
-- Goal:  The 30 stops with the most boardings plus alightings. Each is drawn
--        as a circle whose radius scales with the square root of its activity.
-- Tables: stopevent

SELECT
    location_id,
    AVG(gps_latitude)                              AS latitude,
    AVG(gps_longitude)                             AS longitude,
    SUM(COALESCE(ons, 0))                          AS total_boardings,
    SUM(COALESCE(offs, 0))                         AS total_alightings,
    SUM(COALESCE(ons, 0) + COALESCE(offs, 0))      AS total_activity
FROM stopevent
WHERE gps_latitude  BETWEEN 45.0 AND 46.0
  AND gps_longitude BETWEEN -123.5 AND -122.0
  AND location_id IS NOT NULL
GROUP BY location_id
HAVING SUM(COALESCE(ons, 0) + COALESCE(offs, 0)) > 0
ORDER BY total_activity DESC
LIMIT 30;
