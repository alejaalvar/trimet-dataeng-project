-- Map:   Passenger Boarding Heatmap (images/boarding_heatmap.png)
-- Goal:  Total boardings per stop, weighted into a Folium HeatMap.
-- Tables: stopevent
-- Notes:  The bounding box drops coordinates outside the Portland area.

SELECT
    location_id,
    AVG(gps_latitude)      AS latitude,
    AVG(gps_longitude)     AS longitude,
    SUM(COALESCE(ons, 0))  AS total_boardings
FROM stopevent
WHERE gps_latitude  BETWEEN 45.0 AND 46.0
  AND gps_longitude BETWEEN -123.5 AND -122.0
  AND location_id IS NOT NULL
GROUP BY location_id
HAVING SUM(COALESCE(ons, 0)) > 0;
