-- Map:   Bus Speeds (images/vehicle_speed_map.png)
-- Goal:  A random sample of 5,000 breadcrumbs, colored by speed.
-- Tables: breadcrumb
-- Notes:  Speeds are limited to 0-33.33 m/s (0-120 km/h), the same cap the
--         pipeline uses when validating breadcrumbs. Sampling keeps the map
--         responsive in the browser.

SELECT
    latitude,
    longitude,
    speed,
    vehicle_id,
    trip_id,
    timestamp
FROM breadcrumb
WHERE latitude  BETWEEN 45.0 AND 46.0
  AND longitude BETWEEN -123.5 AND -122.0
  AND speed     BETWEEN 0 AND 33.33
ORDER BY RANDOM()
LIMIT 5000;
