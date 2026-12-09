-- Question: Which 10 stops have the most passenger activity
--           (people getting on plus people getting off)?
-- Tables:   stopevent
-- Notes:    Average coordinates are kept so the results can be mapped.

SELECT location_id,
       SUM(ons)                               AS total_onboards,
       SUM(offs)                              AS total_offboards,
       SUM(ons + offs)                        AS total_activity,
       ROUND(AVG(gps_latitude)::numeric, 5)   AS latitude,
       ROUND(AVG(gps_longitude)::numeric, 5)  AS longitude
FROM stopevent
WHERE location_id IS NOT NULL
GROUP BY location_id
ORDER BY total_activity DESC
LIMIT 10;
