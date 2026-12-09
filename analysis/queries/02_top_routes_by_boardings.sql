-- Question: Which 10 routes have the most passenger boardings, and how many
--           stop events does each have?
-- Tables:   stopevent

SELECT route_number,
       SUM(ons) AS total_boardings,
       COUNT(*) AS total_stop_events
FROM stopevent
GROUP BY route_number
ORDER BY total_boardings DESC
LIMIT 10;
