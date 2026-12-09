-- Question: For each date in the dataset, how many BreadCrumb and StopEvent
--           records were stored?
-- Tables:   breadcrumb, stopevent (FULL OUTER JOIN on date)
-- Notes:    A FULL OUTER JOIN keeps dates that exist in only one table, e.g.
--           days before the StopEvent pipeline was running.

WITH daily_bc AS (
    SELECT DATE(timestamp) AS date,
           COUNT(*)        AS breadcrumb_count
    FROM breadcrumb
    GROUP BY DATE(timestamp)
),
daily_se AS (
    SELECT DATE(arrive_time) AS date,
           COUNT(*)          AS stopevent_count
    FROM stopevent
    GROUP BY DATE(arrive_time)
)
SELECT
    COALESCE(daily_bc.date, daily_se.date)  AS date,
    COALESCE(daily_bc.breadcrumb_count, 0)  AS breadcrumb_count,
    COALESCE(daily_se.stopevent_count, 0)   AS stopevent_count
FROM daily_bc
FULL OUTER JOIN daily_se ON daily_bc.date = daily_se.date
ORDER BY date;
