# Analysis

SQL queries we ran against the pipeline's PostgreSQL database, with their results.
The database isn't publicly reachable, so these are here for reference. The results below are from our run.

- [`queries/`](queries/): each analysis question as a standalone `.sql` file
- [`queries/maps/`](queries/maps/): the queries behind the Folium maps in the [main README](../README.md#visualizations)
- [`trimet_analysis.ipynb`](trimet_analysis.ipynb): the notebook that ran everything, with its saved outputs

The data covers service days from January 12 to February 1, 2023. StopEvent data begins on January 27.
Queries marked **join** combine the `breadcrumb` and `stopevent` tables, matching `breadcrumb.trip_id` to `stopevent.trip_number`.

## Schema

<details>
<summary><code>breadcrumb</code> and <code>stopevent</code> tables</summary>

```
Table "public.breadcrumb"
   Column   |            Type             | Nullable
------------+-----------------------------+----------
 trip_id    | integer                     | not null
 vehicle_id | integer                     | not null
 timestamp  | timestamp without time zone | not null
 latitude   | double precision            | not null
 longitude  | double precision            | not null
 speed      | double precision            |
 meters     | integer                     |

Table "public.stopevent"
      Column       |            Type             | Nullable
-------------------+-----------------------------+----------
 vehicle_number    | integer                     | not null
 leave_time        | timestamp without time zone |
 train             | integer                     |
 route_number      | integer                     |
 direction         | smallint                    |
 service_key       | character(1)                |
 trip_number       | integer                     | not null
 stop_time         | timestamp without time zone |
 arrive_time       | timestamp without time zone | not null
 dwell             | integer                     |
 location_id       | integer                     |
 door              | integer                     |
 lift              | integer                     |
 ons               | integer                     |
 offs              | integer                     |
 estimated_load    | integer                     |
 maximum_speed     | integer                     |
 train_mileage     | double precision            |
 pattern_distance  | double precision            |
 location_distance | double precision            |
 gps_latitude      | double precision            |
 gps_longitude     | double precision            |
 data_source       | smallint                    |
 schedule_status   | smallint                    |
Indexes:
    "stopevent_pkey" PRIMARY KEY, btree (vehicle_number, trip_number, arrive_time)
```

</details>

## Queries

### 1. Daily record counts

[`01_daily_record_counts.sql`](queries/01_daily_record_counts.sql)

How many BreadCrumb and StopEvent records were stored on each date? A `FULL OUTER JOIN` on date keeps the days from before the StopEvent pipeline was running.

| date | breadcrumbs | stop events |
|---|---:|---:|
| 2023-01-12 | 420,104 | 0 |
| 2023-01-13 | 465,961 | 0 |
| 2023-01-14 | 431,219 | 0 |
| 2023-01-15 | 568,160 | 0 |
| 2023-01-16 | 527,613 | 0 |
| 2023-01-17 | 806,240 | 0 |
| 2023-01-18 | 808,743 | 0 |
| 2023-01-19 | 805,977 | 0 |
| 2023-01-20 | 821,702 | 0 |
| 2023-01-21 | 555,033 | 0 |
| 2023-01-22 | 10,909 | 0 |
| 2023-01-23 | 752,640 | 0 |
| 2023-01-24 | 839,513 | 0 |
| 2023-01-25 | 825,678 | 0 |
| 2023-01-26 | 794,645 | 0 |
| 2023-01-27 | 822,453 | 97,890 |
| 2023-01-28 | 600,598 | 75,858 |
| 2023-01-29 | 563,286 | 70,332 |
| 2023-01-30 | 770,630 | 95,983 |
| 2023-01-31 | 759,599 | 93,939 |
| 2023-02-01 | 14,636 | 1,274 |

Weekdays reach about 800,000 breadcrumbs. Weekends drop to 550,000–600,000.

### 2. Top 10 routes by boardings

[`02_top_routes_by_boardings.sql`](queries/02_top_routes_by_boardings.sql)

Which routes have the most passenger boardings?

| route | total boardings | stop events |
|---:|---:|---:|
| 72 | 12,409 | 30,536 |
| 20 | 11,919 | 34,350 |
| 2 | 11,328 | 17,558 |
| 75 | 10,696 | 31,115 |
| 9 | 7,274 | 19,490 |
| 12 | 7,120 | 17,891 |
| 57 | 6,187 | 12,613 |
| 14 | 5,961 | 10,224 |
| 4 | 5,795 | 15,371 |
| 77 | 5,514 | 14,307 |

### 3. Average speed on busy trips (join)

[`03_avg_speed_busy_trips.sql`](queries/03_avg_speed_busy_trips.sql)

For each route, what is the average bus speed on trips with at least 10 total boardings? Qualifying trips come from the stop events, and their speeds come from the breadcrumbs. Below are the fastest 10 routes out of 70, followed by the slowest 6 routes with at least 10 qualifying trips.

| route | avg speed (m/s) | qualifying trips |
|---:|---:|---:|
| 30 | 14.85 | 2 |
| 46 | 11.03 | 4 |
| 96 | 10.96 | 12 |
| 16 | 10.59 | 6 |
| 11 | 10.49 | 5 |
| 81 | 10.35 | 15 |
| 57 | 10.01 | 181 |
| 21 | 9.99 | 69 |
| 94 | 9.90 | 74 |
| 47 | 9.85 | 26 |
| … | | |
| 14 | 7.23 | 227 |
| 66 | 7.05 | 13 |
| 17 | 6.98 | 133 |
| 15 | 6.63 | 158 |
| 4 | 6.39 | 217 |
| 8 | 6.33 | 131 |

The full result is in the [notebook](trimet_analysis.ipynb). Routes with only a few qualifying trips (like route 30, with 2) are less reliable.

### 4. Average trip duration by route (join)

[`04_avg_trip_duration_by_route.sql`](queries/04_avg_trip_duration_by_route.sql)

How long does a trip take on each route? A trip's duration is the time between its first and last breadcrumb. Stop events map each trip to its route. These are the 10 routes with the longest trips.

| route | avg duration (min) | trips |
|---:|---:|---:|
| 20 | 112.5 | 251 |
| 77 | 86.9 | 143 |
| 75 | 85.0 | 291 |
| 72 | 81.5 | 304 |
| 17 | 79.5 | 149 |
| 44 | 79.0 | 105 |
| 19 | 78.2 | 87 |
| 35 | 76.4 | 63 |
| 9 | 71.7 | 251 |
| 99 | 69.0 | 14 |

### 5. Busiest stops

[`05_busiest_stops.sql`](queries/05_busiest_stops.sql)

Which stops have the most passenger activity (boardings plus alightings)? A 30-stop version of this query drives the [Busiest Stops map](../README.md#busiest-stops).

| stop ID | on | off | total | latitude | longitude |
|---:|---:|---:|---:|---:|---:|
| 9654 | 571 | 1,402 | 1,973 | 45.49120 | -122.80113 |
| 9985 | 428 | 1,472 | 1,900 | 45.49133 | -122.80094 |
| 13248 | 887 | 356 | 1,243 | 45.41593 | -122.66166 |
| 9981 | 1,208 | 18 | 1,226 | 45.46515 | -122.91925 |
| 12922 | 1,152 | 53 | 1,205 | 45.43748 | -122.57396 |
| 12921 | 56 | 1,086 | 1,142 | 45.43735 | -122.57333 |
| 7999 | 610 | 523 | 1,133 | 45.53355 | -122.57891 |
| 2592 | 397 | 695 | 1,092 | 45.51229 | -122.74733 |
| 3507 | 637 | 362 | 999 | 45.57721 | -122.68256 |
| 3506 | 400 | 599 | 999 | 45.57708 | -122.68247 |

The top two stops are next to each other near Beaverton, and most of their activity is people getting off. Several stops come in pairs with nearly identical coordinates (12922/12921, 3507/3506). These are likely the two sides of the same street.

### 6. Routes with the highest passenger load

[`06_highest_passenger_load_routes.sql`](queries/06_highest_passenger_load_routes.sql)

Which routes carry the most passengers at their peak? For each trip, the query takes the highest `estimated_load` it reached, then averages those per route.

| route | avg peak load (passengers) | trips |
|---:|---:|---:|
| 20 | 16.0 | 219 |
| 15 | 14.8 | 141 |
| 72 | 14.4 | 250 |
| 6 | 13.9 | 186 |
| 57 | 13.6 | 145 |
| 77 | 13.2 | 119 |
| 44 | 13.1 | 78 |
| 75 | 12.7 | 239 |
| 76 | 12.6 | 123 |
| 61 | 12.5 | 15 |

Route 20 tops this list. It also has the longest trips (query 4) and the second-most boardings (query 2).

## Map Queries

| Map | Query |
|---|---|
| [Route 75 Trip](../README.md#route-75-trip) (join) | [`route_75_trip.sql`](queries/maps/route_75_trip.sql) |
| [Passenger Boarding Heatmap](../README.md#passenger-boarding-heatmap) | [`boarding_heatmap.sql`](queries/maps/boarding_heatmap.sql) |
| [Bus Speeds](../README.md#bus-speeds) | [`bus_speeds.sql`](queries/maps/bus_speeds.sql) |
| [Busiest Stops](../README.md#busiest-stops) | [`busiest_30_stops.sql`](queries/maps/busiest_30_stops.sql) |
