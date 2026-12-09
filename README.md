# trimet-dataeng-project

## High-level Summary

This pipeline can be broken down into 9 logical parts:

    1. Automatically gather the GPS sensor data from a server daily

    2. Parse the data into individual breadcrumb and stop event readings

    3. Transport the data through an asynchronous event system (Google Cloud Pub/Sub)

    4. Validate the data

    5. Transform the data as needed for analysis

    6. Enhance the data to produce absolute timestamps

    7. Load the data into a SQL database

    8. Integrate bus BreadCrumb data with associated route StopEvents data.

    9. Implement data visualizations

## Background

### Who is TriMet?

TriMet is the regional transit organization for the metropolitan area of Portland, Oregon. It operates a fleet of 600+ buses servicing over 80 routes and one FX line to satisfy the daily public transportation needs of residents in the Portland metro area. TriMet data is made available in daily batches using the TriMet API.

### What is a breadcrumb?

TriMet monitors this system with a wireless sensor network that collects Global Positioning System (GPS) coordinates of each bus every 5 seconds yielding nearly 2M sensor readings (known as breadcrumb data) every day.

### What is a stop event?

TriMet also collects data at each bus stop. A stop event record is created whenever a vehicle passes a scheduled bus stop.

Each record contains many fields, including, but not limited to:

    - ons
    - offs
    - service_date
    - vehicle_number
    - etc...

To see a full list of fields in a stop event record, go to the official [TriMet documentation](https://portal.its.pdx.edu/static/files/fhwa/Transit%20Data%20Documentation.pdf).

## Architecture

![Pipeline architecture: TriMet BusData API feeds publisher VMs, which publish to Cloud Pub/Sub topics consumed by the analysis VM (PostgreSQL) and the backup VM](images/architecture.png)

Every day, the pipeline pulls two feeds from TriMet's BusData API: breadcrumbs as JSON and stop events as HTML using [BeautifulSoup](https://beautiful-soup-4.readthedocs.io/en/latest/).

**Publishing.** A publisher VM on Google Cloud runs `publisher.py` and `se_publisher.py`. They check each record, parse the stop event tables out of the HTML, and publish one message per record to one of two Pub/Sub topics: `bc_topic` for breadcrumbs and `se_topic` for stop events.

**Subscribing.** Each topic has two subscribers:

- On the **analysis VM**, `analysis.py` and `se_analysis.py` validate and transform the data, then load it into the `breadcrumb` and `stopevent` tables in PostgreSQL.
- On the **backup VM**, `backup.py` and `se_backup.py` save the raw messages as compressed files (`.log.gz` and `.json.gz`), so a copy of the original data is always kept.

**Validation and transformation.**

- _Breadcrumbs:_ coordinates, vehicle/trip IDs, and times are checked. Each bus's speed between readings is computed per trip, and records with impossible speeds (over 120 km/h), backward movement, or a vehicle change are rejected.
- _Stop events:_ times must fall within a 30-hour service day. Seconds after midnight are converted into real timestamps on the service date, and Oregon State Plane x/y coordinates are converted into GPS latitude and longitude.

## Data Description

### Summaries

#### Average Weekday

Publishing ~800,000-1,000,000 breadcrumbs/day
Publishing ~80,000-100,000 stopevents/day

#### Average Weekend

Publishing ~500,000-600,000 breacrumbs/day
Publishing ~70,000 stopevents/day

### Sizes and Amounts

The following amounts are as recent as 12/8/2026

Records stored in the breadcrumb table: 24,185,227

Records stored in the stopevent table: 1,822,894

Total records stored: **26,008,121**

Postgres Database size: **2.121 GB**

## Analysis

We ran SQL analysis queries against the loaded data, several of which join the `breadcrumb` and `stopevent` tables. They cover daily record counts, the busiest routes and stops, average speed on busy trips, trip duration by route, and peak passenger load. The queries, their results, and the notebook that ran them are in [`analysis/`](analysis/README.md).

## Visualizations

All maps were generated with [Folium](https://python-visualization.github.io/folium/) and Python. The SQL behind each map is in [`analysis/queries/maps/`](analysis/queries/maps/).

### Route 75 Trip

![GPS trail and stop locations for a single Route 75 trip](images/trip_route_map.png)

This map combines the breadcrumb and stop event datasets to show one trip on Route 75. The trip was chosen because it had more than 20 passenger boardings and reached speeds above 10 m/s. The bus's GPS trail is drawn as a blue line, and red markers show where it stopped. Vehicle movement and passenger activity appear on the same map, which shows how the two datasets complement each other.

![Zoomed-in view of the trip near Pier Park in St. Johns, showing the blue GPS trail, breadcrumb points, and a stop popup with ons and offs](images/route_77_folium_map_zoomed_in.png)

Zoomed in near Pier Park in St. Johns, the blue GPS trail and the individual breadcrumb points along N Lombard St are visible. Clicking a stop marker opens a popup with its stop ID and the number of passengers who got on (ons) and off (offs).

### Passenger Boarding Heatmap

![Heatmap of passenger boardings across the Portland metro area](images/boarding_heatmap.png)

Passenger boardings are added up at each stop, and brighter areas mean higher demand. The map shows the busiest transit corridors and how passenger demand is spread across the region. It also points to areas where TriMet might benefit from running buses more often.

![Zoomed-in boarding heatmap of downtown Portland and Beaverton](images/heat_map_folium_zoomed_in.png)

Zoomed in, the two hottest spots stand out: downtown Portland and the Beaverton Transit Center area.

### Busiest Stops

![The 30 busiest stops, shown as circles sized by total boardings and alightings](images/busiest_stops_folium_map.png)

This map shows the 30 busiest stops. Each one is drawn as a circle sized by its total passenger boardings and alightings. It highlights major transit hubs and makes it easy to compare passenger demand across different parts of Portland.

![Zoomed-in view of the busiest stops in downtown Portland](images/busiest_stops_folium_map_zoomed_in.png)

Zoomed in on downtown, many of the busiest stops cluster along the transit mall on SW 5th and 6th Avenues and near W Burnside St.

### Bus Speeds

![Breadcrumbs colored by vehicle speed in m/s, from green (slow) to red (fast)](images/vehicle_speed_map.png)

This map plots bus speeds across Portland from GPS breadcrumb data. Each point is colored by speed: green is slower, yellow is moderate, and red is faster. It shows traffic flow patterns. For example, clusters of slower speeds can point to congestion, traffic signals, or stops that are close together.

Together, these visualizations show how combining and analyzing transit data can give useful insights into public transportation.
