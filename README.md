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

TODO: add figure

## Data Description

### Summaries

#### Average Weekday

Publishing ~800,000-1,000,000 breadcrumbs/day
Publishing ~80,000-100,000 stopevents/day

#### Average Weekend

Publishing ~500,000-600,000 breacrumbs/day
Publishing ~70,000 stopevents/day

### Sizes and Amounts

The following amounts are as recent as 11/25/2026

Records stored in the breadcrumb table: 14,630,971

Records stored in the stopevent table: 641,419

Total records stored: **15,272,380**

Postgres Database size: **1.608 GB**

## Visualizations

TODO: add figures
