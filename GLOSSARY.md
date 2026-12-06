# NYC HVFHV Rideshare Platform

Real-time and batch analytics platform for NYC High-Volume For-Hire Vehicle (HVFHV) rideshare operations, supporting zone-level demand monitoring and wait-time / travel-time prediction.

## Language

**Ride Request**:
A rider's submission to the app asking for a pickup at a `request_datetime`, used at inference time to predict wait time and travel time.
_Avoid_: Trip, booking

**Trip Event**:
A recorded HVFHV ride observation entering the streaming pipeline, uniquely identified by `trip_id` and anchored to its pickup zone and **Event Time**.
_Avoid_: Ride request, log row

**Event Time**:
The `pickup_datetime` of a **Trip Event**, representing when the ride actually began rather than when the event reached the pipeline.
_Avoid_: Processing time, ingestion time, request time

**Zone Window**:
A fixed 15-minute **Event Time** bucket grouped by pickup zone (`PULocationID`) for aggregating live rideshare metrics.
_Avoid_: Batch window, dropoff window

**Late Arrival**:
A **Trip Event** whose **Event Time** falls behind the pipeline's current watermark yet still arrives within the 15-minute grace period, so it updates its **Zone Window**.
_Avoid_: Delayed job, expired event

**Expired Event**:
A **Trip Event** that arrives past both its **Zone Window** end and the 15-minute grace period, so it is excluded from window aggregates and routed to a dead-letter stream.
_Avoid_: Late arrival, dropped trip

**Duplicate Retry**:
A repeated delivery of an already-seen **Trip Event** carrying the same `trip_id`, which must be suppressed so it is counted only once.
_Avoid_: Retry job, late arrival
