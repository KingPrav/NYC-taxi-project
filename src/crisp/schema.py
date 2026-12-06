"""TLC file layout and the raw column names of each service.

The raw files change over time (column types drift between months, cbd_congestion_fee
only exists from 2025), so every month is read on its own and mapped onto one
standard schema before anything else happens. See crisp.clean.standardize.
"""

from __future__ import annotations

TLC_BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"

FILE_PREFIX = {
    "hvfhv": "fhvhv_tripdata",   # High Volume For-Hire Vehicles: Uber, Lyft
    "yellow": "yellow_tripdata",
}

SERVICES = tuple(FILE_PREFIX)

# Raw column name for each standard field. None means the service has no such column.
RAW_COLUMNS = {
    "hvfhv": {
        "pickup": "pickup_datetime",
        "dropoff": "dropoff_datetime",
        "pu_zone": "PULocationID",
        "do_zone": "DOLocationID",
        "miles": "trip_miles",
        "fare": "base_passenger_fare",
        "congestion_surcharge": "congestion_surcharge",
        "cbd_fee": "cbd_congestion_fee",
        "license": "hvfhs_license_num",
    },
    "yellow": {
        "pickup": "tpep_pickup_datetime",
        "dropoff": "tpep_dropoff_datetime",
        "pu_zone": "PULocationID",
        "do_zone": "DOLocationID",
        "miles": "trip_distance",
        "fare": "fare_amount",
        "congestion_surcharge": "congestion_surcharge",
        "cbd_fee": "cbd_congestion_fee",
        "license": None,
    },
}

# hvfhs_license_num values from the TLC data dictionary.
LICENSE_TO_COMPANY = {
    "HV0002": "juno",
    "HV0003": "uber",
    "HV0004": "via",
    "HV0005": "lyft",
}

# Valid taxi zones are 1-263. 264 is "Unknown" and 265 is "Outside of NYC".
MIN_ZONE = 1
MAX_ZONE = 263

# Columns of the cleaned table, in order. service/year/month are partition columns.
CLEAN_COLUMNS = [
    "company",
    "pickup_ts",
    "dropoff_ts",
    "pickup_date",
    "hour",
    "dow",
    "is_weekend",
    "pu_zone",
    "do_zone",
    "trip_miles",
    "duration_min",
    "speed_mph",
    "fare",
    "congestion_surcharge",
    "cbd_fee",
    "pu_crz",
    "do_crz",
    "crz_trip",
    "within_crz",
    "fee_charged",
    "post_toll",
    "service",
    "year",
    "month",
]

PARTITION_COLUMNS = ["service", "year", "month"]
