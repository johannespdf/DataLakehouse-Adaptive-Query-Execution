#!/bin/bash
set -e

DATA_DIR="./data"
mkdir -p "$DATA_DIR"

echo "Downloading sample data to $DATA_DIR..."

curl -L "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2021-04.parquet" -o "$DATA_DIR/yellow_tripdata_2021-04.parquet"
curl -L "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2021-05.parquet" -o "$DATA_DIR/yellow_tripdata_2021-05.parquet"
curl -L "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2021-06.parquet" -o "$DATA_DIR/yellow_tripdata_2021-06.parquet"
curl -L "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2021-07.parquet" -o "$DATA_DIR/yellow_tripdata_2021-07.parquet"
curl -L "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2021-08.parquet" -o "$DATA_DIR/yellow_tripdata_2021-08.parquet"
curl -L "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2021-09.parquet" -o "$DATA_DIR/yellow_tripdata_2021-09.parquet"

echo "Done. Files:"
ls -lh "$DATA_DIR/"
