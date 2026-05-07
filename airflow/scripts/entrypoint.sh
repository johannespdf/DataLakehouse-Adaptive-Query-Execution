#!/usr/bin/env bash
set -e

# Only run db migrate and create user if first argument is "init"
if [ "$1" = "init" ]; then
    airflow db migrate

    airflow users create \
        --username admin \
        --firstname Admin \
        --lastname Admin \
        --role Admin \
        --email admin@example.com \
        --password admin \
        || true

    exit 0
fi

exec airflow "$@"
