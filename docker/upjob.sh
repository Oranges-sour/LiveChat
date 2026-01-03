#!/bin/bash

docker compose up -d spark-job-1 spark-job-2 spark-job-3;
docker compose up -d dashboard-meta-init;