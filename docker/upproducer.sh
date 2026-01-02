#!/bin/bash
docker compose up -d dashboard-meta-init;
docker compose up -d spark-job-1 spark-job-2;
docker compose up -d --build producer1 producer2 producer3;