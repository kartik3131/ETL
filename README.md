Overview
========

Welcome to ETL Pipeline !

About Project 
===============
This DAG fetches weather data from the Open-Meteo API and stores it in a PostgreSQL database.

Default Location: New Delhi, India (28.6448°N, 77.2167°E)

To trigger the DAG with custom coordinates:
----------------------------------------
1. Go to the Airflow UI
2. Find the DAG 'etl_weather_dag'
3. Click on "Trigger DAG w/ config"
4. Enter the JSON configuration in the following format:

{
    "latitude": "28.6448",
    "longitude": "77.2167"
}

Example Locations:
----------------
1. New Delhi, India:
{
    "latitude": "28.6448",
    "longitude": "77.2167"
}

2. New York, USA:
{
    "latitude": "40.7128",
    "longitude": "-74.0060"
}

3. London, UK:
{
    "latitude": "51.5074",
    "longitude": "-0.1278"
}

Note: If no coordinates are provided, the DAG will use the default location (New Delhi).
"""



Project Contents
================

Your Astro project contains the following files and folders:

- dags: This folder contains the Python files for your Airflow DAGs. 
- Dockerfile: This file contains a versioned Astro Runtime Docker image that provides a differentiated Airflow experience. If you want to execute other commands or overrides at runtime, specify them here.
- include: This folder contains any additional files that you want to include as part of your project. It is empty by default.
- packages.txt: Install OS-level packages needed for your project by adding them to this file. It is empty by default.
- requirements.txt: Install Python packages needed for your project by adding them to this file. It is empty by default.
- plugins: Add custom or community plugins for your project to this file. It is empty by default.
- airflow_settings.yaml: Use this local-only file to specify Airflow Connections, Variables, and Pools instead of entering them in the Airflow UI as you develop DAGs in this project.

Deploy Your Project Locally
===========================

Start Airflow on your local machine by running 'astro dev start'.

This command will spin up five Docker containers on your machine, each for a different Airflow component:

- Postgres: Airflow's Metadata Database
- Scheduler: The Airflow component responsible for monitoring and triggering tasks
- DAG Processor: The Airflow component responsible for parsing DAGs
- API Server: The Airflow component responsible for serving the Airflow UI and API
- Triggerer: The Airflow component responsible for triggering deferred tasks

When all five containers are ready the command will open the browser to the Airflow UI at http://localhost:8080/. You should also be able to access your Postgres Database at 'localhost:5432/postgres' with username 'postgres' and password 'postgres'.


