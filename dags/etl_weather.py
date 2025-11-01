
from airflow import DAG

# We need to read from api to get weather data we need hooks to read http requests
from airflow.providers.http.hooks.http import HttpHook

# We need to write to a database so we need PostgresHook to push data into Postgres sql 
from airflow.providers.postgres.hooks.postgres import PostgresHook

from airflow.decorators import task
import pendulum

DEFAULT_LATITUDE = '28.6448'
DEFAULT_LONGITUDE = '77.2167'

# Postgres connection id
POSTGRES_CONN_ID = 'postgres_default'
API_CONN_ID = 'open_meteo_api'

default_args = {
    'owner': 'airflow',
    # Use pendulum for a timezone-aware start_date
    'start_date': pendulum.now('UTC').subtract(days=1)
}


## Dag 

with DAG(dag_id='etl_weather_dag',
            default_args=default_args,
            schedule='@daily',
            catchup=False,
            ) as dag:

    @task 
    def extract_weather_data(**context):
        """ Extract weather data from open-meteo api using Airflow Connection. Accepts latitude/longitude from DAG run config if provided."""
        # Get latitude/longitude from dag_run.conf if present, else use defaults
        dag_run = context.get('dag_run')
        conf = getattr(dag_run, 'conf', {}) if dag_run else {}
        latitude = conf.get('latitude', DEFAULT_LATITUDE)
        longitude = conf.get('longitude', DEFAULT_LONGITUDE)

        http_hook = HttpHook(http_conn_id=API_CONN_ID, method='GET')
        endpoint = f"/v1/forecast?latitude={latitude}&longitude={longitude}&current_weather=true"
        response = http_hook.run(endpoint)
        if response.status_code == 200:
            return response.json()
        else:
            raise Exception(f"Failed to fetch data: {response.status_code}")



    @task 
    def transform_weather_data(weather_data):
        """ Transform the extracted weather data to get relevant fields """
        current_weather = weather_data['current_weather']
        transformed_data = {
            'latitude': weather_data.get('latitude', DEFAULT_LATITUDE),
            'longitude': weather_data.get('longitude', DEFAULT_LONGITUDE),
            'temperature': current_weather['temperature'],
            'windspeed': current_weather['windspeed'],
            'winddirection': current_weather['winddirection'],
            'weathercode': current_weather['weathercode'],
            'time': current_weather['time']
        }
        return transformed_data


    @task 
    def load_weather_data(transformed_data):
        """ Load the transformed weather data into Postgres database """
        pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

        create_table_sql = """
        CREATE TABLE IF NOT EXISTS weather_data (
            id SERIAL PRIMARY KEY,
            latitude FLOAT,
            longitude FLOAT,
            temperature FLOAT,
            windspeed FLOAT,
            winddirection FLOAT,
            weathercode INTEGER,
            time TIMESTAMP
        );
        """

        insert_sql = """
        INSERT INTO weather_data (latitude, longitude, temperature, windspeed, winddirection, weathercode, time)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        """

        # Acquire a DB connection and cursor from the hook
        conn = pg_hook.get_conn()
        cursor = conn.cursor()

        try:
            # Ensure table exists
            cursor.execute(create_table_sql)

            # Insert data into weather_data table
            cursor.execute(
                insert_sql,
                (
                    transformed_data['latitude'],
                    transformed_data['longitude'],
                    transformed_data['temperature'],
                    transformed_data['windspeed'],
                    transformed_data['winddirection'],
                    transformed_data['weathercode'],
                    transformed_data['time'],
                ),
            )

            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            cursor.close()

        return True


    ## Define the ETL pipeline
    weather_data = extract_weather_data()
    transformed_data = transform_weather_data(weather_data)
    load_weather_data(transformed_data) 
