import requests
import json
from datetime import datetime, timedelta
import os


# This script performs a single api request for all locations, models and variables.
# The time used is the start of the current hour.
# To continuously fetch data every hour, you can use a cron job. For example:
# 50 * * * * /usr/bin/python3  ̃/fetch-weather-data.py
def write_to_disk(current_datetime, data):
    dirname = os.path.dirname(__file__)
    folder_path = os.path.join(dirname, "data", ".", current_datetime.strftime("%Y-%m-%d"))
    if not os.path.exists(folder_path):
        os.makedirs(folder_path)
    file_name = current_datetime.strftime("%Y-%m-%dT%H-%M-%S") + ".json"
    file_path = os.path.join(folder_path, file_name)
    with open(file_path, "w") as json_file:
        json.dump(data, json_file)


def fetch_data():
    headers = {'Accept': 'application/json'}

    url = "https://api.open-meteo.com/v1/forecast"

    models = ["ecmwf_aifs025", "bom_access_global", "gfs_seamless", "icon_seamless"]
    locations = [(46.1709, 8.7995),  # Locarno
                 (46.8043, 9.8372),  # Davos
                 (46.2274, 7.3556),  # Sion
                 (46.02, 7.7486),  # Zermatt
                 (46.8804, 8.6444),  # Altdorf
                 (45.9369, 7.8668),  # Dufourspitze
                 (47.5584, 7.5733),  # Basel
                 (47.3667, 8.55),  # Zürich
                 (46.9481, 7.4474),  # Bern
                 (46.2376, 6.1092)]  # Genf
    variables = ["temperature_2m", "relative_humidity_2m", "surface_pressure", "cloud_cover"]

    current_datetime = datetime.utcnow() + timedelta(hours=2)  # we are in timezone UTC+2
    start_time = (current_datetime - timedelta(hours=12)).strftime("%Y-%m-%dT%H:00")
    end_time = (current_datetime + timedelta(days=7)).strftime("%Y-%m-%dT%H:00")

    print("Fetching data...")

    params = {
        "models": models,
        "latitude": [loc[0] for loc in locations],
        "longitude": [loc[1] for loc in locations],
        "start_hour": start_time,
        "end_hour": end_time,
        "timezone": "Europe/Zurich",
        "hourly": variables
    }

    response = requests.get(url, headers=headers, params=params)

    if response.status_code == 200:
        data = response.json()
        write_to_disk(current_datetime, data)
        print("Successfully fetched and logged data!")
    else:
        print("Error:", response.status_code)
        exit(1)


if __name__ == "__main__":
    fetch_data()
