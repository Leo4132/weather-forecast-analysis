# Weather Forecast Analysis - DIS Workshop Project

## Data Source
We use the non-commercial weather API from [Open-Meteo](https://open-meteo.com/).

### Weather Variables
- Temperature (2 m)
- Relative Humidity(2 m)
- Surface Pressure
- Cloud Cover Total

### Models
- DWD ICON Seamless
	- 2 km - 11 km resolution
	- 15 min - 3 hourly
	- up to 8 days in future
- GFS Seamless (NOAA U.S.)
	- 13 km
	- Temporal: Hourly, 3-hourly after 120 hours
	- Update: Every 6 hours
- ECMWF AIFS
	- 25 km
	- 6 hours
- ACCESS-G (BOM Australia)
	- 15 km
	- temporal 1h
	- update 6h

### Locations

| Latitude  | Longitude | Location     |
|-----------|-----------|--------------|
| 46.1709   | 8.7995    | Locarno      |
| 46.8043   | 9.8372    | Davos        |
| 46.2274   | 7.3556    | Sion         |
| 46.02     | 7.7486    | Zermatt      |
| 46.8804   | 8.6444    | Altdorf      |
| 45.9369   | 7.8668    | Dufourspitze |
| 47.5584   | 7.5733    | Basel        |
| 47.3667   | 8.55      | Zürich       |
| 46.9481   | 7.4474    | Bern         |
| 46.2376   | 6.1092    | Genf         |


## Setup & Deployment
First, install all required Python packages using:

```bash
pip install -r requirements.txt
```

### Fetching Data
Run `fetch-weather-data.py` to retrieve the weather data for the last full hour from the API.  
The results are stored in sub-folders corresponding to the day.  
Use a job scheduler like cron job to run the script automatically once per hour.

### Streaming Recorded Data to Spark
Streaming data can be simulated using the script `stream-weather-data.py`.  
Make sure that the `directory` variable points to the stored data.  
This script starts a TCP server. When connected, it streams the results in chronological order with `DELAY_MS` milliseconds between two consecutive elements.

### Results Database
We use a PostgreSQL database to persistently store our results.

Our scripts expect the server to have a user `postgres` with password `dis_workshop` and database `workshop`.  
These values can of course be changed in `process-weather-data.py`. Just make sure that `DB_IP` is set to the address of the database server.

### Apache Spark
To run Spark in a fully distributed manner, we rely on YARN running on a Hadoop cluster.  
It is also necessary to download the correct JDBC PostgreSQL driver and place it in your home directory.  
Make sure that both the data streaming script and the results database are running before starting Spark.  
The Spark job is specified using PySpark in `process-weather-data.py`. It can be started with the correct options using

```shell
./data-processing/run-weather-forecast-analysis.sh
```

(starting the job deletes the previously existing results in the database).

### Data Visualization
We provide two notebooks for visualizing the results. The interactive version uses `ipywidgets` to be able to use dropdowns for customizing the plots.
We recommend VSCode or Jupyterlab to open the interactive version.

By default, the results are acquired by querying the results database. For this, the host address must be set correctly in the notebook.
Alternatively, one can also use an exported version of the results loaded from disk (`USE_LOCAL_DATA = True`). 

### Voila
We use [Voila](https://jupyter-tutorial.readthedocs.io/en/latest/dashboards/voila/index.html) to turn our interactive visualization notebook into a standalone application that can be opened in any web browser.  

Voila can either be deployed locally or in combination with a webserver like [nginx](https://voila.readthedocs.io/en/stable/deploy.html#running-voila-on-a-private-server).
To start Voila for the interactive visualization notebook, use

```bash
voila data-visualization/interactive_visualization.ipynb --no-browser
```

If Voila has trouble running all cells, it can help to downgrade to an older version (e.g. 0.4.0).
