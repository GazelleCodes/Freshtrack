# Airflow 3.3.2 + the Python packages the FreshTrack steps need.
FROM apache/airflow:3.3.2
COPY requirements.txt /requirements.txt
# Pinning apache-airflow stops pip from accidentally up- or downgrading Airflow itself.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt