FROM apache/airflow:3.4.0

# The pipeline gets its own virtualenv, separate from Airflow's Python,
# so the two sets of package versions can never clash.
COPY requirements.txt /tmp/requirements.txt
RUN python -m venv /home/airflow/pipeline-venv \
 && /home/airflow/pipeline-venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt