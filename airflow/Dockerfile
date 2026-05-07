FROM apache/airflow:2.10.5-python3.10

COPY --chown=airflow:airflow requirements.txt /tmp/
RUN pip install --no-cache-dir -r /tmp/requirements.txt

COPY --chown=airflow:airflow scripts/entrypoint.sh /opt/airflow/scripts/
RUN chmod +x /opt/airflow/scripts/entrypoint.sh

# Add airflow user to docker group for docker-in-docker access
USER root
ARG DOCKER_GID=1001
RUN groupadd -f -g ${DOCKER_GID} docker && usermod -aG docker airflow
USER airflow
