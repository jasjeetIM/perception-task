FROM intel/dlstreamer-pipeline-server:latest

# Create the pipeline root directory that __main__.py hard-codes to /var/cache/pipeline_root
# and hand ownership to the service user so the process can write to it at runtime.
USER root
RUN mkdir -p /var/cache/pipeline_root && \
    chown intelmicroserviceuser:intelmicroserviceuser /var/cache/pipeline_root

USER intelmicroserviceuser

# Replace the default config.json with our video_analytics pipeline definition
COPY --chown=intelmicroserviceuser:intelmicroserviceuser config.json /home/pipeline-server/config.json

COPY --chown=intelmicroserviceuser:intelmicroserviceuser extensions/ /home/pipeline-server/extensions/

ENV PIPELINE_SERVER_EXTENSIONS_PATH=/home/pipeline-server/extensions

EXPOSE 8554
