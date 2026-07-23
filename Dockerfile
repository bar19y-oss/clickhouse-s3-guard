# ClickHouse S3 Guard image.
# Built once on an internet-connected host; shipped as a .tar for `docker load`
# into an air-gapped registry. All Python dependencies are baked in.
FROM python:3.11-slim

# ---- dependencies (own layer for cache efficiency) --------------------------
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && rm /tmp/requirements.txt

# ---- application ------------------------------------------------------------
WORKDIR /app
COPY app/ /app/app/

# OpenShift runs the container with a random UID in the root (0) group.
# Make the app tree group-readable/traversable so any UID can import it.
RUN chgrp -R 0 /app && chmod -R g=u /app

# Non-root by default (overridden by OpenShift's arbitrary UID). Never root.
USER 1001

EXPOSE 8080
ENTRYPOINT ["python", "-m", "app.main"]
CMD ["--config", "/etc/s3guard/config.yaml"]
