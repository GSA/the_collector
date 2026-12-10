# syntax=docker/dockerfile:1
# Generic, non-root image for The Collector. No profile, credential, or customer data is baked in:
# the manifest, secrets, and volumes are supplied at run time (see README "Containers").
ARG PYTHON_IMAGE=python:3.14-slim

FROM ${PYTHON_IMAGE} AS build
WORKDIR /src
COPY pyproject.toml README.md LICENSE.md ./
COPY src ./src
RUN pip wheel --no-cache-dir --no-deps --wheel-dir /wheels .

FROM ${PYTHON_IMAGE}
# Share these with the Librarian intake container so both own the handoff volume identically.
ARG COLLECTOR_UID=10001
ARG COLLECTOR_GID=10001

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    COLLECTOR_INSTANCE_ROOT=/var/lib/collector \
    COLLECTOR_HANDOFF_ROOT=/mnt/intake-handoff \
    COLLECTOR_CONFIG_DIR=/run/secrets/collector

RUN --mount=type=bind,from=build,source=/wheels,target=/wheels \
    pip install --no-cache-dir --no-index --find-links=/wheels the-collector \
    && groupadd --system --gid "${COLLECTOR_GID}" collector \
    && useradd --system --uid "${COLLECTOR_UID}" --gid "${COLLECTOR_GID}" --no-create-home \
        --home-dir /var/lib/collector --shell /usr/sbin/nologin collector \
    && install -d -m 0700 -o "${COLLECTOR_UID}" -g "${COLLECTOR_GID}" /var/lib/collector /mnt/intake-handoff

VOLUME ["/var/lib/collector", "/mnt/intake-handoff"]
USER ${COLLECTOR_UID}:${COLLECTOR_GID}
WORKDIR /var/lib/collector

# Modes: bootstrap | once (default) | loop | verify | any `collector` subcommand.
ENTRYPOINT ["collector-container"]
CMD ["once"]
