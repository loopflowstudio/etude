FROM python:3.12-slim-trixie AS build

COPY --from=ghcr.io/astral-sh/uv:0.9.22 /uv /usr/local/bin/uv
ENV UV_PROJECT_ENVIRONMENT=/opt/etude \
    UV_PYTHON_DOWNLOADS=never
WORKDIR /build
COPY LICENSE README.md pyproject.toml uv.lock ./
COPY src/ src/
RUN uv sync --frozen --no-dev --no-editable --extra server

FROM python:3.12-slim-trixie

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates libpq5 openssh-client \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --uid 10001 etude
COPY --from=build /opt/etude /opt/etude
ENV PATH="/opt/etude/bin:$PATH" \
    PSYCOPG_IMPL=python \
    PYTHONUNBUFFERED=1
USER etude
WORKDIR /home/etude
CMD ["etude", "server", "run", "--host", "0.0.0.0", "--port", "8765"]
