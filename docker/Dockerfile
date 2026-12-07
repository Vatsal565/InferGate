# One image, several entrypoints (gateway, worker, jobrunner, usage-sink).
FROM python:3.11-slim AS build
WORKDIR /app
RUN pip install --no-cache-dir uv
COPY pyproject.toml ./
COPY infergate ./infergate
RUN uv venv /venv && VIRTUAL_ENV=/venv uv pip install --no-cache .

FROM python:3.11-slim
RUN useradd --create-home --uid 10001 app
COPY --from=build /venv /venv
COPY scripts /app/scripts
WORKDIR /app
ENV PATH=/venv/bin:$PATH PYTHONUNBUFFERED=1
USER app
EXPOSE 8080 50051
CMD ["uvicorn", "infergate.gateway.app:app", "--host", "0.0.0.0", "--port", "8080", "--no-access-log"]
