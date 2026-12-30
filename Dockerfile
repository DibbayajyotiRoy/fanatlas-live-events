FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.9 /uv /bin/uv
WORKDIR /srv
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev
COPY schema.sql feed.txt ./
COPY app app
RUN useradd --system --no-create-home app
USER app
# inside a container the published port needs every interface; on a host the default is local only
ENV HOST=0.0.0.0
CMD [".venv/bin/python", "-m", "app.serve"]
