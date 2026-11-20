# One image, two targets.
#
#   runtime -- what the control plane and the worker both run from. Production
#              dependencies only, installed as a wheel, no source checkout, and
#              an unprivileged user.
#   test    -- the same image plus the dev dependencies, the test suite and the
#              scripts, so `make test` and `make verify` run against exactly the
#              code that ships.
#
# The dependency install is its own layer, keyed only on pyproject.toml, so
# editing source does not reinstall the dependency tree on every build.

# ---------------------------------------------------------------------------
FROM python:3.13-slim AS base

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    VIRTUAL_ENV=/opt/venv \
    PATH="/opt/venv/bin:$PATH"

WORKDIR /app

RUN python -m venv "$VIRTUAL_ENV"

# ---------------------------------------------------------------------------
# Production dependencies, cached independently of the source tree.
FROM base AS dependencies

COPY pyproject.toml ./
# An empty package tree and a placeholder README are enough for pip to resolve
# and install the dependency set; the real source arrives in a later stage.
RUN mkdir -p src/contracts src/broker src/telemetry src/controlplane src/worker \
 && touch src/contracts/__init__.py src/broker/__init__.py src/telemetry/__init__.py \
          src/controlplane/__init__.py src/worker/__init__.py \
 && printf 'placeholder\n' > README.md \
 && pip install --quiet --upgrade pip \
 && pip install --quiet .

# ---------------------------------------------------------------------------
# The dev tools, layered on top. A separate stage so pytest, ruff, mypy and
# bandit end up in the test image only -- they have no business in the image
# that runs in production.
FROM dependencies AS dev-dependencies

RUN pip install --quiet '.[dev]'

# ---------------------------------------------------------------------------
# Production image.
FROM base AS runtime

COPY --from=dependencies /opt/venv /opt/venv

COPY pyproject.toml README.md ./
COPY src ./src

# Install the project itself (not its dependencies, which are already present)
# so the packages are importable without a PYTHONPATH, then drop the source.
RUN pip install --quiet --no-deps . \
 && rm -rf src pyproject.toml

RUN useradd --create-home --uid 10001 --shell /usr/sbin/nologin app \
 && chown -R app:app /app
USER app

EXPOSE 8080

# Uses the liveness endpoint, which deliberately does not touch the database:
# a database blip should take the instance out of the load balancer, not
# restart it.
HEALTHCHECK --interval=5s --timeout=3s --start-period=10s --retries=12 \
    CMD ["python", "-c", "import urllib.request,sys;sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/healthz',timeout=2).status==200 else 1)"]

CMD ["python", "-m", "controlplane"]

# ---------------------------------------------------------------------------
# Test image: the shipped code, plus the things needed to check it.
FROM base AS test

COPY --from=dev-dependencies /opt/venv /opt/venv

COPY pyproject.toml README.md ./
COPY src ./src
COPY tests ./tests
COPY scripts ./scripts

# Editable, so coverage and tracebacks point at ./src rather than at a copy
# buried in site-packages.
RUN pip install --quiet --no-deps --editable .

CMD ["pytest"]
