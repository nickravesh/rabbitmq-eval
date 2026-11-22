# Deviations from implementation-plan.md

## DEV-001: Standard Tab Indentation in Makefile
- **Plan Section**: §3.5 Makefile specifies `.RECIPEPREFIX := >`.
- **Departure**: Standard ASCII tab characters (`\t`) used for recipes instead of `>`.
- **Rationale**: Host environment uses Apple macOS default GNU Make 3.81. The `.RECIPEPREFIX` variable was only introduced in GNU Make 3.82 and causes syntax errors (`missing separator`) under Make 3.81. Using standard tabs preserves full compatibility across all Unix systems while executing the exact recipes specified in the plan.

## DEV-002: Inclusion of `curl` and `procps` in `docker/bench.Dockerfile`
- **Plan Section**: §3.2 and §3.6 items 5, 8 specify querying RabbitMQ management API and metrics endpoints from inside the bench container via `curl`.
- **Departure**: Installed `curl` and `procps` via Debian package manager in `docker/bench.Dockerfile`.
- **Rationale**: The official Debian trixie slim image (`python:3.15.2-slim-trixie`) does not include `curl` in its base layer. Installing `curl` ensures that all Phase 0 acceptance verification commands execute reliably.

## DEV-003: RabbitMQ Quorum Queue Dashboard Upstream Name
- **Plan Section**: §3.3 fetch_dashboards.sh downloads the 3 official RabbitMQ dashboards.
- **Departure**: Upstream v4.4.1 naming for quorum queue dashboard is `RabbitMQ-Quorum-Queues-Raft.json` (saved as `RabbitMQ-Quorum-Queues.json`).
- **Rationale**: In RabbitMQ 4.4.1, the upstream repository named the quorum queue dashboard `RabbitMQ-Quorum-Queues-Raft.json`. Downloading from this exact URL ensures the official dashboard is fetched without 404 errors.
