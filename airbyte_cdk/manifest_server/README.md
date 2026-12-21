# Manifest Server

An HTTP server for running Airbyte declarative connectors via their manifest files.

## Quick Start

### Installation

The manifest server is available as an extra dependency:

```bash
# Using Poetry (preferred)
poetry install --extras manifest-server

# Using pip
pip install airbyte-cdk[manifest-server]

# Using uv
uv pip install 'airbyte-cdk[manifest-server]'
```

### Running the Server

```bash
# Start the server (default port 8000)
manifest-server start

# Start on a specific port
manifest-server start --port 8080

# Or using Python module
python -m airbyte_cdk.manifest_server.cli.run start
```

The `/v1/manifest/*` routes reject every request until authentication is configured (see [Authentication](#authentication)). For local development without tokens, start the server with `AIRBYTE_MANIFEST_SERVER_ALLOW_UNAUTHENTICATED=true`.

The server will start on `http://localhost:8000` by default.

## API Endpoints

### `/v1/manifest/test_read`

Test reading from a specific stream in the manifest.

**POST** - Test stream reading with configurable limits for records, pages, and slices.

### `/v1/manifest/check`

Check configuration against a manifest.

**POST** - Validates connector configuration and returns success/failure status with message.

### `/v1/manifest/discover`

Discover streams from a manifest.

**POST** - Returns the catalog of available streams from the manifest.

### `/v1/manifest/resolve`

Resolve a manifest to its final configuration.

**POST** - Returns the resolved manifest without dynamic stream generation.

### `/v1/manifest/full_resolve`

Fully resolve a manifest including dynamic streams.

**POST** - Generates dynamic streams up to specified limits and includes them in the resolved manifest.

## Cloud outbound-request protection

When `AIRBYTE_EDITION` or the legacy `DEPLOYMENT_MODE` is `cloud`, the server
installs its outbound Requests filter during application startup. It rejects
non-HTTPS URLs, non-global IP addresses, configured destination suffixes, and
the exact Airbyte public service names maintained in the CDK. It also rejects
the known public DNS-rebinding services `1u.ms`, `nip.io`, and `sslip.io`. It
normalizes IDNA and trailing dots, checks CNAME targets through a TTL-aware DNS
cache, and rechecks every Requests redirect. A hostname not already in that
cache adds a CNAME lookup before connection setup.

For each request, the filter resolves and validates every candidate address,
then directs urllib3 to connect only to one of those validated numeric
addresses. The original hostname remains in place for TLS SNI and certificate
verification. This per-request address pinning prevents a later DNS answer from
changing the connection target after validation.

Deployments can add comma-separated destinations without replacing the built-in
manifest-server policy:

- `AIRBYTE_SSRF_DENY_HOSTS`: exact hostnames.
- `AIRBYTE_SSRF_DENY_HOST_SUFFIXES`: suffix apexes, matched on DNS-label boundaries.
- `AIRBYTE_SSRF_DENY_CIDRS`: IPv4 or IPv6 networks. Invalid values fail server startup.

Blocking known rebinding services is defense in depth, not the generic control:
an attacker can operate the same behavior on another domain. Address pinning is
the generic DNS-rebinding defense for Requests traffic. Pair it with network
egress policy or a validating egress proxy to cover other HTTP libraries and raw
sockets.

## Request context and log correlation

All five manifest endpoints accept an optional `context` object. Alongside
`workspace_id` and `project_id`, you can provide `request_id` and `connector_name`
to correlate server logs and Datadog span tags:

```json
{"context": {"request_id": "abc", "connector_name": "source-foo"}}
```

Each new field accepts 1–128 characters: letters, digits, `.`, `_`, `:`, `/`, and
`-`. Omit a field or set it to `null` to leave it unset. Empty or invalid values
return HTTP 422. Logs emitted in the request's execution context include the
fields that are set, for example:

```text
[request_id=abc connector_name=source-foo] Check succeeded
```

API responses are unchanged; the prefix appears only in server stdout. Logs
without request context are unchanged. Worker-thread logs from concurrent
partition reads in `test_read` (such as HTTP error/retry lines) and uvicorn
access/traceback lines are not prefixed.

## Custom Components

The manifest server supports custom Python components, but this feature is **disabled by default** for security reasons.

### Enabling Custom Components

To allow custom Python components in your manifest files, set the environment variable:

```bash
export AIRBYTE_ENABLE_UNSAFE_CODE=true
```

## Authentication

The manifest server requires JWT bearer token authentication by default:

### Configuration

Set the environment variable to enable authentication:

```bash
export AB_MANIFEST_SERVER_JWT_SIGNATURE_SECRET="a-key-only-the-manifest-server-and-its-callers-hold"
```

`AB_JWT_SIGNATURE_SECRET`, the key shared by Airbyte services, is used when
`AB_MANIFEST_SERVER_JWT_SIGNATURE_SECRET` is not set.

### Usage

When authentication is enabled, include a valid JWT token in the Authorization header:

```bash
curl -H "Authorization: Bearer <your-jwt-token>" \
  http://localhost:8000/v1/manifest/test_read
```

### Behavior

- **Without a signing key**: All `/v1/manifest/*` requests are rejected with `503`. `/health` and `/capabilities` stay open, so liveness and readiness probes do not catch a missing key
- **Without a signing key and with `AIRBYTE_MANIFEST_SERVER_ALLOW_UNAUTHENTICATED=true`**: All `/v1/manifest/*` requests pass through (local development only)
- **With a signing key**: Requires a valid HS256 JWT bearer token with an `exp` claim. A token whose `aud` claim does not include `airbyte-manifest-server` is rejected. Set `AB_MANIFEST_SERVER_JWT_REQUIRE_AUDIENCE=true` to also reject tokens without an `aud` claim. The key is used exactly as set, including any surrounding whitespace.

## OpenAPI Specification

The manifest server provides an OpenAPI specification for API client generation:

### Generating the OpenAPI Spec

```bash
# Generate OpenAPI YAML (default location)
manifest-server generate-openapi

# Generate to custom location
manifest-server generate-openapi --output /path/to/openapi.yaml
```

The generated OpenAPI specification is consumed by other applications and tools to:

- Generate API clients in various programming languages
- Create SDK bindings for the manifest server
- Provide API documentation and validation
- Enable integration with API development tools

### Interactive API Documentation

When running, interactive API documentation is available at:

- Swagger UI: `http://localhost:8000/docs`
- ReDoc: `http://localhost:8000/redoc`

## Testing

Run the manifest server tests from the repository root:

```bash
# Run all manifest server tests
poetry run pytest unit_tests/manifest_server/ -v
```

## Docker

The manifest server can be containerized using the included Dockerfile. Build from the repository root:

```bash
# Build from repository root (not from manifest_server subdirectory)
docker build -f airbyte_cdk/manifest_server/Dockerfile -t manifest-server .

# Run the container
docker run -p 8080:8080 manifest-server
```

Note: The container runs on port 8080 by default.

## Datadog APM

The manifest server supports Datadog APM tracing for monitoring and observability:

### Configuration

To enable Datadog tracing, set the environment variable:

```bash
export DD_ENABLED=true
```

This requires the `ddtrace` dependency, which is included in the `manifest-server` extra. For additional configuration options via environment variables, see [ddtrace configuration](https://ddtrace.readthedocs.io/en/stable/configuration.html).

### Usage

```bash
# Run with Datadog tracing enabled
DD_ENABLED=true manifest-server start
```

## Manifest operation limits

Manifest Server runs test reads, checks, discovery, and full manifest resolution in
supervised processes. The server stops expired operations, reaps their workers, and
removes their temporary files. Configure the limits before starting the server.

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `AIRBYTE_MANIFEST_SERVER_OPERATION_TIMEOUT_SECONDS` | 295 | Maximum execution time for a manifest operation, in seconds. |
| `AIRBYTE_MANIFEST_SERVER_CHECK_TIMEOUT_SECONDS` | 55 | Execution time for connection checks, capped by the operation timeout. |
| `AIRBYTE_MANIFEST_SERVER_MAX_ACTIVE_OPERATIONS` | 4 | Maximum active manifest operations per server process. |

The server returns HTTP 503 with `Retry-After` when every slot is busy. Set the
execution time below the caller's timeout to leave time for cleanup and the
response. Input and result messages between the server and a worker are limited
to 32 MiB.
