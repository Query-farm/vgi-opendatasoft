<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query Any Opendatasoft Open-Data Portal in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-opendatasoft/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-opendatasoft/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-opendatasoft/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-opendatasoft?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/opendatasoft/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-opendatasoft</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

Hundreds of cities, regions and utilities publish open data on
[Opendatasoft (Huwise)](https://www.opendatasoft.com): Paris (`opendata.paris.fr`),
`public.opendatasoft.com`, the `data.opendatasoft.com` hub with ~100,000 datasets, and many more.
This [VGI](https://query.farm/vgi) worker turns any of them into SQL: search the catalog, read
records with real column types, and let the portal do the filtering, sorting and aggregating
through its own query language, **ODSQL**. No API key is needed for public data.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/opendatasoft/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'opendatasoft' AS opendatasoft (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-opendatasoft@v0.2.0 vgi-opendatasoft-worker'
);

-- The ten most prolific publishers on the Paris open-data portal
SELECT publisher, count(*) AS datasets, sum(records_count) AS records
FROM opendatasoft.main.datasets('opendata.paris.fr')
GROUP BY publisher
ORDER BY datasets DESC
LIMIT 10;

-- Recently updated population datasets with more than 1,000 records
SELECT dataset_id, title, records_count
FROM opendatasoft.main.datasets(
  'public.opendatasoft.com',
  q := 'population'
)
WHERE modified >= TIMESTAMPTZ '2025-01-01' AND records_count > 1000
ORDER BY records_count DESC;

-- The columns of the Paris arrondissements dataset and their types
SELECT name, label, ods_type, duckdb_type
FROM opendatasoft.main.fields('opendata.paris.fr', 'arrondissements')
ORDER BY position;
```

## Private datasets (API keys)

Create a key in the portal's account settings and store it as a DuckDB secret **scoped to the
portal**. The key is sent as `Authorization: Apikey ...` only to portals whose URL starts with the
secret's `SCOPE`; an unscoped `opendatasoft` secret is ignored, so a key is never sent to the
wrong portal. Keys never appear in URLs, logs or scan state, and `duckdb_secrets()` redacts them.

```sql
CREATE SECRET paris_key (TYPE opendatasoft, APIKEY 'your-key', SCOPE 'https://data.example.com');
SELECT count(*) FROM opendatasoft.main.records('data.example.com', 'my-private-dataset');
```

Requests time out after 60 s; HTTP 429 and 5xx are retried up to 5 times with backoff that
honours `Retry-After`.

## Documentation

- **[Orchard: Query Any Opendatasoft Open-Data Portal](https://query.farm/products/orchard/connectors/opendatasoft/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/opendatasoft/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```bash
make check                     # ruff, mypy, pydoclint, pytest, SQL tests, vgi-lint
make test-sql TRANSPORT=stdio  # one SQL lane
make lint-explain              # vgi-lint with the examples run against the live portals
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
