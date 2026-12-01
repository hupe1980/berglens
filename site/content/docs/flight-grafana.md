+++
title = "Flight SQL, ADBC and Grafana"
description = "Query berglens from pandas, Polars, notebooks and BI tools over Arrow Flight SQL and ADBC, and build Grafana dashboards on its HTTP API — with per-user identity and restrictions."
weight = 13
+++

## Arrow Flight SQL

Turn it on with `[flight] listen = "127.0.0.1:32010"`. Every call carries
`authorization: Bearer …` and gets a fresh session for that caller: same identity modes, same
restrictions, read-only statements, the memory budget, and a root operator that stops the call past
`budget.timeout` or `budget.rows` (Flight has no channel for a truncation notice, so the call fails —
add `LIMIT`).

```python
import adbc_driver_flightsql.dbapi as flight_sql

conn = flight_sql.connect(
    "grpc://127.0.0.1:32010",
    db_kwargs={"adbc.flight.sql.authorization_header": f"Bearer {token}"},
)
df = conn.cursor().execute("select region, sum(amount) from sales.orders group by 1").fetch_df()
```

Terminate TLS in front of the gRPC port, as for HTTP.

## Grafana

Grafana's generic Flight SQL data source is deprecated, so use the
[Infinity](https://grafana.com/grafana/plugins/yesoreyeram-infinity-datasource/) data source against
berglens's HTTP API:

- **URL** `http://berglens:7070/v1/query`, **method** `POST`
- **Body** `{"sql": "select date_trunc('hour', ts) as time, count(*) as n from app.events group by 1 order by 1"}`
- **Header** `Authorization: Bearer <token>` (a service token, or the viewer's token)
- **Rows** `rows`, **columns** from `columns`

Each panel sees what that token may see. A native Postgres-wire endpoint is planned.
