# Prerequisites

Check these before you deploy. Deploy steps are in the [README](../README.md).

## Before you deploy

- The UC catalog already exists.
- The Databricks CLI is authenticated to your workspace.
- You can create jobs, SQL warehouses, Apps, and Lakebase projects.
- A CARTO basemap API key in a `.env` file. Required: the initializer fails without it, and the map is watermarked "API KEY REQUIRED" without a valid key.
  1. Get a key at [carto.com/basemaps/apikey](https://carto.com/basemaps/apikey) and restrict it to your app's domain. Free use has a monthly tile limit, so check CARTO's current terms.
  2. Copy `.env.example` to `.env` next to `databricks.yml` and set `CARTO_BASEMAP_KEY=<your key>`.
  3. `databricks bundle deploy` syncs it to your workspace folder, and the initializer passes the key to the app.
- Optional: enable Lakehouse RT in the workspace if you want to use it. The demo works without it.

## What each demo needs

| Demo | Needs | Optional |
| --- | --- | --- |
| 1. Survive the hour | Lakebase, Lakebase CDF, synced tables | LTAP Direct Writes (faster history load) |
| 2. Don't get this lucky twice | Unity Gateway `command-agent` (the initializer creates it) | Omnigent + Sandbox for the live `agent.py` edit; Genie Code |
| 3. Meet people where they work | The dashboard (ships with the bundle) | Genie for execs |

Reyden / Lakehouse//RT is talk track only. The deploy doesn't need it.

## Preview features

If a feature is missing in your workspace, check the Previews page or ask your admin.

- [LTAP overview](https://docs.databricks.com/aws/en/oltp/projects/ltap-overview): LTAP Direct Writes
- [Lakebase CDF](https://docs.databricks.com/aws/en/oltp/projects/lakebase-cdf)
- [Omnigent quickstart](https://docs.databricks.com/aws/en/omnigent/quickstart) and [Databricks Sandbox](https://docs.databricks.com/aws/en/compute/serverless/sandbox). Don't use Sandbox in a workspace with serverless egress control (SEG) enabled.

## Check it works

After `databricks bundle run caspers`:

1. Open the app, start a city, and confirm orders appear on the map.
2. A few minutes later, run this in the `{catalog}-ops` warehouse:

```sql
SELECT COUNT(*) FROM your_catalog.lakebase.lb_orders_history;
```

If the count is zero, the CDF history table isn't populated yet. Wait a few
minutes and run it again.
