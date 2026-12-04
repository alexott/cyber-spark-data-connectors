# Custom data sources/sinks for Cybersecurity-related work

Based on [PySpark DataSource API](https://spark.apache.org/docs/preview/api/python/user_guide/sql/python_data_source.html) available with Spark 4 & [DBR 15.3+](https://docs.databricks.com/en/pyspark/datasources.html).  See [blog post](https://alexott.blogspot.com/2024/11/spark-custom-data-sources-and-sinks-for.html) for more details about implementation.

- [Custom data sources/sinks for Cybersecurity-related work](#custom-data-sourcessinks-for-cybersecurity-related-work)
  - [Available data sources](#available-data-sources)
    - [Splunk data source](#splunk-data-source)
      - [Writing to Splunk](#writing-to-splunk)
      - [Writing to CrowdStrike Falcon Next-Gen SIEM](#writing-to-crowdstrike-falcon-next-gen-siem)
      - [Reading from Splunk](#reading-from-splunk)
        - [Batch Read](#batch-read)
        - [Streaming Read](#streaming-read)
    - [Microsoft Sentinel / Azure Monitor](#microsoft-sentinel--azure-monitor)
      - [Authentication Requirements](#authentication-requirements)
      - [Writing to Microsoft Sentinel / Azure Monitor](#writing-to-microsoft-sentinel--azure-monitor)
      - [Reading from Microsoft Sentinel / Azure Monitor](#reading-from-microsoft-sentinel--azure-monitor)
        - [Batch Read](#batch-read-1)
        - [Streaming Read](#streaming-read-1)
    - [Databricks Lakewatch alerts](#databricks-lakewatch-alerts)
      - [Authentication](#authentication)
      - [Batch Read](#batch-read-2)
      - [Streaming Read](#streaming-read-2)
    - [Simple REST API](#simple-rest-api)
  - [Installation](#installation)
  - [Building](#building)
  - [References](#references)

## Available data sources

> [!NOTE]
> Most of these data sources/sinks are designed to work with relatively small amounts of data - alerts, etc.  If you need to read or write huge amounts of data, use native export/import functionality of corresponding external system.

### Splunk data source

This data source supports both reading from and writing to [Splunk](https://www.splunk.com/) - both batch and streaming modes. Registered data source name is `splunk`.

#### Writing to Splunk

By default, this data source will put all columns into the `event` object and send it to Splunk together with metadata (`index`, `source`, ...).  This behavior could be changed by providing `single_event_column` option to specify which string column should be used as the single value of `event`.

Batch write usage:

```python
from cyber_connectors import *
spark.dataSource.register(SplunkDataSource)

df = spark.range(10)
df.write.format("splunk").mode("overwrite") \
  .option("url", "http://localhost:8088/services/collector/event") \
  .option("token", "...").save()
```

Streaming write usage:

```python
from cyber_connectors import *
spark.dataSource.register(SplunkDataSource)

dir_name = "tests/samples/json/"
bdf = spark.read.format("json").load(dir_name)  # to infer schema - not use in the prod!

sdf = spark.readStream.format("json").schema(bdf.schema).load(dir_name)

stream_options = {
  "url": "http://localhost:8088/services/collector/event",
  "token": "....",
  "source": "zeek",
  "index": "zeek",
  "host": "my_host",
  "time_column": "ts",
  "checkpointLocation": "/tmp/splunk-checkpoint/"
}
stream = sdf.writeStream.format("splunk") \
  .trigger(availableNow=True) \
  .options(**stream_options).start()
```

Supported write options:

- `url` (string, required) - URL of the Splunk HTTP Event Collector (HEC) endpoint to send data to.  For example, `http://localhost:8088/collector/services/event`.
- `token` (string, required) - HEC token to [authenticate to HEC endpoint](https://docs.splunk.com/Documentation/Splunk/9.3.1/Data/FormateventsforHTTPEventCollector#HTTP_authentication).
- `index` (string, optional) - name of the Splunk index to send data to.  If omitted, the default index configured for HEC endpoint is used.
- `source` (string, optional) - the source value to assign to the event data.
- `host` (string, optional) - the host value to assign to the event data.
- `sourcetype` (string, optional, default: `_json`) - the sourcetype value to assign to the event data. 
- `single_event_column` (string, optional) - specify which string column will be used as `event` payload.  Typically this is used to ingest log files content.
- `time_column` (string, optional) - specify which column to use as event time value (the `time` value in Splunk payload).  Supported data types: `timestamp`, `float`, `int`, `long` (`float`/`int`/`long` values are treated as seconds since epoch).  If not specified, current timestamp will be used.
- `indexed_fields` (string, optional) - comma-separated list of string columns to be [indexed in the ingestion time](http://docs.splunk.com/Documentation/Splunk/9.3.1/Data/IFXandHEC).
- `remove_indexed_fields` (boolean, optional, default: `false`) - if indexed fields should be removed from the `event` object.
- `batch_size` (int. optional, default: 50) - the size of the buffer to collect payload before sending to Splunk.
- `max_payload_bytes` (int, optional, default: 0 = no limit) - also send the buffer before the request body becomes larger than this number of bytes.  Use it to stay below the HEC `max_content_length` limit when events are large.
- `remove_time_column` (boolean, optional, default: `false`) - remove the `time_column` from the `event` object (the value is still sent as HEC `time`).
- `host_column` (string, optional) - column with the host value for each event.  If the value is null, `host` is used.
- `source_column` (string, optional) - column with the source value for each event.  If the value is null, `source` is used.
- `use_ack` (boolean, optional, default: `false`) - use [HEC indexer acknowledgement](https://docs.splunk.com/Documentation/Splunk/latest/Data/AboutHECIDXAck): send a channel ID with each request, and finish the write only after Splunk confirms that all requests are indexed.  The HEC token must have indexer acknowledgement enabled, and `url` must contain `/services/collector`.
- `ack_timeout` (float, optional, default: 300) - seconds to wait for all acknowledgements before the write fails.
- `ack_poll_interval` (float, optional, default: 2) - seconds between acknowledgement checks.
- `verify_ssl` (string, optional, default: `true`) - TLS certificate verification of the HEC endpoint: `true`, `false` (for example, for a self-signed certificate in a test setup), or a path to a CA bundle file.
- `auth_scheme` (string, optional, default: `Splunk`) - scheme of the `Authorization` header that carries the HEC token: `Splunk` (`Authorization: Splunk <token>`) or `Bearer` (`Authorization: Bearer <token>`).  Use `Bearer` for HEC endpoints that expect it, such as CrowdStrike Falcon Next-Gen SIEM and Falcon LogScale.

Nested columns (structs, arrays of structs) are sent as JSON objects.  If Splunk returns an error status (for example, an invalid token or index), the write fails with the Splunk response text, so a streaming query does not move its checkpoint past data that was not sent.  Delivery is at-least-once: a retried task or micro-batch can send the same events again.

#### Writing to CrowdStrike Falcon Next-Gen SIEM

[Falcon Next-Gen SIEM](https://www.crowdstrike.com/platform/next-gen-siem/) (and Falcon LogScale) ingests third-party data through a HEC-compatible *HTTP Event Connector*.  It accepts the same HEC event format, but the API key is sent as `Authorization: Bearer <key>`.  So use the `splunk` data source with `auth_scheme` set to `Bearer`:

```python
df.write.format("splunk").mode("append") \
  .option("url", "https://<connector-id>.ingest.<region>.crowdstrike.com/services/collector") \
  .option("token", dbutils.secrets.get("<scope>", "crowdstrike-hec-key")) \
  .option("auth_scheme", "Bearer") \
  .option("sourcetype", "lakewatch:alert") \
  .save()
```

What to set up in Falcon:

- A data connector of type *HEC / HTTP Event Connector*.  Copy its API URL and API key when you create it (the key is shown only once).
- A parser attached to the connector.  Each event body is the JSON of one row; for a custom source, write a parser that follows the [CrowdStrike Parsing Standard](https://developer.crowdstrike.com/ngsiem/cps/overview/).
- Correlation rules over the ingested events, if the events should create Falcon detections or cases.
- Network access from the Spark compute to the connector host (on Databricks serverless, allow it in the network policy).

The `use_ack` option is Splunk-specific; don't set it for CrowdStrike.

For a complete example that forwards Databricks Lakewatch alerts (with the [`lakewatch-alerts`](#databricks-lakewatch-alerts) data source) and signals to Falcon Next-Gen SIEM with a Lakeflow Spark Declarative Pipeline and a Databricks Asset Bundle, see [lakewatch-crowdstrike-sync](https://github.com/alexott/databricks-cybersecurity-playground/tree/main/lakewatch-crowdstrike-sync).

#### Reading from Splunk

The data source supports both batch and streaming reads from Splunk using the [Splunk export API](https://docs.splunk.com/Documentation/Splunk/latest/RESTREF/RESTsearch#search.2Fjobs.2Fexport). You can execute SPL (Search Processing Language) queries and bring results into Spark for further analysis.

> [!NOTE]
> This is not real-time event streaming. The export API returns results for bounded time windows; streaming mode implements micro-batch polling by repeatedly querying with advancing time ranges.

**Authentication Requirements:**

Reading from Splunk requires authentication to the Splunk management API (splunkd). You need:

- **Splunk management API URL** (`splunkd_url`): The base URL for Splunk's REST API, typically `https://<splunk-host>:8089`
- **Authentication token** (`splunkd_token`): A Splunk authentication token for API access (NOT the same as HEC token used for writing)
  - Can also be provided via `SPLUNK_AUTH_TOKEN` environment variable

##### Batch Read

Batch read usage with full SPL query:

```python
from cyber_connectors import *
spark.dataSource.register(SplunkDataSource)

# Full SPL query (recommended for complex queries)
read_options = {
    "splunkd_url": "https://splunk.example.com:8089",
    "splunkd_token": "your-splunkd-token",
    "query": "search index=main error | stats count by host",
    "timespan": "P1D",  # Last 1 day
}

df = spark.read.format("splunk") \
    .options(**read_options) \
    .load()

df.show()
```

Batch read with simple parameters (for basic searches):

```python
# Simple parameters mode (for basic searches only)
read_options = {
    "splunkd_url": "https://splunk.example.com:8089",
    "splunkd_token": "your-splunkd-token",
    "index": "security",
    "sourcetype": "firewall",
    "search_filter": "status=200",
    "start_time": "2024-01-01T00:00:00Z",
    "end_time": "2024-01-02T00:00:00Z",
    "num_partitions": "4",  # Parallel reading
}

df = spark.read.format("splunk") \
    .options(**read_options) \
    .load()
```

Supported batch read options:

**Required:**
- `splunkd_url` (string, required) - Splunk management API URL (e.g., `https://splunk.example.com:8089`)
- `splunkd_token` (string, required) - Splunk authentication token (or set `SPLUNK_AUTH_TOKEN` env var)

**Query options (choose one approach):**
- **Full SPL query** (preferred for complex queries):
  - `query` (string) - Complete SPL query (e.g., `"search index=main error | stats count by status"`)
- **Simple parameters** (for basic searches only - cannot use pipes or transforming commands):
  - `index` (string, required if no `query`) - Splunk index name (alphanumeric, underscore, hyphen only)
  - `sourcetype` (string, optional) - Source type filter (alphanumeric, colon, underscore, hyphen)
  - `search_filter` (string, optional) - Additional filters (cannot contain pipes `|` or commands)

**Time range options (choose one approach):**
- `timespan` (string) - ISO 8601 duration (e.g., `"P1D"` = 1 day, `"PT6H"` = 6 hours, `"P7D"` = 7 days)
- OR `start_time` (string) - Start time in ISO 8601 format (e.g., `"2024-01-01T00:00:00Z"`)
  - `end_time` (string, optional) - End time in ISO 8601 format (defaults to current time if not specified)

**Partitioning options:**
- `num_partitions` (int, optional, default: 1) - Number of parallel partitions for reading
- `partition_duration` (int, optional) - Partition duration in seconds (takes precedence over `num_partitions`)

**Schema options:**
- `inferSchema` (bool, optional, default: false) - Infer schema from sample data (queries with `| head 10`)
- `mode` (string, optional, default: `"FAILFAST"`) - Error handling mode:
  - `"FAILFAST"` - Raise exception on first type conversion error
  - `"PERMISSIVE"` - Set field to null on conversion error, continue processing

**Connection options:**
- `auth_scheme` (string, optional, default: `"Splunk"`) - Authorization scheme (`"Splunk"` or `"Bearer"`)
- `verify_ssl` (string/bool, optional, default: `"true"`) - TLS certificate verification:
  - `"true"` - Verify using system CA bundle
  - `"false"` - Disable verification (insecure, not recommended)
  - Path string (e.g., `"/path/to/ca-bundle.crt"`) - Use custom CA bundle
- `connect_timeout` (int, optional, default: 10) - Connect timeout in seconds
- `read_timeout` (int, optional, default: 300) - Read timeout in seconds
- `max_retries` (int, optional, default: 3) - Maximum retry attempts
- `initial_backoff` (float, optional, default: 1.0) - Initial backoff for retries in seconds
- `output_mode` (string, optional, default: `"json"`) - Splunk response format (`"json"` or `"json_rows"`)

**SPL Query Examples:**

```python
# Get recent firewall logs
query = "search index=security sourcetype=firewall | fields _time, src_ip, dest_ip, action"

# Search for errors with stats
query = "search index=main error | stats count by host, source"

# Complex query with multiple commands
query = "search index=web status>=400 | eval hour=strftime(_time, \"%H\") | stats count by hour"
```

**Default Schema:**

If you don't specify a schema, Splunk reader returns a default schema with common Splunk fields:
- `_time` (TimestampType) - Event timestamp
- `_indextime` (TimestampType) - Index timestamp
- `_raw` (StringType) - Raw event data
- `host` (StringType) - Host field
- `source` (StringType) - Source field
- `sourcetype` (StringType) - Sourcetype field
- `index` (StringType) - Index name

For custom fields or typed fields, provide an explicit schema or use `inferSchema=true`.

**Security Notes:**

- Simple parameter mode validates inputs to prevent injection attacks
- For queries with pipes, stats, eval, etc., use the `query` option (simple mode rejects these)
- Tokens are never logged and can be read from environment variables

##### Streaming Read

The data source supports streaming reads (micro-batch polling) from Splunk. The streaming reader uses `_indextime`-based offsets to track progress.

> [!IMPORTANT]
> Streaming mode only works with **event-returning queries** (non-transforming SPL). Transforming commands like `stats`, `chart`, `timechart`, etc. produce aggregated results without `_indextime` and will cause errors.

Streaming read usage:

```python
from cyber_connectors import *
spark.dataSource.register(SplunkDataSource)

stream_options = {
    "splunkd_url": "https://splunk.example.com:8089",
    "splunkd_token": "your-splunkd-token",
    "query": "search index=security sourcetype=firewall",  # Event-returning query only
    "start_time": "latest",  # Start from current time
    "partition_duration": "3600",  # 1 hour partitions
    "safety_lag_seconds": "60",  # 60 second lag for late events
    "checkpointLocation": "/tmp/splunk-stream-checkpoint/",
}

stream_df = spark.readStream.format("splunk") \
    .options(**stream_options) \
    .load()

# Write to console
query = stream_df.writeStream \
    .format("console") \
    .trigger(availableNow=True) \
    .option("checkpointLocation", "/tmp/splunk-stream-checkpoint/") \
    .start()

query.awaitTermination()
```

Supported streaming read options:

**Required:**
- `splunkd_url` (string, required) - Splunk management API URL
- `splunkd_token` (string, required) - Splunk authentication token
- `query` or `index` (string, required) - SPL query or index name (must be event-returning, no transforming commands)

**Streaming-specific options:**
- `start_time` (string, optional, default: `"latest"`) - Start time:
  - `"latest"` - Start from current time
  - ISO 8601 timestamp (e.g., `"2024-01-01T00:00:00Z"`) - Start from specific time
- `partition_duration` (int, optional, default: 3600) - Partition duration in seconds (controls parallelism)
- `safety_lag_seconds` (int, optional, default: 60) - Lag behind current time for late-arriving events
- `allow_transforming_queries` (bool, optional, default: false) - Allow transforming queries (NOT recommended)

**Important notes for streaming:**

- The reader tracks `_indextime` (when Splunk indexed the event) as offset for reliable progression
- Queries must return raw events with `_indextime` field - transforming commands (stats, chart, etc.) are rejected
- Use `start_time: "latest"` to begin from current time (useful for monitoring new events)
- The `safety_lag_seconds` helps handle late-arriving events that may be indexed after their event time

**Query Validation:**

Streaming mode automatically validates queries and rejects transforming commands:

```python
# ✅ Valid for streaming (event-returning)
query = "search index=main error"
query = "search index=security | fields _time, src_ip, dest_ip"

# ❌ Invalid for streaming (transforming)
query = "search index=main | stats count by host"  # Will raise error
query = "search index=main | chart count by _time"  # Will raise error
```

To bypass validation (not recommended), set `allow_transforming_queries: "true"`.

### Microsoft Sentinel / Azure Monitor

This data source supports both reading from and writing to [Microsoft Sentinel](https://learn.microsoft.com/en-us/azure/sentinel/overview/) / [Azure Monitor Log Analytics](https://learn.microsoft.com/en-us/azure/azure-monitor/logs/log-analytics-overview). Registered data source names are `ms-sentinel` and `azure-monitor`.

#### Authentication Requirements

This connector supports three authentication methods (in order of precedence):

1. **Databricks Unity Catalog Service Credential** (`databricks_credential`): Use a named service credential configured in Unity Catalog. This is the recommended approach when running on Databricks with Unity Catalog enabled. See [Unity Catalog Service Credentials documentation](https://learn.microsoft.com/en-us/azure/databricks/connect/unity-catalog/cloud-services/use-service-credentials).  

> [!WARNING]
> Please note that due to the technical limitations, UC service credentials could be used only on worker nodes, so schema inference will fail with errors.  For such cases, provide explicit schema when reading data.

2. **Azure DefaultAzureCredential** (`azure_default_credential`): Use Azure's DefaultAzureCredential, which automatically discovers credentials from the environment (managed identity, environment variables, etc.). This is useful when running on compute with attached service credentials or managed identity.

3. **Azure Service Principal** (`tenant_id`, `client_id`, `client_secret`): Use explicit service principal credentials. This is the traditional approach and requires all three parameters.

The service principal (or managed identity) needs the following permissions:
- For reading: **Log Analytics Reader** role on the Log Analytics workspace
- For writing: **Monitoring Metrics Publisher** role on the DCE and DCR

Authentication options:

- `tenant_id` (string, required) - Azure Tenant ID
- `client_id` (string, required) - Application ID (client ID) of Azure Service Principal
- `client_secret` (string, required) - Client Secret of Azure Service Principal
- `azure_cloud` (string, optional, default: "public") - Azure cloud environment. Valid values:
  - `"public"` - Azure Public Cloud (default)
  - `"government"` - Azure Government (GovCloud)
  - `"china"` - Azure China (21Vianet)

#### Writing to Microsoft Sentinel / Azure Monitor

The integration uses [Logs Ingestion API of Azure Monitor](https://learn.microsoft.com/en-us/azure/sentinel/create-custom-connector#connect-with-the-log-ingestion-api) for writing data.

To push data you need to create Data Collection Endpoint (DCE), Data Collection Rule (DCR), and create a custom table in Log Analytics workspace.  See [documentation](https://learn.microsoft.com/en-us/azure/azure-monitor/logs/logs-ingestion-api-overview) for description of this process.  The structure of the data in DataFrame should match the structure of the defined custom table.

You need to grant correct permissions (`Monitoring Metrics Publisher`) to the service principal on the DCE and DCR.

Batch write usage:

```python
from cyber_connectors import *
spark.dataSource.register(MicrosoftSentinelDataSource)

sentinel_options = {
    "dce": dc_endpoint,
    "dcr_id": dc_rule_id,
    "dcs": dc_stream_name,
    "tenant_id": tenant_id,
    "client_id": client_id,
    "client_secret": client_secret,
  }

df = spark.range(10)
df.write.format("ms-sentinel") \
  .mode("overwrite") \
  .options(**sentinel_options) \
  .save()
```

Streaming write usage:

```python
from cyber_connectors import *
spark.dataSource.register(MicrosoftSentinelDataSource)

dir_name = "tests/samples/json/"
bdf = spark.read.format("json").load(dir_name)  # to infer schema - not use in the prod!

sdf = spark.readStream.format("json").schema(bdf.schema).load(dir_name)

sentinel_stream_options = {
    "dce": dc_endpoint,
    "dcr_id": dc_rule_id,
    "dcs": dc_stream_name,
    "tenant_id": tenant_id,
    "client_id": client_id,
    "client_secret": client_secret,
    "checkpointLocation": "/tmp/sentinel-checkpoint/"
}

stream = sdf.writeStream.format("ms-sentinel") \
  .trigger(availableNow=True) \
  .options(**sentinel_stream_options).start()
```

Supported write options:

- `dce` (string, required) - URL of the Data Collection Endpoint.
- `dcr_id` (string, required) - ID of Data Collection Rule.
- `dcs` (string, required) - name of custom table created in the Log Analytics Workspace.
- **Authentication options (choose one):**
  - `databricks_credential` (string) - Name of Unity Catalog service credential to use for authentication. Recommended when running on Databricks.
  - `azure_default_credential` (boolean, default: false) - If true, use Azure DefaultAzureCredential (managed identity, environment, etc.)
  - `tenant_id`, `client_id`, `client_secret` (strings) - Azure Service Principal credentials. All three are required if using this method.
- `azure_cloud` (string, optional, default: "public") - Azure cloud environment ("public", "government", or "china")
- `batch_size` (int. optional, default: 50) - the size of the buffer to collect payload before sending to MS Sentinel.

#### Reading from Microsoft Sentinel / Azure Monitor

The data source supports both batch and streaming reads from Azure Monitor / Log Analytics workspaces using KQL (Kusto Query Language) queries.  If schema isn't specified with `.schema`, it will be inferred automatically.

> [!NOTE]
> For streaming reads of big amounts of data, it's recommended to export necessary tables to EventHubs, and consume from there.

##### Batch Read

Batch read usage:

```python
from cyber_connectors import *
spark.dataSource.register(AzureMonitorDataSource)

# Option 1: Using timespan (ISO 8601 duration)
read_options = {
    "workspace_id": "your-workspace-id",
    "query": "AzureActivity | where TimeGenerated > ago(1d) | take 100",
    "timespan": "P1D",  # ISO 8601 duration: 1 day
    "tenant_id": tenant_id,
    "client_id": client_id,
    "client_secret": client_secret,
}

# Option 2: Using start_time and end_time (ISO 8601 timestamps)
read_options = {
    "workspace_id": "your-workspace-id",
    "query": "AzureActivity | take 100",
    "start_time": "2024-01-01T00:00:00Z",
    "end_time": "2024-01-02T00:00:00Z",
    "tenant_id": tenant_id,
    "client_id": client_id,
    "client_secret": client_secret,
}

# Option 3: Using only start_time (end_time defaults to current time)
read_options = {
    "workspace_id": "your-workspace-id",
    "query": "AzureActivity | take 100",
    "start_time": "2024-01-01T00:00:00Z",  # Query from start_time to now
    "tenant_id": tenant_id,
    "client_id": client_id,
    "client_secret": client_secret,
}

df = spark.read.format("azure-monitor") \
    .options(**read_options) \
    .load()

df.show()
```

Supported read options:

- `workspace_id` (string, required for workspace queries) - Log Analytics workspace ID (mutually exclusive with `resource_id`)
- `resource_id` (string, required for direct resource queries) - Azure resource ID in format `/subscriptions/{id}/resourceGroups/{rg}/providers/{provider}/{type}/{name}` (mutually exclusive with `workspace_id`)
- `query` (string, required) - KQL query to execute (could be just a table name)
- **Time range options (choose one approach):**
  - `timespan` (string) - Time range in ISO 8601 duration format (e.g., "P1D" = 1 day, "PT1H" = 1 hour, "P7D" = 7 days)
  - `start_time` (string) - Start time in ISO 8601 format (e.g., "2024-01-01T00:00:00Z"). If provided without `end_time`, queries from `start_time` to current time
  - `end_time` (string, optional) - End time in ISO 8601 format. Only valid when `start_time` is specified
  - **Note**: `timespan` and `start_time/end_time` are mutually exclusive - choose one approach
  - **Note**: the `"earliest"` / `"latest"` aliases for `start_time` are only supported for streaming reads; batch reads require an explicit ISO 8601 timestamp or `timespan`
- **Authentication options (choose one):**
  - `databricks_credential` (string) - Name of Unity Catalog service credential to use for authentication. Recommended when running on Databricks.
  - `azure_default_credential` (boolean, default: false) - If true, use Azure DefaultAzureCredential (managed identity, environment, etc.)
  - `tenant_id`, `client_id`, `client_secret` (strings) - Azure Service Principal credentials. All three are required if using this method.
- `azure_cloud` (string, optional, default: "public") - Azure cloud environment. Valid values:
  - `"public"` - Azure Public Cloud (default)
  - `"government"` - Azure Government (GovCloud)
  - `"china"` - Azure China (21Vianet)
- `num_partitions` (int, optional, default: 1) - Number of partitions for reading data
- `inferSchema` (bool, optional, default: true) - if we do the schema inference by sampling result.
- `max_retries` (int, optional, default: 5) - Maximum retry attempts for HTTP 429 throttling errors
- `initial_backoff` (float, optional, default: 1.0) - Initial backoff time in seconds for retries (uses exponential backoff)
- `min_partition_seconds` (int, optional, default: 60) - Minimum partition duration in seconds when subdividing large result sets
- `result_size_limit` (int, optional, default: 500000) - Row count at which a result is treated as truncated by the Azure Monitor query cap and the time range is subdivided
- `deduplicate_column_case` (bool, optional, default: false) - Log Analytics allows columns whose names differ only by case (e.g. `EventTimestamp_s` and `eventTimestamp_s`, common in `AzureDiagnostics`), but Spark/Delta requires column names to be unique case-insensitively. When true, later case-insensitive collisions are renamed with a numeric suffix (e.g. `eventTimestamp_s_2`) consistently across schema inference and reads. Prefer projecting only the columns you need in the query when possible.

**KQL Query Examples:**

```python
# Get recent Azure Activity logs
query = "AzureActivity | where TimeGenerated > ago(24h) | project TimeGenerated, OperationName, ResourceGroup"

# Get security alerts
query = "SecurityAlert | where TimeGenerated > ago(7d) | project TimeGenerated, AlertName, Severity"

# Custom table query
query = "MyCustomTable_CL | where TimeGenerated > ago(1h)"
```

**Authentication Examples:**

Using Unity Catalog Service Credential (recommended for Databricks):

```python
# Using a named service credential from Unity Catalog
read_options = {
    "workspace_id": "your-workspace-id",
    "query": "AzureActivity | take 100",
    "timespan": "P1D",
    "databricks_credential": "my-azure-credential",  # Name of UC service credential
}

df = spark.read.format("azure-monitor") \
    .options(**read_options) \
    .load()
```

Using Azure DefaultAzureCredential (for managed identity or attached credentials):

```python
# Uses the default credential chain (managed identity, environment, etc.)
read_options = {
    "workspace_id": "your-workspace-id",
    "query": "AzureActivity | take 100",
    "timespan": "P1D",
    "azure_default_credential": "true",
}

df = spark.read.format("azure-monitor") \
    .options(**read_options) \
    .load()
```

**Azure Sovereign Clouds:**

For Azure Government or Azure China environments, use the `azure_cloud` option:

```python
# Azure Government (GovCloud)
read_options = {
    "workspace_id": "your-workspace-id",
    "query": "SecurityEvent | take 100",
    "timespan": "P1D",
    "tenant_id": tenant_id,
    "client_id": client_id,
    "client_secret": client_secret,
    "azure_cloud": "government",  # Uses login.microsoftonline.us and api.loganalytics.us
}

# Azure China (21Vianet)
read_options = {
    # ... other options ...
    "azure_cloud": "china",  # Uses login.chinacloudapi.cn and api.loganalytics.azure.cn
}
```

**Direct Resource Query (without Log Analytics Workspace):**

You can query logs directly from Azure resources without requiring a Log Analytics workspace. Instead of specifying `workspace_id`, provide the `resource_id` of the resource you want to query:

```python
# Query logs from an Azure Storage Account
read_options = {
    "resource_id": "/subscriptions/{subscription-id}/resourceGroups/{rg-name}/providers/Microsoft.Storage/storageAccounts/{storage-name}",
    "query": "StorageBlobLogs | where TimeGenerated > ago(1d) | take 100",
    "timespan": "P1D",
    "tenant_id": tenant_id,
    "client_id": client_id,
    "client_secret": client_secret,
}

# Query logs from Azure Event Grid
read_options = {
    "resource_id": "/subscriptions/{subscription-id}/resourceGroups/{rg-name}/providers/Microsoft.EventGrid/topics/{topic-name}",
    "query": "AzureDiagnostics | take 100",
    "start_time": "2024-01-01T00:00:00Z",
    "tenant_id": tenant_id,
    "client_id": client_id,
    "client_secret": client_secret,
}

df = spark.read.format("azure-monitor") \
    .options(**read_options) \
    .load()
```

**Note**: `workspace_id` and `resource_id` are mutually exclusive - use one or the other, not both. All other options (time ranges, partitioning, retries, etc.) work the same way for both workspace and resource queries.

**Automatic Throttling and Large Result Set Handling:**

The connector automatically handles common Azure Monitor query issues:

- **Throttling (HTTP 429)**: When Azure Monitor returns rate limit errors, the connector automatically retries with exponential backoff. Configure with `max_retries` and `initial_backoff` options.

- **Large Result Sets**: When a query exceeds Azure's [result size limits](https://learn.microsoft.com/en-us/azure/azure-monitor/service-limits#query-api) (500,000 records or ~64MB), the connector automatically subdivides the time range into smaller chunks and queries each separately. Configure the minimum subdivision size with `min_partition_seconds`.

##### Streaming Read

The data source supports streaming reads from Azure Monitor / Log Analytics. The streaming reader uses time-based offsets to track progress and splits time ranges into partitions for parallel processing.

**Basic streaming read usage:**

```python
from cyber_connectors import *
spark.dataSource.register(AzureMonitorDataSource)

# Stream from a specific timestamp
stream_options = {
    "workspace_id": "your-workspace-id",
    "query": "AzureActivity | project TimeGenerated, OperationName, ResourceGroup",
    "start_time": "2024-01-01T00:00:00Z",  # Start streaming from this timestamp
    "tenant_id": tenant_id,
    "client_id": client_id,
    "client_secret": client_secret,
    "partition_duration": "3600",  # Optional: partition size in seconds (default 1 hour)
}

# Read stream
stream_df = spark.readStream.format("azure-monitor") \
    .options(**stream_options) \
    .load()

# Write to console or another sink
query = stream_df.writeStream \
    .format("console") \
    .trigger(availableNow=True) \
    .option("checkpointLocation", "/tmp/azure-monitor-checkpoint/") \
    .start()

query.awaitTermination()
```

Supported streaming read options:

- `workspace_id` (string, required) - Log Analytics workspace ID
- `query` (string, required) - KQL query to execute (could be just a table name). Note: *it should not include time filters - these are added automatically!*
- `start_time` (string, optional, default: "latest") - Starting timestamp for streaming. Supports three formats:
  - `"latest"` (default) - Start from current time (monitor new data)
  - `"earliest"` - Automatically detect and start from the earliest timestamp in the data
  - ISO 8601 timestamp (e.g., "2024-01-01T00:00:00Z") - Start from a specific time
- `timestamp_column` (string, optional, default: "TimeGenerated") - Event-timestamp column used to bound each partition (half-open filter) and to detect the earliest timestamp when `start_time="earliest"`. Must be present in the query results.
- `partition_duration` (int, optional, default: 3600) - Duration in seconds for each partition (controls parallelism)
- `safety_lag_seconds` (int, optional, default: 0) - How far behind "now" each micro-batch stops. Log Analytics has ingestion latency: data with a given `TimeGenerated` only becomes queryable minutes after the event occurred. Querying up to `now` skips not-yet-ingested rows *permanently*. Set this to at least your workspace's typical ingestion delay (commonly 300 seconds or more) to avoid missing late-arriving data.
- `max_catchup_seconds` (int, optional, default: 3600) - Maximum event-time span a single micro-batch may advance. A large backlog (initial catch-up from a past `start_time`, or recovery after downtime) is drained across many bounded micro-batches instead of one oversized batch that can exhaust cluster memory. Set `0` to disable bounding. For a large one-time backfill, prefer `.trigger(availableNow=True)`.
- `result_size_limit` (int, optional, default: 500000) - Row count at which a query result is assumed to be truncated by the Azure Monitor query cap and the time range is subdivided. Lower it only if your workspace enforces a smaller cap.
- `deduplicate_column_case` (bool, optional, default: false) - Rename columns that collide case-insensitively (e.g. `EventTimestamp_s` / `eventTimestamp_s`) so the result can be written to a Delta table. See the batch read options above for details.
- **Authentication options (choose one):**
  - `databricks_credential` (string) - Name of Unity Catalog service credential to use for authentication. Recommended when running on Databricks.
  - `azure_default_credential` (boolean, default: false) - If true, use Azure DefaultAzureCredential (managed identity, environment, etc.)
  - `tenant_id`, `client_id`, `client_secret` (strings) - Azure Service Principal credentials. All three are required if using this method.
- `azure_cloud` (string, optional, default: "public") - Azure cloud environment ("public", "government", or "china")
- `checkpointLocation` (string, required) - Directory path for Spark streaming checkpoints. Use a **stable, durable** path (e.g. a UC Volume) and do **not** delete it between restarts - clearing it makes the stream replay from `start_time` and re-append already-ingested data (duplicates).

**Important notes for streaming:**

- The reader automatically tracks the timestamp of the last processed data in checkpoints
- Time ranges are split into partitions based on `partition_duration` for parallel processing
- Each partition is bounded by a **half-open** filter `<timestamp_column> >= start AND <timestamp_column> < end` appended to the query (no query API `timespan`). Consecutive partitions and micro-batches are contiguous - a row is read in exactly one batch even when many rows share the same timestamp - so no rows are lost at boundaries or double-counted.
- The query must therefore keep the `timestamp_column` (default `TimeGenerated`) available (do not aggregate or rename it away), and must NOT include its own time filter (e.g., `where TimeGenerated > ago(1d)`) - that would **intersect** with the injected range and silently drop data. Use `timestamp_column` to point at a different column when needed.
- Use `start_time: "latest"` to begin streaming from the current time (useful for monitoring real-time data)
- Use `start_time: "earliest"` to automatically detect and start from the earliest timestamp in the data

**Start time options:**

The `start_time` option supports three modes:

1. **`"latest"` (default)**: Start streaming from current time - useful for monitoring new events
2. **`"earliest"`: Automatically detect earliest timestamp** - queries the data to find the minimum timestamp and starts from there. Useful for backfilling historical data.
   - Uses `TimeGenerated` column by default
   - Override with `timestamp_column` option for custom timestamp columns
   - **Note**: Executes a query during initialization (one-time cost); may be slow for very large tables
3. **ISO 8601 timestamp** (e.g., `"2024-01-01T00:00:00Z"`): Start from specific time

**Example with "earliest":**

```python
# Start from the earliest data available in the table
stream_options = {
    "workspace_id": "your-workspace-id",
    "query": "SecurityEvent",
    "start_time": "earliest",  # Auto-detect earliest timestamp
    "tenant_id": tenant_id,
    "client_id": client_id,
    "client_secret": client_secret,
}

stream_df = spark.readStream.format("azure-monitor") \
    .options(**stream_options) \
    .load()
```

**Example with custom timestamp column:**

```python
# Use custom timestamp column with "earliest"
stream_options = {
    "workspace_id": "your-workspace-id",
    "query": "CustomTable_CL",
    "start_time": "earliest",
    "timestamp_column": "EventTime",  # Use custom column instead of TimeGenerated
    "tenant_id": tenant_id,
    "client_id": client_id,
    "client_secret": client_secret,
}
```

**Additional streaming options:**

- `inferSchema` (bool, optional, default: true) - if we do the schema inference by sampling result
- `max_retries` (int, optional, default: 5) - Maximum retry attempts for HTTP 429 throttling errors
- `initial_backoff` (float, optional, default: 1.0) - Initial backoff time in seconds for retries
- `min_partition_seconds` (int, optional, default: 60) - Minimum partition duration in seconds when subdividing large result sets

**Potential Issues with "earliest":**

- **Performance**: For very large tables without time-based indexes, the `min(timestamp_column)` query may be slow. This is a one-time cost during stream initialization.
- **Aggregated queries**: If the query contains aggregations (e.g., `| summarize`), "earliest" will find the minimum timestamp from the aggregated results, not from raw data.
- **Empty tables**: If the table has no data, falls back to current timestamp.

### Databricks Lakewatch alerts

This data source reads alerts from [Databricks Lakewatch](https://www.databricks.com/product/lakewatch) using the Lakewatch v2 REST API (`/api/2.0/lakewatch/alerts`), in batch and streaming modes.  It is read-only.  Registered data source name is `lakewatch-alerts`.

Alerts are only available through the API (they aren't stored in a table), so this data source can be used to land them into a Delta table, or to forward them to other systems.  Streaming reads return **new** alerts only (by `create_time`) - later changes to an alert (state, assignee, classification) aren't picked up.

#### Authentication

> [!IMPORTANT]
> Authentication must be provided explicitly when running inside Databricks (notebooks, jobs, serverless).  The default Databricks authentication **doesn't work** there: Spark runs the data source code in separate Python worker processes that don't have the notebook's credentials, so the read fails with `default auth: cannot configure default credentials`.

Set `databricks_host` plus one of:

- `databricks_token` - a personal access token or an OAuth access token.
- `client_id` and `client_secret` - a service principal (OAuth M2M).  Recommended for jobs and long-running streams: a new OAuth token is obtained for every batch / micro-batch.

The credentials are resolved on the driver with the [Databricks SDK](https://docs.databricks.com/aws/en/dev-tools/sdk-python), and the resulting host and auth headers are passed to the executors inside each partition, so executors don't need the SDK or their own credentials.  Outside Databricks (for example, local Spark), the options can be omitted, and the SDK's default resolution is used (environment variables like `DATABRICKS_HOST`/`DATABRICKS_TOKEN` or `DATABRICKS_CONFIG_PROFILE`, `~/.databrickscfg`).

Using the notebook's own credentials.  `WorkspaceClient()` works in the notebook process itself, so it can be used to get the host and a token and pass them as options.  The token is short-lived, so use this for interactive work and short batch reads, not for long-running streams:

```python
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()  # runs in the notebook process, where the notebook's credentials are available
auth_options = {
    "databricks_host": w.config.host,
    "databricks_token": w.config.authenticate()["Authorization"].removeprefix("Bearer "),
}
```

Using a service principal stored in a secret scope:

```python
auth_options = {
    "databricks_host": "https://<workspace-host>",
    "client_id": dbutils.secrets.get("<scope>", "client-id"),
    "client_secret": dbutils.secrets.get("<scope>", "client-secret"),
}
```

The `auth_options` dictionary is used in the examples below.

#### Batch Read

```python
from cyber_connectors import LakewatchAlertsDataSource
spark.dataSource.register(LakewatchAlertsDataSource)

# All alerts in the Lakewatch environment
df = spark.read.format("lakewatch-alerts") \
  .options(**auth_options) \
  .option("catalog_name", "lakewatch_catalog") \
  .load()

# Security alerts created during one week, one partition per day
df = spark.read.format("lakewatch-alerts") \
  .options(**auth_options) \
  .option("catalog_name", "lakewatch_catalog") \
  .option("alert_type", "security") \
  .option("start_time", "2026-11-01T00:00:00Z") \
  .option("end_time", "2026-11-08T00:00:00Z") \
  .load()
```

#### Streaming Read

```python
stream = spark.readStream.format("lakewatch-alerts") \
  .options(**auth_options) \
  .option("catalog_name", "lakewatch_catalog") \
  .option("start_time", "earliest") \
  .load()

stream.writeStream.format("delta") \
  .option("checkpointLocation", "/Volumes/catalog/schema/volume/checkpoints/lakewatch-alerts") \
  .toTable("catalog.schema.lakewatch_alerts")
```

Supported options:

- `catalog_name` (string, required) - Unity Catalog catalog of the Lakewatch environment.
- `alert_type` (string, optional, default: `all`) - `all`, `security` (alerts from detection rules), or `system` (alerts from datasource or pipeline errors).
- `partition_duration` (int, optional, default: 86400) - time range of `create_time` (in seconds) read by one partition.
- `databricks_host` (string, required inside Databricks) - workspace URL.  Outside Databricks, it can come from the SDK's default resolution.
- `databricks_token` (string) - personal access token or OAuth access token.  See [Authentication](#authentication).
- `client_id` and `client_secret` (string) - service principal credentials (OAuth M2M).  See [Authentication](#authentication).
- Batch only:
  - `start_time` (string, optional) - ISO 8601 timestamp; only alerts created at or after it are read.  Without it, all alerts are read in one partition.
  - `end_time` (string, optional, default: current time) - ISO 8601 timestamp; only alerts created before it are read.
- Streaming only:
  - `start_time` (string, optional, default: `latest`) - where to start: `latest` (from the current time), `earliest` (from the oldest alert matching `alert_type`), or an ISO 8601 timestamp.
  - `safety_lag_seconds` (int, optional, default: 60) - how far each micro-batch stays behind the current time, so alerts that are being created aren't missed.

The schema is predefined: `name` (unique key), `alert_id`, `seq_id` (display id like `sec-42`, not unique across workspaces), `catalog_id`, `alert_type`, `alert_state`, `classification`, `severity`, `title`, `description`, `origin` (struct: `type`, `resource_name`, `display_name`), `assignee` (struct: `id`, `principal_type`, `email`, `display_name`), `first_event_summary`, `total_event_count`, `first_event_time`, `last_event_time`, `create_time`, `update_time`, and `annotations` (map).

To forward Lakewatch alerts and signals to CrowdStrike Falcon Next-Gen SIEM, see [Writing to CrowdStrike Falcon Next-Gen SIEM](#writing-to-crowdstrike-falcon-next-gen-siem).

> [!NOTE]
> The Lakewatch v2 API isn't publicly documented yet and may change.

### Simple REST API

Right now only implements writing to arbitrary REST API - both batch & streaming.  Registered data source name is `rest`.

Basic usage:

```python
from cyber_connectors import *

spark.dataSource.register(RestApiDataSource)

df = spark.range(10)
df.write.format("rest").mode("overwrite") \
  .option("url", "http://localhost:8001/") \
  .save()
```

Usage with authentication and custom headers:

```python
df.write.format("rest").mode("overwrite") \
  .option("url", "http://api.example.com/data") \
  .option("http_header_Authorization", "Bearer token123") \
  .option("http_header_X-API-Key", "secret") \
  .save()
```

Usage with form data:

```python
df.write.format("rest").mode("overwrite") \
  .option("url", "http://api.example.com/form") \
  .option("http_format", "form-data") \
  .option("http_method", "post") \
  .save()
```

Usage with selected columns as URL query parameters:

```python
df.write.format("rest").mode("overwrite") \
  .option("url", "http://api.example.com/events") \
  .option("url_query_params", "id,event_type") \
  .save()
```

Usage with all columns as URL query parameters:

```python
df.write.format("rest").mode("overwrite") \
  .option("url", "http://api.example.com/search") \
  .option("url_query_params", "*") \
  .save()
```

Usage with HTTP GET:

```python
df.write.format("rest").mode("overwrite") \
  .option("url", "http://api.example.com/search") \
  .option("http_method", "get") \
  .option("url_query_params", "*") \
  .save()
```

Supported options:

- `url` (string, required) - URL of the REST API endpoint to send data to.
- `http_format` (string, optional, default: `json`) - Payload format to use. Supported values:
  - `json` - Send data as JSON (sets `Content-Type: application/json`)
  - `form-data` - Send data as form-encoded data (all values converted to strings)
- `http_method` (string, optional, default: `post`) - HTTP method to use (`get`, `post` or `put`).
- `url_query_params` (string, optional) - Comma-separated list of column names to send as URL query parameters instead of request body fields.
  - Use `*` to send all columns as URL query parameters
  - Selected columns are removed from the request body payload
  - Query parameter values are converted to strings; `datetime` and `date` values use ISO 8601 format
  - `http_method=get` requires all row columns to be sent as query parameters (typically by using `url_query_params=*`)
- `http_header_*` (string, optional) - Custom HTTP headers. Use prefix `http_header_` followed by the header name.
  - Example: `http_header_Authorization`, `http_header_X-API-Key`, `http_header_Content-Type`
  - Custom headers take precedence over default headers (e.g., you can override `Content-Type` for special API requirements)

**Using with Tines webhook:**

This data source can be easily used to write to Tines webhook. Just specify [Tines webhook URL](https://www.tines.com/docs/actions/types/webhook/#secrets-in-url) as `url` option:

```python
df.write.format("rest").mode("overwrite") \
  .option("url", "https://tenant.tines.com/webhook/<path>/<secret>") \
  .save()
```

**Custom Content-Type example:**

Some APIs require specific Content-Type headers:

```python
df.write.format("rest").mode("overwrite") \
  .option("url", "http://api.example.com/jsonapi") \
  .option("http_format", "json") \
  .option("http_header_Content-Type", "application/vnd.api+json") \
  .save()
```

Nested columns (structs, arrays of structs) are sent as JSON objects in JSON payloads, and as JSON strings in form data and URL query parameters.  If the API returns an error status (non-2xx), the write fails with the response text.

## Installation

Just install the package from PyPI:

```shell
pip install cyber-spark-data-connectors
```

## Building

This project uses [`uv`](https://docs.astral.sh/uv/) to manage dependencies and build the package.

Initial setup & build:

- Install `uv`
- Sync the project environment with `uv sync`
- Run commands inside the managed environment with `uv run ...`
- Build the wheel file with `uv build`. Generated files will be stored in the `dist` directory.

> [!CAUTION]
> Right now, some dependencies aren't included into manifest, so if you will try it with OSS Spark, you will need to make sure that you have following dependencies set: `pyspark[sql]` (version `4.0.0.dev2` or higher), `grpcio` (`>=1.48,<1.57`), `grpcio-status` (`>=1.48,<1.57`), `googleapis-common-protos` (`1.56.4`).

## References

- Splunk: [Format events for HTTP Event Collector](https://docs.splunk.com/Documentation/Splunk/9.3.1/Data/FormateventsforHTTPEventCollector)
