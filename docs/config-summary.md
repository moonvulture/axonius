# 🧩 Axonius Configuration Summary

## Elasticsearch Settings

- **ES_URL**: `https://home-lab-ce1d10.kb.us-central1.gcp.elastic.cloud`
- **ES_INDEX**: `logs-cisco_ise.log`
- **ES_PIPELINE**: `logs-cisco_ise.log-1.27.0-pipeline_passed_authentications`

## Axonius Device Fields Retrieved

| Field | Description |
|-------|-------------|
| `specific_data.data.hostname` | _Add description here_ |
| `specific_data.data.network_interfaces.ips_preferred` | _Add description here_ |
| `specific_data.data.network_interfaces.mac_preferred` | _Add description here_ |
| `specific_data.data.last_seen` | _Add description here_ |
| `adapters_data.axonius_adapter.last_seen` | _Add description here_ |
| `specific_data.data.os.type` | _Add description here_ |
| `specific_data.data.os.version` | _Add description here_ |
| `specific_data.data.network_interfaces.subnets` | _Add description here_ |

## Axonius User Fields Retrieved

| Field | Description |
|-------|-------------|
| `specific_data.data.username` | _Add description here_ |
| `specific_data.data.email` | _Add description here_ |
| `specific_data.data.last_logon` | _Add description here_ |
| `specific_data.data.domain` | _Add description here_ |
| `specific_data.data.department` | _Add description here_ |

## App Settings

- **LOG_LEVEL**: `INFO`
- **LOG_FILE**: `logs/axonius-pipeline.log`

## Processing Settings

- **BATCH_SIZE**: `100`
- **MAX_RECORDS**: `1000`
- **REQUEST_TIMEOUT**: `60`