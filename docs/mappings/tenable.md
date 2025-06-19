# Tenable

Vulnerability management and security scanning data

| Source Field | Elastic Field | Description |
|--------------|---------------|-------------|
| `asset.ipv4` | `host.ip` | Scanned asset IP address |
| `plugin.risk_factor` | `vulnerability.severity` | Risk level of identified vulnerability (Critical, High, Medium, Low) |
| `plugin.id` | `vulnerability.id` | Tenable plugin identifier for the finding |
| `asset.hostname` | `host.name` | Hostname of the scanned asset |
