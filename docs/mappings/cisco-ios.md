# Cisco Ios

Network device configuration and operational data

| Source Field | Elastic Field | Description |
|--------------|---------------|-------------|
| `hostname` | `host.name` | Device hostname from syslog messages |
| `interface.name` | `network.interface.name` | Physical or logical interface identifier |
| `facility.mnemonic` | `event.action` | Syslog facility and severity information |
| `timestamp` | `@timestamp` | Log message timestamp |
