# Axonius Devices

Device inventory and asset management data

| Source Field | Elastic Field | Description |
|--------------|---------------|-------------|
| `specific_data.data.hostname` | `host.name` | Device hostname from asset discovery |
| `specific_data.data.network_interfaces.ips` | `host.ip` | All IP addresses assigned to the device |
| `specific_data.data.network_interfaces.mac` | `host.mac` | MAC addresses of network interfaces |
| `specific_data.data.os_type` | `host.os.name` | Operating system type and version |
