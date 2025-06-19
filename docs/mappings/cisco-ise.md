# Cisco Ise

Identity Services Engine for network access control

| Source Field | Elastic Field | Description |
|--------------|---------------|-------------|
| `calling-station-id` | `client.ip` | Supplicant IP address from authentication request |
| `called-station-id` | `destination.ip` | ISE server IP address handling the request |
| `User-Name` | `user.name` | Authenticated user identity from RADIUS |
| `NAS-IP-Address` | `network.device.ip` | Network Access Server IP address |
