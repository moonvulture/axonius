# Axonius Users

User identity and access management data from Axonius platform

| Source Field | Elastic Field | Description |
|--------------|---------------|-------------|
| `specific_data.data.username` | `user.name` | Primary username from identity system |
| `specific_data.data.domain` | `user.domain` | Active Directory domain for the user |
| `specific_data.data.email` | `user.email` | Primary email address from user profile |
| `specific_data.data.last_login` | `user.last_login` | Timestamp of user's last authentication |
