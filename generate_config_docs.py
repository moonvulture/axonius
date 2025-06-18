# generate_config_docs.py
import yaml

with open("config/config.yaml") as f:
    config = yaml.safe_load(f)

lines = ["# 🧩 Axonius Configuration Summary\n"]

# Elasticsearch Config
lines.append("## Elasticsearch Settings\n")
lines.append(f"- **ES_URL**: `{config['ES_URL']}`")
lines.append(f"- **ES_INDEX**: `{config['ES_INDEX']}`")
lines.append(f"- **ES_PIPELINE**: `{config['ES_PIPELINE']}`\n")

# Axonius Device Fields
lines.append("## Axonius Device Fields Retrieved\n")
lines.append("| Field | Description |\n|-------|-------------|")
for field in config["AX_DEVICE_FIELDS"]:
    lines.append(f"| `{field}` | _Add description here_ |")

# Axonius User Fields
lines.append("\n## Axonius User Fields Retrieved\n")
lines.append("| Field | Description |\n|-------|-------------|")
for field in config["AX_USER_FIELDS"]:
    lines.append(f"| `{field}` | _Add description here_ |")

# App + Processing Settings
lines.append("\n## App Settings\n")
lines.append(f"- **LOG_LEVEL**: `{config['LOG_LEVEL']}`")
lines.append(f"- **LOG_FILE**: `{config['LOG_FILE']}`\n")

lines.append("## Processing Settings\n")
lines.append(f"- **BATCH_SIZE**: `{config['BATCH_SIZE']}`")
lines.append(f"- **MAX_RECORDS**: `{config['MAX_RECORDS']}`")
lines.append(f"- **REQUEST_TIMEOUT**: `{config['REQUEST_TIMEOUT']}`")

# Save
with open("docs/config-summary.md", "w") as out:
    out.write("\n".join(lines))