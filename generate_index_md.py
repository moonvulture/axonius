import yaml
from datetime import datetime

with open("mkdocs.yaml") as f:
    config = yaml.safe_load(f)

now = datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC")

lines = [
    "# Elastic Field Mapping Docs\n",
    f"_Last updated: {now}_\n",
    "Welcome! This site provides interactive and structured documentation for field mappings between Axonius, Cisco ISE, and your Elasticsearch indices.\n",
    "## Sections\n"
]

for item in config.get("nav", []):
    if isinstance(item, dict):
        section_title, section_value = next(iter(item.items()))
        lines.append(f"### {section_title}")
        lines.append("")
        if isinstance(section_value, str):
            lines.append(f"- [{section_title}]({section_value})")
        elif isinstance(section_value, list):
            for sub in section_value:
                if isinstance(sub, dict):
                    for label, path in sub.items():
                        lines.append(f"- [{label}]({path})")
        lines.append("")

lines.append("---\n")
lines.append("_This page is generated based on the mkdocs navigation structure. To add new sections, update `mkdocs.yaml` and regenerate this page._")

with open("docs/index.md", "w") as f:
    f.write("\n".join(lines))