#!/usr/bin/env python3
"""
Simple script to read field mappings from config/config.yaml and create markdown files
with tables for each top-level key
"""

import yaml
from pathlib import Path

def load_config():
    """Load field mappings from config/config.yaml"""
    config_path = Path("config/config.yaml")
    
    if not config_path.exists():
        raise FileNotFoundError(f"Configuration file not found: {config_path}")
    
    with open(config_path, 'r', encoding='utf-8') as file:
        return yaml.safe_load(file)

def create_markdown_table(system_name, system_data):
    """Create markdown content with table for a system"""
    
    title = system_name.replace('_', ' ').title()
    description = system_data.get('description', '')
    fields = system_data.get('fields', {})
    
    # Start markdown content
    markdown = f"# {title}\n\n"
    markdown += f"{description}\n\n"
    
    # Create table header
    markdown += "| Source Field | Elastic Field | Description |\n"
    markdown += "|--------------|---------------|-------------|\n"
    
    # Handle different field structures
    if isinstance(fields, dict):
        # Dictionary structure (like axonius_users)
        for source_field, field_data in fields.items():
            elastic_field = field_data.get('elastic_field', '')
            description = field_data.get('description', '')
            markdown += f"| `{source_field}` | `{elastic_field}` | {description} |\n"
    
    elif isinstance(fields, list):
        # List structure (like axonius_devices, cisco_ise, etc.)
        for field_item in fields:
            source_field = field_item.get('field', '')
            elastic_field = field_item.get('elastic_field', '')
            description = field_item.get('description', '')
            markdown += f"| `{source_field}` | `{elastic_field}` | {description} |\n"
    
    return markdown

def update_mkdocs_nav(config):
    """Update mkdocs.yaml navigation with mapping files"""
    mkdocs_path = Path("mkdocs.yaml")
    
    if not mkdocs_path.exists():
        print("⚠️ mkdocs.yaml not found, skipping nav update")
        return
    
    # Load existing mkdocs config
    with open(mkdocs_path, 'r', encoding='utf-8') as file:
        mkdocs_content = yaml.safe_load(file)
    
    # Create mappings nav entries
    mappings_nav = []
    for system_name in config.keys():
        title = system_name.replace('_', ' ').title()
        filename = f"mappings/{system_name.lower().replace('_', '-')}.md"
        mappings_nav.append({title: filename})
    
    # Update nav structure
    nav = mkdocs_content.get('nav', [])
    
    # Find or create mappings section
    mappings_section_found = False
    for i, item in enumerate(nav):
        if isinstance(item, dict) and 'Mappings' in item:
            nav[i]['Mappings'] = mappings_nav
            mappings_section_found = True
            break
    
    if not mappings_section_found:
        nav.append({'Mappings': mappings_nav})
    
    mkdocs_content['nav'] = nav
    
    # Write updated mkdocs.yaml
    with open(mkdocs_path, 'w', encoding='utf-8') as file:
        yaml.dump(mkdocs_content, file, default_flow_style=False, sort_keys=False)

def main():
    """Main function"""
    try:
        print("📖 Loading config from config/config.yaml...")
        config = load_config()
        
        # Ensure docs/mappings directory exists
        mappings_dir = Path("docs/mappings")
        mappings_dir.mkdir(parents=True, exist_ok=True)
        
        print("📝 Creating markdown files...")
        
        # Create a markdown file for each top-level key
        for system_name, system_data in config.items():
            markdown_content = create_markdown_table(system_name, system_data)
            
            # Create filename from system name
            filename = f"{system_name.lower().replace('_', '-')}.md"
            file_path = mappings_dir / filename
            
            # Write markdown file
            with open(file_path, 'w', encoding='utf-8') as file:
                file.write(markdown_content)
            
            print(f"✅ Created {file_path}")
        
        print("🔧 Updating mkdocs.yaml navigation...")
        update_mkdocs_nav(config)
        print("✅ Updated mkdocs.yaml")
        
        print(f"🎉 Successfully created {len(config)} markdown files and updated navigation!")
        
    except Exception as e:
        print(f"❌ Error: {e}")
        return 1
    
    return 0

if __name__ == "__main__":
    exit(main())