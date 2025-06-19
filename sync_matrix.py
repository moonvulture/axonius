#!/usr/bin/env python3
"""
Simple script to read field mappings from config/config.yaml and update the JavaScript data 
in docs/relationship_matrix.html
"""

import yaml
import re
from pathlib import Path

def load_config():
    """Load field mappings from config/config.yaml"""
    config_path = Path("config/config.yaml")
    
    if not config_path.exists():
        raise FileNotFoundError(f"Configuration file not found: {config_path}")
    
    with open(config_path, 'r', encoding='utf-8') as file:
        return yaml.safe_load(file)

def convert_to_js_data(config):
    """Convert YAML config to JavaScript dataConfig object"""
    
    js_data = {}
    
    for system_name, system_data in config.items():
        # Clean up system name for display
        display_name = system_name.replace('_', ' ').title()
        
        description = system_data.get('description', '')
        fields = system_data.get('fields', {})
        
        mappings = []
        
        # Handle different field structures
        if isinstance(fields, dict):
            # Dictionary structure (like axonius_users)
            for source_field, field_data in fields.items():
                mappings.append({
                    'elasticField': field_data.get('elastic_field', ''),
                    'sourceField': source_field,
                    'description': field_data.get('description', '')
                })
        
        elif isinstance(fields, list):
            # List structure (like axonius_devices, cisco_ise, etc.)
            for field_item in fields:
                mappings.append({
                    'elasticField': field_item.get('elastic_field', ''),
                    'sourceField': field_item.get('field', ''),
                    'description': field_item.get('description', '')
                })
        
        js_data[display_name] = {
            'description': description,
            'mappings': mappings
        }
    
    return js_data

def format_js_object(data, indent=0):
    """Format Python dict as JavaScript object string"""
    spaces = "    " * indent
    
    if isinstance(data, dict):
        if not data:
            return "{}"
        
        items = []
        for key, value in data.items():
            formatted_value = format_js_object(value, indent + 1)
            items.append(f'{spaces}    "{key}": {formatted_value}')
        
        return "{\n" + ",\n".join(items) + f"\n{spaces}}}"
    
    elif isinstance(data, list):
        if not data:
            return "[]"
        
        items = []
        for item in data:
            formatted_item = format_js_object(item, indent + 1)
            items.append(f"{spaces}    {formatted_item}")
        
        return "[\n" + ",\n".join(items) + f"\n{spaces}]"
    
    elif isinstance(data, str):
        # Escape quotes and newlines
        escaped = data.replace('\\', '\\\\').replace('"', '\\"').replace('\n', '\\n')
        return f'"{escaped}"'
    
    else:
        return str(data)

def update_html_file(js_data):
    """Update the JavaScript data in the existing HTML file"""
    
    html_path = Path("docs/relationship_matrix.html")
    
    if not html_path.exists():
        raise FileNotFoundError(f"HTML file not found: {html_path}")
    
    # Read existing HTML
    with open(html_path, 'r', encoding='utf-8') as file:
        html_content = file.read()
    
    # Format the JavaScript object
    js_object_str = format_js_object(js_data, 2)
    
    # Create the new dataConfig assignment
    new_data_config = f"        const dataConfig = {js_object_str};"
    
    # Replace the dataConfig assignment using regex
    pattern = r'(\s+const dataConfig = )({[\s\S]*?});'
    
    if re.search(pattern, html_content):
        updated_content = re.sub(pattern, new_data_config, html_content)
    else:
        raise ValueError("Could not find dataConfig assignment in HTML file")
    
    # Write updated HTML back
    with open(html_path, 'w', encoding='utf-8') as file:
        file.write(updated_content)

def main():
    """Main function"""
    try:
        print("📖 Loading config from config/config.yaml...")
        config = load_config()
        
        print("🔄 Converting to JavaScript format...")
        js_data = convert_to_js_data(config)
        
        print("📝 Updating docs/relationship_matrix.html...")
        update_html_file(js_data)
        
        print("✅ Successfully updated relationship matrix!")
        
    except Exception as e:
        print(f"❌ Error: {e}")
        return 1
    
    return 0

if __name__ == "__main__":
    exit(main())