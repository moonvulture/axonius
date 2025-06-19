#!/usr/bin/env python3
"""
Script to sync YAML configuration with the interactive relationship matrix HTML file.
This script reads your data source config and updates the JavaScript data in the HTML file.
"""

import yaml
import json
import re
import argparse
from pathlib import Path
from typing import Dict, Any, List

def load_config(config_path: str) -> Dict[str, Any]:
    """Load the YAML configuration file."""
    with open(config_path, 'r') as file:
        return yaml.safe_load(file)

def transform_config_to_matrix_data(config: Dict[str, Any]) -> Dict[str, Any]:
    """
    Transform the YAML config structure to the matrix JavaScript format.
    
    Handles multiple input formats:
    
    1. Your current format:
    Axonius:
      Users:
        Fields:
          Specific_data.data.username
          Specific_data.data.domain
    
    2. Enhanced format with descriptions:
    Axonius:
      Users:
        description: "User identity and access management data"
        Fields:
          - field: "specific_data.data.username"
            elastic_field: "user.name"
            description: "Primary username from identity system"
    
    3. List format:
    Axonius:
      Users:
        Fields:
          - "specific_data.data.username"
          - "specific_data.data.domain"
    """
    
    matrix_data = {}
    
    for data_source, source_config in config.items():
        for category, category_config in source_config.items():
            # Create a combined key for the data source
            source_key = f"{data_source} {category}" if category != "main" else data_source
            
            # Get description - fallback to generated description if not provided
            description = category_config.get('description', 
                f"{category} data from {data_source}")
            
            mappings = []
            
            # Handle different field formats
            fields_data = category_config.get('Fields', {})
            
            if isinstance(fields_data, dict):
                # Your current format: Fields as a dict with field names as keys
                for field_name, field_value in fields_data.items():
                    if field_value is None:
                        # Simple field name only
                        source_field = field_name
                        elastic_field = generate_elastic_field(source_field)
                        desc = f"Data field: {source_field}"
                    elif isinstance(field_value, dict):
                        # Enhanced format with elastic mapping and description
                        source_field = field_name
                        elastic_field = field_value.get('elastic_field', generate_elastic_field(source_field))
                        desc = field_value.get('description', f"Data field: {source_field}")
                    else:
                        # Field name with simple value
                        source_field = field_name
                        elastic_field = generate_elastic_field(source_field)
                        desc = f"Data field: {source_field}"
                    
                    mappings.append({
                        'elasticField': elastic_field,
                        'sourceField': source_field,
                        'description': desc
                    })
                    
            elif isinstance(fields_data, list):
                # List format
                for field_config in fields_data:
                    if isinstance(field_config, str):
                        # Simple string format - generate elastic mapping
                        source_field = field_config
                        elastic_field = generate_elastic_field(source_field)
                        desc = f"Data field: {source_field}"
                    elif isinstance(field_config, dict):
                        # Detailed format with explicit mappings
                        source_field = field_config.get('field', field_config.get('source_field', ''))
                        elastic_field = field_config.get('elastic_field', generate_elastic_field(source_field))
                        desc = field_config.get('description', f"Data field: {source_field}")
                    else:
                        continue
                    
                    mappings.append({
                        'elasticField': elastic_field,
                        'sourceField': source_field,
                        'description': desc
                    })
            
            matrix_data[source_key] = {
                'description': description,
                'mappings': mappings
            }
    
    return matrix_data

def generate_elastic_field(source_field: str) -> str:
    """
    Generate a reasonable Elastic field name from a source field.
    This is a helper function for when elastic mappings aren't explicitly provided.
    """
    # Common mappings based on field patterns
    field_lower = source_field.lower()
    
    if 'username' in field_lower or 'user_name' in field_lower:
        return 'user.name'
    elif 'domain' in field_lower:
        return 'user.domain'
    elif 'email' in field_lower:
        return 'user.email'
    elif 'hostname' in field_lower or 'host_name' in field_lower:
        return 'host.name'
    elif 'ip' in field_lower and 'address' in field_lower:
        return 'host.ip'
    elif 'mac' in field_lower:
        return 'host.mac'
    elif 'severity' in field_lower:
        return 'vulnerability.severity'
    elif 'interface' in field_lower:
        return 'network.interface.name'
    else:
        # Generic mapping based on the field structure
        parts = source_field.split('.')
        if len(parts) > 1:
            return f"data.{parts[-1]}"
        else:
            return f"field.{field_lower.replace('_', '.')}"

def update_html_file(html_path: str, matrix_data: Dict[str, Any]) -> None:
    """Update the HTML file with the new matrix data."""
    
    with open(html_path, 'r') as file:
        html_content = file.read()
    
    # Convert the matrix data to JavaScript format
    js_data = json.dumps(matrix_data, indent=12)
    
    # Find and replace the dataConfig object in the HTML
    pattern = r'const dataConfig = \{[^}]*\};'
    replacement = f'const dataConfig = {js_data};'
    
    # More robust pattern to handle nested objects
    pattern = r'const dataConfig = \{.*?\n        \};'
    
    if not re.search(pattern, html_content, re.DOTALL):
        # Fallback pattern for finding the dataConfig
        pattern = r'(const dataConfig = )(\{.*?\n\s*\};)'
        if re.search(pattern, html_content, re.DOTALL):
            html_content = re.sub(pattern, f'\\1{js_data};', html_content, flags=re.DOTALL)
        else:
            print("Warning: Could not find dataConfig in HTML file")
            return
    else:
        html_content = re.sub(pattern, replacement, html_content, flags=re.DOTALL)
    
    # Write the updated HTML back to file
    with open(html_path, 'w') as file:
        file.write(html_content)

def create_example_config(output_path: str) -> None:
    """Create an example configuration file showing the expected format."""
    
    example_config = {
        'Axonius': {
            'Users': {
                'description': 'User identity and access management data',
                'Fields': [
                    {
                        'field': 'specific_data.data.username',
                        'elastic_field': 'user.name',
                        'description': 'Primary username from identity system'
                    },
                    {
                        'field': 'specific_data.data.domain',
                        'elastic_field': 'user.domain', 
                        'description': 'Active Directory domain for the user'
                    },
                    {
                        'field': 'specific_data.data.email',
                        'elastic_field': 'user.email',
                        'description': 'Primary email address'
                    }
                ]
            },
            'Devices': {
                'description': 'Device inventory and asset management data',
                'Fields': [
                    {
                        'field': 'specific_data.data.hostname',
                        'elastic_field': 'host.name',
                        'description': 'Device hostname from asset discovery'
                    },
                    {
                        'field': 'specific_data.data.network_interfaces.ips', 
                        'elastic_field': 'host.ip',
                        'description': 'All IP addresses assigned to the device'
                    }
                ]
            }
        },
        'Cisco_ISE': {
            'Authentication': {
                'description': 'Identity Services Engine for network access control',
                'Fields': [
                    {
                        'field': 'calling-station-id',
                        'elastic_field': 'client.ip',
                        'description': 'Supplicant IP address from authentication request'
                    },
                    {
                        'field': 'called-station-id',
                        'elastic_field': 'destination.ip',
                        'description': 'ISE server IP address handling the request'
                    }
                ]
            }
        },
        'Tenable': {
            'Vulnerabilities': {
                'description': 'Vulnerability management and security scanning',
                'Fields': [
                    {
                        'field': 'asset.ipv4',
                        'elastic_field': 'host.ip',
                        'description': 'Scanned asset IP address'
                    },
                    {
                        'field': 'plugin.risk_factor',
                        'elastic_field': 'vulnerability.severity',
                        'description': 'Risk level of identified vulnerability'
                    }
                ]
            }
        }
    }
    
    with open(output_path, 'w') as file:
        yaml.dump(example_config, file, default_flow_style=False, indent=2)
    
    print(f"Example configuration created at: {output_path}")

def main():
    parser = argparse.ArgumentParser(description='Sync YAML config with relationship matrix HTML')
    parser.add_argument('--config', '-c', required=True, help='Path to YAML configuration file')
    parser.add_argument('--html', '-h', required=True, help='Path to HTML matrix file')
    parser.add_argument('--example', '-e', help='Create example config file at specified path')
    parser.add_argument('--validate', '-v', action='store_true', help='Validate config without updating HTML')
    
    args = parser.parse_args()
    
    if args.example:
        create_example_config(args.example)
        return
    
    try:
        # Load and validate the configuration
        print(f"Loading configuration from: {args.config}")
        config = load_config(args.config)
        
        # Transform to matrix format
        print("Transforming configuration to matrix format...")
        matrix_data = transform_config_to_matrix_data(config)
        
        if args.validate:
            print("Configuration validation successful!")
            print(f"Found {len(matrix_data)} data sources:")
            for source_name, source_data in matrix_data.items():
                print(f"  - {source_name}: {len(source_data['mappings'])} field mappings")
            return
        
        # Update the HTML file
        print(f"Updating HTML file: {args.html}")
        update_html_file(args.html, matrix_data)
        
        print("✅ Successfully updated relationship matrix!")
        print(f"Matrix now contains {len(matrix_data)} data sources with field mappings.")
        
    except FileNotFoundError as e:
        print(f"❌ File not found: {e}")
    except yaml.YAMLError as e:
        print(f"❌ Error parsing YAML: {e}")
    except Exception as e:
        print(f"❌ Error: {e}")

if __name__ == "__main__":
    main()