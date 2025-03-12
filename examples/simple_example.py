# Copyright (c) 2025 Mage Data. All Rights Reserved.
# This file is part of Mage Data SDK, which is licensed under a proprietary license.
# See the LICENSE file in the package root for license terms.

from magedata_sdk import (
    ConfigurationManager,
    BatchProcessor,
    AnonymizationClient,
    AnonymizationError
)
import os
import json
from typing import Dict, List, Any

client_config = ConfigurationManager.load_client_config("examples/simple_example_client_config.json")
anon_config = ConfigurationManager.load_anonymization_config("examples/simple_example_anon_config.json")

client = AnonymizationClient(
    base_url=client_config.base_url,
    anon_api_port=client_config.anon_api_port,
    analyze_api_port=client_config.analyze_api_port,
    anonymize_api_port=client_config.anonymize_api_port,
    api_key=client_config.api_key
)

processor = BatchProcessor(anon_config, client)

data = [
    {
        "email": "john.doe@example.com",
        "name": "John Doe",
        "comment": "My SSN is 234-23-2342.",
        "user_profile": {
            "alternate_name": "Billy Bonkers",
            "contact_info": "Call Billy Bonkers at 204-555-0123 or visit him at Bangalore."
        }
    }
]

anonymized_data = processor.process_batch(data)
print(f"Original Data: \n {json.dumps(data)} \n\n")
print(f"Anonymized Data: \n {json.dumps(anonymized_data)} \n\n")


