# Copyright (c) 2026 Airbyte, Inc., all rights reserved.

import pytest
from fastapi.testclient import TestClient

from airbyte_cdk.manifest_server.app import app

pytestmark = pytest.mark.usefixtures("inline_manifest_operations")

client = TestClient(app)

MANIFEST = {
    "version": "7.49.0",
    "type": "DeclarativeSource",
    "check": {"type": "CheckStream", "stream_names": ["selected"]},
    "streams": [
        {
            "type": "DeclarativeStream",
            "name": "selected",
            "primary_key": [],
            "schema_loader": {
                "type": "InlineSchemaLoader",
                "schema": {"type": "object", "properties": {}},
            },
            "retriever": {
                "type": "SimpleRetriever",
                "requester": {
                    "type": "HttpRequester",
                    "url_base": "https://api.test.com",
                    "path": "/selected",
                    "http_method": "GET",
                },
                "record_selector": {
                    "type": "RecordSelector",
                    "extractor": {"type": "DpathExtractor", "field_path": []},
                },
            },
        }
    ],
    "spec": {
        "type": "Spec",
        "connection_specification": {"type": "object"},
        "config_normalization_rules": {
            "type": "ConfigNormalizationRules",
            "validations": [
                {
                    "type": "DpathValidator",
                    "field_path": ["domain"],
                    "validation_strategy": {
                        "type": "ValidateRegex",
                        "pattern": "[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?",
                        "error_message": "Enter a single tenant label.",
                    },
                }
            ],
        },
    },
}


def test_check_reports_a_rejected_config_value_as_a_failed_check() -> None:
    response = client.post(
        "/v1/manifest/check",
        json={"manifest": MANIFEST, "config": {"domain": "example.okta.com"}},
    )

    assert response.status_code == 200
    body = response.json()
    assert body["success"] is False
    assert (
        "Configuration field 'domain' does not match the required format. "
        "Enter a single tenant label."
    ) in body["message"]
    assert "example.okta.com" not in body["message"]
