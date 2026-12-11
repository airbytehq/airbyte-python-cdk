#
# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
#

"""Tests for the limits on which classes a custom component `class_name` can load."""

import importlib
import logging
import sys
from collections import OrderedDict
from copy import deepcopy
from types import ModuleType
from typing import Any, Iterable, List, Mapping, Optional

import pytest
import requests

from airbyte_cdk.sources.declarative.concurrent_declarative_source import (
    ConcurrentDeclarativeSource,
)
from airbyte_cdk.sources.declarative.extractors.record_extractor import RecordExtractor
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    CustomRecordExtractor as CustomRecordExtractorModel,
)
from airbyte_cdk.sources.declarative.parsers import model_to_component_factory
from airbyte_cdk.sources.declarative.parsers.custom_code_compiler import (
    COMPONENTS_MODULE_NAME,
    ENV_VAR_ALLOW_CUSTOM_CODE,
    SDM_COMPONENTS_MODULE_NAME,
    AirbyteCustomCodeNotPermittedError,
    AirbyteCustomComponentNotPermittedError,
    get_custom_component_class_names,
    get_custom_component_namespace,
    is_module_within_namespaces,
)
from airbyte_cdk.sources.declarative.parsers.model_to_component_factory import (
    ModelToComponentFactory,
)

_THIS_MODULE = __name__

NOT_A_CLASS = {"some": "value"}


def not_a_class() -> None:
    return None


class SampleExtractor(RecordExtractor):
    def extract_records(self, response: requests.Response) -> Iterable[Mapping[str, Any]]:
        return []


class OtherSampleExtractor(RecordExtractor):
    def extract_records(self, response: requests.Response) -> Iterable[Mapping[str, Any]]:
        return []


class SampleClassWithoutInterface:
    pass


class SampleSource(ConcurrentDeclarativeSource):
    """Stands for the source class a connector defines in its own package."""


@pytest.fixture(name="flag_off", autouse=True)
def _flag_off(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(ENV_VAR_ALLOW_CUSTOM_CODE, raising=False)


@pytest.fixture(name="components_module")
def _components_module(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    """Register a components module the way a manifest-only connector's `components.py` is."""
    module = ModuleType(COMPONENTS_MODULE_NAME)
    exec(
        "import collections\n"
        "from collections import OrderedDict\n"
        "\n"
        "class ShippedComponent:\n"
        "    pass\n"
        "\n"
        "def shipped_function():\n"
        "    return None\n",
        module.__dict__,
    )
    monkeypatch.setitem(sys.modules, COMPONENTS_MODULE_NAME, module)
    monkeypatch.setitem(sys.modules, SDM_COMPONENTS_MODULE_NAME, module)
    return module


def _resolve(factory: ModelToComponentFactory, class_name: str) -> Any:
    return factory._get_class_from_fully_qualified_class_name(class_name)


def _fail_on_import(monkeypatch: pytest.MonkeyPatch) -> None:
    def _import_module(name: str, *args: Any, **kwargs: Any) -> ModuleType:
        raise AssertionError(f"Module `{name}` must not be imported for a refused `class_name`")

    monkeypatch.setattr(model_to_component_factory.importlib, "import_module", _import_module)


@pytest.mark.parametrize(
    "class_name",
    [
        pytest.param(f"{SDM_COMPONENTS_MODULE_NAME}.ShippedComponent", id="sdm_components_module"),
        pytest.param(f"{COMPONENTS_MODULE_NAME}.ShippedComponent", id="components_module"),
    ],
)
def test_class_in_components_module_is_loaded(components_module: ModuleType, class_name: str):
    assert _resolve(ModelToComponentFactory(), class_name) is components_module.ShippedComponent


def test_class_in_connector_namespace_is_loaded():
    factory = ModelToComponentFactory(custom_component_namespaces=["unit_tests"])

    assert _resolve(factory, f"{_THIS_MODULE}.SampleExtractor") is SampleExtractor


def test_custom_component_in_connector_namespace_is_created():
    factory = ModelToComponentFactory(custom_component_namespaces=["unit_tests"])

    component = factory.create_component(
        CustomRecordExtractorModel,
        {"type": "CustomRecordExtractor", "class_name": f"{_THIS_MODULE}.SampleExtractor"},
        {},
    )

    assert isinstance(component, SampleExtractor)


@pytest.mark.parametrize(
    "namespaces, class_name",
    [
        pytest.param(None, "collections.OrderedDict", id="stdlib_class"),
        pytest.param(None, "json.decoder.JSONDecoder", id="stdlib_submodule_class"),
        pytest.param(None, "os.getcwd", id="stdlib_function"),
        pytest.param(
            None,
            "airbyte_cdk.sources.declarative.extractors.DpathExtractor",
            id="cdk_class",
        ),
        pytest.param(None, f"{_THIS_MODULE}.SampleExtractor", id="namespace_not_configured"),
        pytest.param(["unit_tests"], "unit_tests_other.SomeClass", id="namespace_name_prefix"),
        pytest.param(["unit_tests"], "SampleExtractor", id="no_module"),
        pytest.param(
            None,
            "source_declarative_manifest.collections.OrderedDict",
            id="other_module_under_sdm_prefix",
        ),
    ],
)
def test_class_outside_connector_namespace_is_refused(
    namespaces: Optional[List[str]], class_name: str, monkeypatch: pytest.MonkeyPatch
):
    factory = ModelToComponentFactory(custom_component_namespaces=namespaces)
    _fail_on_import(monkeypatch)

    with pytest.raises(AirbyteCustomComponentNotPermittedError) as error:
        _resolve(factory, class_name)

    assert class_name in str(error.value)
    assert SDM_COMPONENTS_MODULE_NAME in str(error.value)


def test_custom_component_outside_connector_namespace_is_not_created(
    monkeypatch: pytest.MonkeyPatch,
):
    factory = ModelToComponentFactory(custom_component_namespaces=["unit_tests"])
    _fail_on_import(monkeypatch)

    with pytest.raises(AirbyteCustomComponentNotPermittedError):
        factory.create_component(
            CustomRecordExtractorModel,
            {"type": "CustomRecordExtractor", "class_name": "collections.OrderedDict"},
            {},
        )


def test_refusal_is_a_custom_code_not_permitted_error():
    with pytest.raises(AirbyteCustomCodeNotPermittedError):
        _resolve(ModelToComponentFactory(), "collections.OrderedDict")


@pytest.mark.parametrize(
    "class_name",
    [
        pytest.param(f"{_THIS_MODULE}.not_a_class", id="function"),
        pytest.param(f"{_THIS_MODULE}.NOT_A_CLASS", id="module_attribute"),
        pytest.param(f"{_THIS_MODULE}.importlib", id="module"),
        pytest.param(f"{SDM_COMPONENTS_MODULE_NAME}.shipped_function", id="components_function"),
        pytest.param(f"{SDM_COMPONENTS_MODULE_NAME}.collections", id="components_module_import"),
    ],
)
def test_name_that_is_not_a_class_is_refused(components_module: ModuleType, class_name: str):
    factory = ModelToComponentFactory(custom_component_namespaces=["unit_tests"])

    with pytest.raises(AirbyteCustomComponentNotPermittedError, match="does not name a class"):
        _resolve(factory, class_name)


@pytest.mark.parametrize(
    "class_name",
    [
        pytest.param(f"{_THIS_MODULE}.OrderedDict", id="imported_into_connector_module"),
        pytest.param(f"{SDM_COMPONENTS_MODULE_NAME}.OrderedDict", id="imported_into_components"),
    ],
)
def test_class_imported_from_outside_the_connector_namespace_is_refused(
    components_module: ModuleType, class_name: str
):
    factory = ModelToComponentFactory(custom_component_namespaces=["unit_tests"])

    with pytest.raises(AirbyteCustomComponentNotPermittedError, match="defined in module"):
        _resolve(factory, class_name)


def test_class_listed_by_name_is_loaded():
    factory = ModelToComponentFactory(custom_component_class_names=["collections.OrderedDict"])

    assert _resolve(factory, "collections.OrderedDict") is OrderedDict
    with pytest.raises(AirbyteCustomComponentNotPermittedError):
        _resolve(factory, "collections.Counter")


def test_name_listed_by_name_still_has_to_be_a_class():
    factory = ModelToComponentFactory(custom_component_class_names=["os.getcwd"])

    with pytest.raises(AirbyteCustomComponentNotPermittedError, match="does not name a class"):
        _resolve(factory, "os.getcwd")


def test_missing_class_in_connector_namespace_raises_value_error():
    factory = ModelToComponentFactory(custom_component_namespaces=["unit_tests"])

    with pytest.raises(ValueError, match="Could not load class"):
        _resolve(factory, f"{_THIS_MODULE}.DoesNotExist")


@pytest.mark.parametrize(
    "class_name, expected",
    [
        pytest.param("collections.OrderedDict", OrderedDict, id="class_outside_namespace"),
        pytest.param(f"{_THIS_MODULE}.not_a_class", not_a_class, id="function"),
        pytest.param(f"{_THIS_MODULE}.SampleExtractor", SampleExtractor, id="class_in_test_module"),
    ],
)
@pytest.mark.parametrize("trusted", [True, False])
def test_rules_do_not_apply_when_custom_code_is_permitted(
    class_name: str, expected: Any, trusted: bool, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setenv(ENV_VAR_ALLOW_CUSTOM_CODE, "true")
    factory = ModelToComponentFactory(custom_components_trusted=trusted)

    assert _resolve(factory, class_name) is expected


@pytest.mark.parametrize(
    "class_name",
    [
        pytest.param(f"{_THIS_MODULE}.SampleExtractor", id="class_in_connector_namespace"),
        pytest.param("collections.OrderedDict", id="class_outside_namespace"),
    ],
)
def test_untrusted_factory_refuses_every_class_name(
    class_name: str, monkeypatch: pytest.MonkeyPatch
):
    factory = ModelToComponentFactory(
        custom_components_trusted=False,
        custom_component_namespaces=["unit_tests"],
        custom_component_class_names=[class_name],
    )
    _fail_on_import(monkeypatch)

    with pytest.raises(AirbyteCustomCodeNotPermittedError):
        _resolve(factory, class_name)
    with pytest.raises(AirbyteCustomCodeNotPermittedError):
        factory.create_component(
            CustomRecordExtractorModel,
            {"type": "CustomRecordExtractor", "class_name": class_name},
            {},
        )


def test_warning_is_logged_once_when_class_does_not_extend_the_expected_interface(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setattr(model_to_component_factory, "_WARNED_CUSTOM_COMPONENT_INTERFACES", set())
    factory = ModelToComponentFactory(custom_component_namespaces=["unit_tests"])
    definition = {
        "type": "CustomRecordExtractor",
        "class_name": f"{_THIS_MODULE}.SampleClassWithoutInterface",
    }

    with caplog.at_level(logging.WARNING, logger="airbyte.model_to_component_factory"):
        first = factory.create_component(CustomRecordExtractorModel, deepcopy(definition), {})
        factory.create_component(CustomRecordExtractorModel, deepcopy(definition), {})

    assert isinstance(first, SampleClassWithoutInterface)
    warnings = [record for record in caplog.records if "RecordExtractor" in record.getMessage()]
    assert len(warnings) == 1
    assert "SampleClassWithoutInterface" in warnings[0].getMessage()


def test_no_warning_is_logged_when_class_extends_the_expected_interface(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setattr(model_to_component_factory, "_WARNED_CUSTOM_COMPONENT_INTERFACES", set())
    factory = ModelToComponentFactory(custom_component_namespaces=["unit_tests"])

    with caplog.at_level(logging.WARNING, logger="airbyte.model_to_component_factory"):
        factory.create_component(
            CustomRecordExtractorModel,
            {"type": "CustomRecordExtractor", "class_name": f"{_THIS_MODULE}.SampleExtractor"},
            {},
        )

    assert not [record for record in caplog.records if "does not extend" in record.getMessage()]


@pytest.mark.parametrize(
    "module_name, namespaces, expected",
    [
        pytest.param("source_x", ["source_x"], True, id="namespace_itself"),
        pytest.param("source_x.components", ["source_x"], True, id="submodule"),
        pytest.param("source_x.a.b", ["source_y", "source_x"], True, id="nested_submodule"),
        pytest.param("source_xy.components", ["source_x"], False, id="name_prefix_only"),
        pytest.param("components_extra", ["components"], False, id="components_name_prefix"),
        pytest.param("", ["source_x"], False, id="empty_module"),
        pytest.param("source_x", [""], False, id="empty_namespace"),
        pytest.param("source_x", [], False, id="no_namespaces"),
    ],
)
def test_is_module_within_namespaces(module_name: str, namespaces: List[str], expected: bool):
    assert is_module_within_namespaces(module_name, namespaces) is expected


def test_get_custom_component_namespace():
    assert get_custom_component_namespace(SampleSource) == "unit_tests"
    assert get_custom_component_namespace(ConcurrentDeclarativeSource) is None
    assert (
        get_custom_component_namespace(
            type("SourceLocalYaml", (), {"__module__": "source_declarative_manifest.run"})
        )
        is None
    )


def test_get_custom_component_class_names():
    manifest = {
        "definitions": {"extractor": {"type": "CustomRecordExtractor", "class_name": "a.b.C"}},
        "streams": [
            {"retriever": {"requester": {"class_name": "a.d.E"}}},
            {"schema": {"properties": {"class_name": {"type": "string"}}}},
            {
                "components_mapping": [
                    {"field_path": ["retriever", "requester", "class_name"], "value": "a.f.G"},
                    {"field_path": ["retriever", "requester", "path"], "value": "a.h.I"},
                ]
            },
        ],
    }

    assert get_custom_component_class_names(manifest) == {"a.b.C", "a.d.E", "a.f.G"}


def _manifest(
    extractor_class_name: str, components_mapping: Optional[List[Mapping[str, Any]]] = None
) -> Mapping[str, Any]:
    stream = {
        "type": "DeclarativeStream",
        "name": "items",
        "primary_key": [],
        "schema_loader": {"type": "InlineSchemaLoader", "schema": {"type": "object"}},
        "retriever": {
            "type": "SimpleRetriever",
            "requester": {
                "type": "HttpRequester",
                "url_base": "https://api.test.com",
                "path": "/items",
                "http_method": "GET",
            },
            "record_selector": {
                "type": "RecordSelector",
                "extractor": {
                    "type": "CustomRecordExtractor",
                    "class_name": extractor_class_name,
                },
            },
        },
    }
    manifest: dict[str, Any] = {
        "version": "6.7.0",
        "type": "DeclarativeSource",
        "check": {"type": "CheckStream", "stream_names": ["items"]},
    }
    if components_mapping is None:
        manifest["streams"] = [stream]
    else:
        manifest["dynamic_streams"] = [
            {
                "type": "DynamicDeclarativeStream",
                "stream_template": stream,
                "components_resolver": {
                    "type": "ConfigComponentsResolver",
                    "stream_config": {"type": "StreamConfig", "configs_pointer": ["items"]},
                    "components_mapping": components_mapping,
                },
            }
        ]
    return manifest


_EXTRACTOR_CLASS_NAME_MAPPING = [
    {
        "type": "ComponentMappingDefinition",
        "field_path": ["name"],
        "value": "{{ components_values['name'] }}",
    },
    {
        "type": "ComponentMappingDefinition",
        "field_path": ["retriever", "record_selector", "extractor", "class_name"],
        "value": "{{ components_values['extractor'] }}",
    },
]


def _source(
    manifest: Mapping[str, Any],
    config: Mapping[str, Any],
    source_class: type = ConcurrentDeclarativeSource,
    **kwargs: Any,
) -> ConcurrentDeclarativeSource:
    return source_class(  # type: ignore[no-any-return]
        source_config=manifest, config=config, catalog=None, state=None, **kwargs
    )


def _extractor(stream: Any) -> Any:
    return (
        stream._stream_partition_generator._partition_factory._retriever.record_selector.extractor
    )


def test_source_loads_the_classes_its_manifest_names():
    source = _source(_manifest(f"{_THIS_MODULE}.SampleExtractor"), config={})

    streams = source.streams(config={})

    assert isinstance(_extractor(streams[0]), SampleExtractor)


def test_source_loads_classes_from_the_package_of_its_source_class():
    config = {"items": [{"name": "first", "extractor": f"{_THIS_MODULE}.OtherSampleExtractor"}]}
    source = _source(
        _manifest(f"{_THIS_MODULE}.SampleExtractor", _EXTRACTOR_CLASS_NAME_MAPPING),
        config=config,
        source_class=SampleSource,
    )

    streams = source.streams(config=config)

    assert isinstance(_extractor(streams[0]), OtherSampleExtractor)


def test_source_loads_classes_from_explicit_namespaces():
    config = {"items": [{"name": "first", "extractor": f"{_THIS_MODULE}.OtherSampleExtractor"}]}
    source = _source(
        _manifest(f"{_THIS_MODULE}.SampleExtractor", _EXTRACTOR_CLASS_NAME_MAPPING),
        config=config,
        custom_component_namespaces=["unit_tests"],
    )

    streams = source.streams(config=config)

    assert isinstance(_extractor(streams[0]), OtherSampleExtractor)


@pytest.mark.parametrize(
    "source_class, resolved_class_name",
    [
        pytest.param(SampleSource, "collections.OrderedDict", id="outside_the_source_package"),
        pytest.param(
            ConcurrentDeclarativeSource,
            f"{_THIS_MODULE}.OtherSampleExtractor",
            id="not_named_by_the_manifest",
        ),
    ],
)
def test_dynamic_stream_resolved_to_a_class_outside_the_connector_namespace_is_refused(
    source_class: type, resolved_class_name: str
):
    config = {"items": [{"name": "first", "extractor": resolved_class_name}]}
    source = _source(
        _manifest(f"{_THIS_MODULE}.SampleExtractor", _EXTRACTOR_CLASS_NAME_MAPPING),
        config=config,
        source_class=source_class,
    )

    with pytest.raises(AirbyteCustomComponentNotPermittedError) as error:
        source.streams(config=config)

    assert resolved_class_name in str(error.value)


def test_dynamic_stream_resolved_to_the_class_the_manifest_names_is_loaded():
    config = {"items": [{"name": "first", "extractor": f"{_THIS_MODULE}.SampleExtractor"}]}
    source = _source(
        _manifest(f"{_THIS_MODULE}.SampleExtractor", _EXTRACTOR_CLASS_NAME_MAPPING), config=config
    )

    streams = source.streams(config=config)

    assert isinstance(_extractor(streams[0]), SampleExtractor)


def test_source_config_cannot_widen_the_connector_namespace():
    config = {
        "items": [{"name": "first", "extractor": "collections.OrderedDict"}],
        "custom_component_namespaces": ["collections"],
        "custom_component_class_names": ["collections.OrderedDict"],
        "class_name": "collections.OrderedDict",
    }
    source = _source(
        _manifest(f"{_THIS_MODULE}.SampleExtractor", _EXTRACTOR_CLASS_NAME_MAPPING),
        config=config,
        source_class=SampleSource,
    )

    with pytest.raises(AirbyteCustomComponentNotPermittedError):
        source.streams(config=config)


def test_untrusted_source_does_not_load_the_classes_its_manifest_names():
    source = _source(
        _manifest(f"{_THIS_MODULE}.SampleExtractor"),
        config={},
        source_class=SampleSource,
        custom_components_trusted=False,
    )

    with pytest.raises(AirbyteCustomCodeNotPermittedError):
        source.streams(config={})


def test_get_custom_component_class_names_resolves_manifest_references():
    manifest = {
        "definitions": {
            "extractor_class": "a.b.C",
            "mapped_class": "a.d.E",
            "extractor": {"type": "CustomRecordExtractor", "class_name": "a.f.G"},
        },
        "streams": [
            {
                "extractor": {
                    "type": "CustomRecordExtractor",
                    "class_name": "#/definitions/extractor_class",
                },
                "other_extractor": {"$ref": "#/definitions/extractor"},
                "components_mapping": [
                    {
                        "field_path": ["retriever", "requester", "class_name"],
                        "value": "#/definitions/mapped_class",
                    }
                ],
            }
        ],
    }

    assert get_custom_component_class_names(manifest) == {"a.b.C", "a.d.E", "a.f.G"}


def test_get_custom_component_class_names_keeps_manifest_with_invalid_reference():
    manifest = {
        "streams": [
            {"type": "CustomRecordExtractor", "class_name": "a.b.C"},
            {"type": "CustomRecordExtractor", "class_name": "#/definitions/missing"},
        ]
    }

    assert "a.b.C" in get_custom_component_class_names(manifest)
