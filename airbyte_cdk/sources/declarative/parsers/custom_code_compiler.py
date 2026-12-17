"""Contains functions to compile custom code from text."""

import hashlib
import os
import sys
from collections.abc import Iterable, Mapping
from types import ModuleType
from typing import Any, Literal, cast

ChecksumType = Literal["md5", "sha256"]
CHECKSUM_FUNCTIONS = {
    "md5": hashlib.md5,
    "sha256": hashlib.sha256,
}
COMPONENTS_MODULE_NAME = "components"
SDM_COMPONENTS_MODULE_NAME = "source_declarative_manifest.components"
INJECTED_MANIFEST = "__injected_declarative_manifest"
INJECTED_COMPONENTS_PY = "__injected_components_py"
INJECTED_COMPONENTS_PY_CHECKSUMS = "__injected_components_py_checksums"
ENV_VAR_ALLOW_CUSTOM_CODE = "AIRBYTE_ENABLE_UNSAFE_CODE"
# Top-level packages that never count as a connector's own package. The CDK is not a connector,
# and a manifest-only connector only ships `source_declarative_manifest.components`, which is
# always allowed, next to the CDK's own entrypoint code.
_NON_CONNECTOR_PACKAGES = frozenset(
    {"airbyte_cdk", "source_declarative_manifest", "builtins", "__main__", "__mp_main__"}
)


class AirbyteCodeTamperedError(Exception):
    """Raised when the connector's components module does not match its checksum.

    This is a fatal error, as it can be a sign of code tampering.
    """


class AirbyteCustomCodeNotPermittedError(Exception):
    """Raised when custom code is attempted to be run in an environment that does not support it."""

    def __init__(self) -> None:
        super().__init__(
            "Custom connector code is not permitted in this environment. "
            "If you need to run custom code, please ask your administrator to set the `AIRBYTE_ENABLE_UNSAFE_CODE` "
            "environment variable to 'true' in your Airbyte environment. "
            "If you see this message in Airbyte Cloud, your workspace does not allow executing "
            "custom connector code."
        )


class AirbyteCustomComponentNotPermittedError(AirbyteCustomCodeNotPermittedError):
    """Raised when a custom component `class_name` is not one the connector is allowed to load."""

    def __init__(
        self,
        class_name: str,
        allowed_namespaces: Iterable[str],
        reason: str,
    ) -> None:
        self.class_name = class_name
        self.allowed_namespaces = tuple(allowed_namespaces)
        # Skip the parent's fixed message: this error names the refused `class_name` instead.
        Exception.__init__(
            self,
            f"Custom component class `{class_name}` is not permitted: {reason}. "
            "Custom components can only be loaded from the connector's own modules: "
            f"{', '.join(f'`{namespace}`' for namespace in self.allowed_namespaces)}.",
        )


def is_module_within_namespaces(module_name: str, namespaces: Iterable[str]) -> bool:
    """Return `True` if `module_name` is one of `namespaces` or a submodule of one of them."""
    return any(
        module_name == namespace or module_name.startswith(f"{namespace}.")
        for namespace in namespaces
        if namespace
    )


def get_custom_component_namespace(source_class: type) -> str | None:
    """Return the top-level package that a connector's source class is defined in.

    A connector packaged as a Python module defines its source class inside its own package, and
    its custom components live in that same package. Returns `None` for source classes that are
    defined in the CDK itself or in the `source-declarative-manifest` entrypoint.
    """
    top_level_package = (getattr(source_class, "__module__", None) or "").split(".")[0]
    if not top_level_package or top_level_package in _NON_CONNECTOR_PACKAGES:
        return None
    return top_level_package


def get_custom_component_class_names(manifest: Any) -> frozenset[str]:
    """Return every `class_name` value written in a manifest.

    This covers the `class_name` of each component, and the `value` of each mapping definition
    whose `field_path` ends in `class_name`. It is meant to be called with the manifest a
    connector ships, before any part of it is resolved against the source config or API responses.

    References inside the manifest (`#/definitions/...` and `$ref`) are resolved first, so a
    `class_name` that points at another part of the same manifest is collected as the name it
    points at. Resolving references only reads the manifest itself.
    """
    class_names: set[str] = set()
    pending: list[Any] = [_resolve_manifest_references(manifest)]
    while pending:
        node = pending.pop()
        if isinstance(node, Mapping):
            class_name = node.get("class_name")
            if isinstance(class_name, str) and class_name:
                class_names.add(class_name)
            field_path = node.get("field_path")
            mapped_value = node.get("value")
            if (
                isinstance(field_path, (list, tuple))
                and field_path
                and field_path[-1] == "class_name"
                and isinstance(mapped_value, str)
                and mapped_value
            ):
                class_names.add(mapped_value)
            pending.extend(node.values())
        elif isinstance(node, (list, tuple)):
            pending.extend(node)
    return frozenset(class_names)


def _resolve_manifest_references(manifest: Any) -> Any:
    """Return the manifest with its internal references resolved, or as it is if that fails."""
    if not isinstance(manifest, Mapping):
        return manifest

    # Imported here because the reference resolver is not needed by the rest of this module.
    from airbyte_cdk.sources.declarative.parsers.manifest_reference_resolver import (
        ManifestReferenceResolver,
    )

    try:
        return ManifestReferenceResolver().preprocess_manifest(manifest)
    except Exception:
        # An invalid reference is reported when the source pre-processes the manifest.
        return manifest


def _hash_text(input_text: str, hash_type: str = "md5") -> str:
    """Return the hash of the input text using the specified hash type."""
    if not input_text:
        raise ValueError("Hash input text cannot be empty.")

    hash_object = CHECKSUM_FUNCTIONS[hash_type]()
    hash_object.update(input_text.encode())
    return hash_object.hexdigest()


def custom_code_execution_permitted() -> bool:
    """Return `True` if custom code execution is permitted, otherwise `False`.

    Custom code execution is permitted if the `AIRBYTE_ENABLE_UNSAFE_CODE` environment variable is set to 'true'.
    """
    return os.environ.get(ENV_VAR_ALLOW_CUSTOM_CODE, "").lower() == "true"


def validate_python_code(
    code_text: str,
    checksums: dict[str, str] | None,
) -> None:
    """Validate the provided Python code text against the provided checksums.

    Currently we fail if no checksums are provided, although this may change in the future.
    """
    if not code_text:
        # No code provided, nothing to validate.
        return

    if not checksums:
        raise ValueError(f"A checksum is required to validate the code. Received: {checksums}")

    for checksum_type, checksum in checksums.items():
        if checksum_type not in CHECKSUM_FUNCTIONS:
            raise ValueError(
                f"Unsupported checksum type: {checksum_type}. Supported checksum types are: {CHECKSUM_FUNCTIONS.keys()}"
            )

        calculated_checksum = _hash_text(code_text, checksum_type)
        if calculated_checksum != checksum:
            raise AirbyteCodeTamperedError(
                f"{checksum_type} checksum does not match."
                + str(
                    {
                        "expected_checksum": checksum,
                        "actual_checksum": calculated_checksum,
                    }
                ),
            )


def get_registered_components_module(
    config: Mapping[str, Any] | None,
) -> ModuleType | None:
    """Get a components module object based on the provided config.

    If custom python components is provided, this will be loaded. Otherwise, we will
    attempt to load from the `components` module already imported/registered in sys.modules.

    If custom `components.py` text is provided in config, it will be registered with sys.modules
    so that it can be later imported by manifest declarations which reference the provided classes.

    Returns `None` if no components is provided and the `components` module is not found.
    """
    if config and config.get(INJECTED_COMPONENTS_PY, None):
        if not custom_code_execution_permitted():
            raise AirbyteCustomCodeNotPermittedError

        # Create a new module object and execute the provided Python code text within it
        python_text: str = config[INJECTED_COMPONENTS_PY]
        return register_components_module_from_string(
            components_py_text=python_text,
            checksums=config.get(INJECTED_COMPONENTS_PY_CHECKSUMS, None),
        )

    # Check for `components` or `source_declarative_manifest.components`.
    if SDM_COMPONENTS_MODULE_NAME in sys.modules:
        return cast(ModuleType, sys.modules.get(SDM_COMPONENTS_MODULE_NAME))

    if COMPONENTS_MODULE_NAME in sys.modules:
        return cast(ModuleType, sys.modules.get(COMPONENTS_MODULE_NAME))

    # Could not find module 'components' in `sys.modules`
    # and INJECTED_COMPONENTS_PY was not provided in config.
    return None


def register_components_module_from_string(
    components_py_text: str,
    checksums: dict[str, Any] | None,
) -> ModuleType:
    """Load and return the components module from a provided string containing the python code.

    The text is executed, so this requires custom code execution to be permitted, whoever the
    caller is.
    """
    if not custom_code_execution_permitted():
        raise AirbyteCustomCodeNotPermittedError

    # First validate the code
    validate_python_code(
        code_text=components_py_text,
        checksums=checksums,
    )

    # Create a new module object
    components_module = ModuleType(name=COMPONENTS_MODULE_NAME)

    # Execute the module text in the module's namespace
    exec(components_py_text, components_module.__dict__)

    # Register the module in `sys.modules`` so it can be imported as
    # `source_declarative_manifest.components` and/or `components`.
    sys.modules[SDM_COMPONENTS_MODULE_NAME] = components_module
    sys.modules[COMPONENTS_MODULE_NAME] = components_module

    # Now you can import and use the module
    return components_module
