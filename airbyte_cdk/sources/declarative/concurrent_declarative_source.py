# Copyright (c) 2025 Airbyte, Inc., all rights reserved.

import json
import logging
import pkgutil
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import dataclass, field
from queue import Queue
from types import ModuleType
from typing import (
    Any,
    ClassVar,
    Dict,
    Iterator,
    List,
    Mapping,
    MutableMapping,
    Optional,
    Sequence,
    Set,
)

import meteorjson as orjson
from airbyte_protocol_dataclasses.models import AirbyteStreamStatus, Level, StreamDescriptor
from jsonschema.exceptions import ValidationError, best_match
from jsonschema.validators import validator_for

from airbyte_cdk.config_observation import (
    ConfigWithCheckOverrides,
    create_connector_config_control_message,
)
from airbyte_cdk.connector_builder.models import (
    LogMessage as ConnectorBuilderLogMessage,
)
from airbyte_cdk.manifest_migrations.migration_handler import (
    ManifestMigrationHandler,
)
from airbyte_cdk.models import (
    AirbyteCatalog,
    AirbyteConnectionStatus,
    AirbyteMessage,
    AirbyteStateMessage,
    ConfiguredAirbyteCatalog,
    ConnectorSpecification,
    FailureType,
    Status,
)
from airbyte_cdk.models.airbyte_protocol_serializers import AirbyteMessageSerializer
from airbyte_cdk.sources import Source
from airbyte_cdk.sources.concurrent_source.concurrent_source import ConcurrentSource
from airbyte_cdk.sources.connector_state_manager import ConnectorStateManager
from airbyte_cdk.sources.declarative.checks import COMPONENTS_CHECKER_TYPE_MAPPING
from airbyte_cdk.sources.declarative.checks.connection_checker import ConnectionChecker
from airbyte_cdk.sources.declarative.concurrency_level import ConcurrencyLevel
from airbyte_cdk.sources.declarative.interpolation import InterpolatedBoolean
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    ConcurrencyLevel as ConcurrencyLevelModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    DeclarativeStream as DeclarativeStreamModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    RefreshTokenUpdater as RefreshTokenUpdaterModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    Spec as SpecModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    StateDelegatingStream as StateDelegatingStreamModel,
)
from airbyte_cdk.sources.declarative.parsers.custom_code_compiler import (
    get_custom_component_class_names,
    get_custom_component_namespace,
    get_registered_components_module,
)
from airbyte_cdk.sources.declarative.parsers.manifest_component_transformer import (
    ManifestComponentTransformer,
)
from airbyte_cdk.sources.declarative.parsers.manifest_normalizer import (
    ManifestNormalizer,
)
from airbyte_cdk.sources.declarative.parsers.manifest_reference_resolver import (
    ManifestReferenceResolver,
)
from airbyte_cdk.sources.declarative.parsers.model_to_component_factory import (
    ModelToComponentFactory,
)
from airbyte_cdk.sources.declarative.partition_routers.cartesian_product_stream_slicer import (
    CartesianProductStreamSlicer,
)
from airbyte_cdk.sources.declarative.partition_routers.grouping_partition_router import (
    GroupingPartitionRouter,
)
from airbyte_cdk.sources.declarative.partition_routers.substream_partition_router import (
    SubstreamPartitionRouter,
)
from airbyte_cdk.sources.declarative.partition_routers.union_partition_router import (
    UnionPartitionRouter,
)
from airbyte_cdk.sources.declarative.resolvers import COMPONENTS_RESOLVER_TYPE_MAPPING
from airbyte_cdk.sources.declarative.spec.spec import Spec
from airbyte_cdk.sources.declarative.types import Config, ConnectionDefinition
from airbyte_cdk.sources.message.concurrent_repository import ConcurrentMessageRepository
from airbyte_cdk.sources.message.repository import InMemoryMessageRepository
from airbyte_cdk.sources.streams.concurrent.abstract_stream import AbstractStream
from airbyte_cdk.sources.streams.concurrent.default_stream import DefaultStream
from airbyte_cdk.sources.streams.concurrent.partitions.types import QueueItem
from airbyte_cdk.sources.utils.schema_helpers import NO_EXTERNAL_SCHEMA_RETRIEVAL
from airbyte_cdk.sources.utils.slice_logger import (
    AlwaysLogSliceLogger,
    DebugSliceLogger,
    SliceLogger,
)
from airbyte_cdk.utils.airbyte_secrets_utils import add_to_secrets, get_secrets
from airbyte_cdk.utils.stream_status_utils import as_airbyte_message
from airbyte_cdk.utils.traced_exception import AirbyteTracedException
from airbyte_cdk.utils.yaml_loader import safe_load_yaml


@dataclass
class TestLimits:
    __test__: ClassVar[bool] = False  # Tell Pytest this is not a Pytest class, despite its name

    DEFAULT_MAX_PAGES_PER_SLICE: ClassVar[int] = 5
    DEFAULT_MAX_SLICES: ClassVar[int] = 5
    DEFAULT_MAX_RECORDS: ClassVar[int] = 100
    DEFAULT_MAX_STREAMS: ClassVar[int] = 100

    max_records: int = field(default=DEFAULT_MAX_RECORDS)
    max_pages_per_slice: int = field(default=DEFAULT_MAX_PAGES_PER_SLICE)
    max_slices: int = field(default=DEFAULT_MAX_SLICES)
    max_streams: int = field(default=DEFAULT_MAX_STREAMS)


def get_declarative_component_schema() -> Dict[str, Any]:
    try:
        raw_component_schema = pkgutil.get_data(
            "airbyte_cdk", "sources/declarative/declarative_component_schema.yaml"
        )
        if raw_component_schema is not None:
            declarative_component_schema = safe_load_yaml(raw_component_schema)
            return declarative_component_schema  # type: ignore
        else:
            raise RuntimeError(
                "Failed to read manifest component json schema required for deduplication"
            )
    except FileNotFoundError as e:
        raise FileNotFoundError(
            f"Failed to read manifest component json schema required for deduplication: {e}"
        )


def validate_manifest(manifest: Mapping[str, Any], schema: Mapping[str, Any]) -> None:
    """Validate a manifest against the shipped component schema.

    Unit tests check the schema's metaschema, so valid manifests skip `check_schema`. On failure,
    check the schema first to surface `SchemaError`, while preserving `jsonschema.validate`'s
    best-match error as the cause with a traceback.
    """
    validator_class = validator_for(schema)
    try:
        error = best_match(
            validator_class(schema, registry=NO_EXTERNAL_SCHEMA_RETRIEVAL).iter_errors(manifest)
        )
        if error is not None:
            raise error
    except ValidationError as e:
        validator_class.check_schema(schema)
        raise ValidationError(
            "Validation against json schema defined in declarative_component_schema.yaml schema failed"
        ) from e
    except Exception:
        validator_class.check_schema(schema)
        raise


class ConcurrentDeclarativeSource(Source):
    # By default, we defer to a value of 2. A value lower than could cause a PartitionEnqueuer to be stuck in a state of deadlock
    # because it has hit the limit of futures but not partition reader is consuming them.
    _LOWEST_SAFE_CONCURRENCY_LEVEL = 2

    # Component types that hold the connector config and can write it back. `refresh_token_updater` is
    # declared on `OAuthAuthenticator` alone; `CustomAuthenticator` is the type the transformer injects
    # for a `class_name` component.
    _CONFIG_PERSISTING_AUTHENTICATOR_TYPES = frozenset(
        {"OAuthAuthenticator", "CustomAuthenticator"}
    )

    # The config paths a `refresh_token_updater` writes to, with the defaults `RefreshTokenUpdater`
    # declares for them. Read from the generated model so they cannot drift from the schema.
    _REFRESH_TOKEN_UPDATER_CONFIG_PATHS: Mapping[str, List[str]] = {
        path_field: RefreshTokenUpdaterModel.__fields__[path_field].default
        for path_field in (
            "access_token_config_path",
            "refresh_token_config_path",
            "token_expiry_date_config_path",
        )
    }

    def __init__(
        self,
        catalog: Optional[ConfiguredAirbyteCatalog] = None,
        config: Optional[Mapping[str, Any]] = None,
        state: Optional[List[AirbyteStateMessage]] = None,
        *,
        source_config: ConnectionDefinition,
        debug: bool = False,
        emit_connector_builder_messages: bool = False,
        migrate_manifest: bool = False,
        normalize_manifest: bool = False,
        limits: Optional[TestLimits] = None,
        config_path: Optional[str] = None,
        custom_components_trusted: bool = True,
        builder_request_deadline: Optional[float] = None,
        custom_component_namespaces: Optional[Sequence[str]] = None,
        **kwargs: Any,
    ) -> None:
        """
        :param custom_component_namespaces: Additional modules or packages that the manifest's
            custom components may be loaded from. By default, custom components are loaded from
            the connector's components module, from the package the source class is defined in,
            and by the `class_name` values written in `source_config`. This must describe where
            the connector's code lives and must never be read from the source config.
        """
        self.logger = logging.getLogger(f"airbyte.{self.name}")

        self._limits = limits

        # todo: We could remove state from initialization. Now that streams are grouped during the read(), a source
        #  no longer needs to store the original incoming state. But maybe there's an edge case?
        self._connector_state_manager = ConnectorStateManager(state=state)  # type: ignore  # state is always in the form of List[AirbyteStateMessage]. The ConnectorStateManager should use generics, but this can be done later

        # We set a maxsize to for the main thread to process record items when the queue size grows. This assumes that there are less
        # threads generating partitions that than are max number of workers. If it weren't the case, we could have threads only generating
        # partitions which would fill the queue. This number is arbitrarily set to 10_000 but will probably need to be changed given more
        # information and might even need to be configurable depending on the source
        queue: Queue[QueueItem] = Queue(maxsize=10_000)
        message_repository = InMemoryMessageRepository(
            Level.DEBUG if emit_connector_builder_messages else Level.INFO
        )

        # To reduce the complexity of the concurrent framework, we are not enabling RFR with synthetic
        # cursors. We do this by no longer automatically instantiating RFR cursors when converting
        # the declarative models into runtime components. Concurrent sources will continue to checkpoint
        # incremental streams running in full refresh.
        # Custom components are limited to the connector's own code. This is worked out here, from
        # the source class and the manifest as it was handed to this source, before any part of the
        # manifest is resolved against the config or API responses.
        source_namespace = get_custom_component_namespace(type(self))
        component_namespaces = [
            *(custom_component_namespaces or []),
            *([source_namespace] if source_namespace else []),
        ]
        component_class_names = (
            get_custom_component_class_names(source_config) if custom_components_trusted else None
        )

        component_factory = ModelToComponentFactory(
            custom_components_trusted=custom_components_trusted,
            custom_component_namespaces=component_namespaces,
            custom_component_class_names=component_class_names,
            builder_request_deadline=builder_request_deadline,
            emit_connector_builder_messages=emit_connector_builder_messages,
            message_repository=ConcurrentMessageRepository(queue, message_repository),
            configured_catalog=catalog,
            connector_state_manager=self._connector_state_manager,
            max_concurrent_async_job_count=source_config.get("max_concurrent_async_job_count"),
            limit_pages_fetched_per_slice=limits.max_pages_per_slice if limits else None,
            limit_slices_fetched=limits.max_slices if limits else None,
            disable_retries=True if limits else False,
            disable_cache=True if limits else False,
        )

        self._should_normalize = normalize_manifest
        self._should_migrate = migrate_manifest
        self._declarative_component_schema = get_declarative_component_schema()
        # If custom components are needed, locate and/or register them.
        self.components_module: ModuleType | None = get_registered_components_module(config=config)
        # set additional attributes
        self._debug = debug
        self._emit_connector_builder_messages = emit_connector_builder_messages
        self._constructor = (
            component_factory
            if component_factory
            else ModelToComponentFactory(
                custom_components_trusted=custom_components_trusted,
                custom_component_namespaces=component_namespaces,
                custom_component_class_names=component_class_names,
                emit_connector_builder_messages=emit_connector_builder_messages,
                max_concurrent_async_job_count=source_config.get("max_concurrent_async_job_count"),
            )
        )

        self._message_repository = self._constructor.get_message_repository()
        self._slice_logger: SliceLogger = (
            AlwaysLogSliceLogger() if emit_connector_builder_messages else DebugSliceLogger()
        )

        # resolve all components in the manifest
        self._source_config = self._pre_process_manifest(dict(source_config))
        # validate resolved manifest against the declarative component schema
        self._validate_source()
        # apply additional post-processing to the manifest
        self._post_process_manifest()

        spec: Optional[Mapping[str, Any]] = self._source_config.get("spec")
        self._spec_component: Optional[Spec] = (
            self._constructor.create_component(SpecModel, spec, dict()) if spec else None
        )
        self._config = self._migrate_and_transform_config(config_path, config) or {}
        # `check` may temporarily overlay values onto `self._config` (see
        # `_config_overridden_for_check`). The manifest's `config_validations` express intent about the
        # config as supplied, so they must run against it rather than against a check-time overlay.
        self._config_for_validation = self._config

        concurrency_level_from_manifest = self._source_config.get("concurrency_level")
        if concurrency_level_from_manifest:
            concurrency_level_component = self._constructor.create_component(
                model_type=ConcurrencyLevelModel,
                component_definition=concurrency_level_from_manifest,
                config=self._config,
            )
            if not isinstance(concurrency_level_component, ConcurrencyLevel):
                raise ValueError(
                    f"Expected to generate a ConcurrencyLevel component, but received {concurrency_level_component.__class__}"
                )

            concurrency_level = concurrency_level_component.get_concurrency_level()
            initial_number_of_partitions_to_generate = max(
                concurrency_level // 2, 1
            )  # Partition_generation iterates using range based on this value. If this is floored to zero we end up in a dead lock during start up
        else:
            concurrency_level = self._LOWEST_SAFE_CONCURRENCY_LEVEL
            initial_number_of_partitions_to_generate = self._LOWEST_SAFE_CONCURRENCY_LEVEL // 2

        self._concurrent_source = ConcurrentSource.create(
            num_workers=concurrency_level,
            initial_number_of_partitions_to_generate=initial_number_of_partitions_to_generate,
            logger=self.logger,
            slice_logger=self._slice_logger,
            queue=queue,
            message_repository=self._message_repository,
        )

    def _pre_process_manifest(self, manifest: Dict[str, Any]) -> Dict[str, Any]:
        """
        Preprocesses the provided manifest dictionary by resolving any manifest references.

        This method modifies the input manifest in place, resolving references using the
        ManifestReferenceResolver to ensure all references within the manifest are properly handled.

        Args:
            manifest (Dict[str, Any]): The manifest dictionary to preprocess and resolve references in.

        Returns:
            None
        """
        # For ease of use we don't require the type to be specified at the top level manifest, but it should be included during processing
        manifest = self._fix_source_type(manifest)
        # Resolve references in the manifest
        resolved_manifest = ManifestReferenceResolver().preprocess_manifest(manifest)
        # Propagate types and parameters throughout the manifest
        propagated_manifest = ManifestComponentTransformer().propagate_types_and_parameters(
            "", resolved_manifest, {}
        )

        return propagated_manifest

    def _fix_source_type(self, manifest: Dict[str, Any]) -> Dict[str, Any]:
        """
        Fix the source type in the manifest. This is necessary because the source type is not always set in the manifest.
        """
        if "type" not in manifest:
            manifest["type"] = "DeclarativeSource"

        return manifest

    def _post_process_manifest(self) -> None:
        """
        Post-processes the manifest after validation.
        This method is responsible for any additional modifications or transformations needed
        after the manifest has been validated and before it is used in the source.
        """
        # apply manifest migration, if required
        self._migrate_manifest()
        # apply manifest normalization, if required
        self._normalize_manifest()

    def _migrate_manifest(self) -> None:
        """
        This method is used to migrate the manifest. It should be called after the manifest has been validated.
        The migration is done in place, so the original manifest is modified.

        The original manifest is returned if any error occurs during migration.
        """
        if self._should_migrate:
            manifest_migrator = ManifestMigrationHandler(self._source_config)
            self._source_config = manifest_migrator.apply_migrations()
            # validate migrated manifest against the declarative component schema
            self._validate_source()

    def _normalize_manifest(self) -> None:
        """
        This method is used to normalize the manifest. It should be called after the manifest has been validated.

        Connector Builder UI rendering requires the manifest to be in a specific format.
         - references have been resolved
         - the commonly used definitions are extracted to the `definitions.linked.*`
        """
        if self._should_normalize:
            normalizer = ManifestNormalizer(self._source_config, self._declarative_component_schema)
            self._source_config = normalizer.normalize()

    def _validate_source(self) -> None:
        """
        Validates the connector manifest against the declarative component schema
        """

        validate_manifest(self._source_config, self._declarative_component_schema)

    def _migrate_and_transform_config(
        self,
        config_path: Optional[str],
        config: Optional[Config],
    ) -> Optional[Config]:
        if not config:
            return None
        if not self._spec_component:
            return config
        mutable_config = dict(config)
        self._spec_component.migrate_config(mutable_config)
        if mutable_config != config:
            if config_path:
                with open(config_path, "w") as f:
                    json.dump(mutable_config, f)
            # In Builder/manifest-server mode, stdout goes to container logs, not the protocol
            # stream. Printing the unmasked config there would leak secrets.
            if not self._emit_connector_builder_messages:
                control_message = create_connector_config_control_message(mutable_config)
                print(orjson.dumps(AirbyteMessageSerializer.dump(control_message)).decode())
        self._spec_component.transform_config(mutable_config)
        return mutable_config

    def configure(self, config: Mapping[str, Any], temp_dir: str) -> Mapping[str, Any]:
        config = self._config or config
        return super().configure(config, temp_dir)

    @property
    def resolved_manifest(self) -> Mapping[str, Any]:
        """
        Returns the resolved manifest configuration for the source.

        This property provides access to the internal source configuration as a mapping,
        which contains all settings and parameters required to define the source's behavior.

        Returns:
            Mapping[str, Any]: The resolved source configuration manifest.
        """
        return self._source_config

    def deprecation_warnings(self) -> List[ConnectorBuilderLogMessage]:
        return self._constructor.get_model_deprecations()

    def read(
        self,
        logger: logging.Logger,
        config: Mapping[str, Any],
        catalog: ConfiguredAirbyteCatalog,
        state: Optional[List[AirbyteStateMessage]] = None,
    ) -> Iterator[AirbyteMessage]:
        selected_concurrent_streams = self._select_streams(
            streams=self.streams(config=self._config),  # type: ignore  # We are migrating away from the DeclarativeStream implementation and streams() only returns the concurrent-compatible AbstractStream. To preserve compatibility, we retain the existing method interface
            configured_catalog=catalog,
        )

        # It would appear that passing in an empty set of streams causes an infinite loop in ConcurrentReadProcessor.
        # This is also evident in concurrent_source_adapter.py so I'll leave this out of scope to fix for now
        if len(selected_concurrent_streams) > 0:
            yield from self._concurrent_source.read(selected_concurrent_streams)

    def discover(self, logger: logging.Logger, config: Mapping[str, Any]) -> AirbyteCatalog:
        return AirbyteCatalog(
            streams=[stream.as_airbyte_stream() for stream in self.streams(config=self._config)]
        )

    # todo: add PR comment about whether we can change the signature to List[AbstractStream]
    def streams(self, config: Mapping[str, Any]) -> List[AbstractStream]:  # type: ignore  # we are migrating away from the AbstractSource and are expecting that this will only be called by ConcurrentDeclarativeSource or the Connector Builder
        """
        The `streams` method is used as part of the AbstractSource in the following cases:
        * ConcurrentDeclarativeSource.check -> ManifestDeclarativeSource.check -> AbstractSource.check -> DeclarativeSource.check_connection -> CheckStream.check_connection -> streams
        * ConcurrentDeclarativeSource.read -> AbstractSource.read -> streams (note that we filter for a specific catalog which excludes concurrent streams so not all streams actually read from all the streams returned by `streams`)
        Note that `super.streams(config)` is also called when splitting the streams between concurrent or not in `_group_streams`.

        In both case, we will assume that calling the DeclarativeStream is perfectly fine as the result for these is the same regardless of if it is a DeclarativeStream or a DefaultStream (concurrent). This should simply be removed once we have moved away from the mentioned code paths above.
        """

        self._prepare_for_stream_build()
        stream_configs = self._stream_configs(self._source_config) + self.dynamic_streams
        return self._create_streams(stream_configs, stream_configs)

    def _prepare_for_stream_build(self) -> None:
        if self._spec_component:
            self._spec_component.validate_config(self._config_for_validation)

        api_budget_model = self._source_config.get("api_budget")
        if api_budget_model:
            self._constructor.set_api_budget(api_budget_model, self._config)

    def _create_streams(
        self,
        selected_configs: List[Dict[str, Any]],
        all_configs: List[Dict[str, Any]],
    ) -> List[AbstractStream]:
        prepared_configs = self._initialize_cache_for_parent_streams(
            deepcopy(selected_configs), all_stream_configs=all_configs
        )

        source_streams = [
            self._constructor.create_component(
                (
                    StateDelegatingStreamModel
                    if stream_config.get("type") == StateDelegatingStreamModel.__name__
                    else DeclarativeStreamModel
                ),
                stream_config,
                self._config,
                emit_connector_builder_messages=self._emit_connector_builder_messages,
            )
            for stream_config in prepared_configs
        ]

        top_level_stream_names: Set[str] = set()
        for stream_config in all_configs:
            stream_name = stream_config.get("name")
            if isinstance(stream_name, str):
                top_level_stream_names.add(stream_name)
        self._apply_stream_groups(source_streams, top_level_stream_names)

        return source_streams

    def _uses_default_streams(self) -> bool:
        """A subclass that overrides `streams()` must keep going through it during check."""
        return type(self).streams is ConcurrentDeclarativeSource.streams

    def _streams_by_name(self, stream_names: List[str]) -> Optional[List[AbstractStream]]:
        """Build the named static streams without resolving or building dynamic streams.

        Return None when the names are empty, any name isn't static, or `streams()` is overridden.
        """
        if not self._uses_default_streams():
            return None
        try:
            static_configs = self._stream_configs(self._source_config)
        except Exception:
            return None
        static_stream_names = {stream_config.get("name") for stream_config in static_configs}
        if not stream_names or any(name not in static_stream_names for name in stream_names):
            return None

        self._prepare_for_stream_build()
        selected_names = set(stream_names)
        selected_configs = [
            stream_config
            for stream_config in static_configs
            if stream_config.get("name") in selected_names
        ]
        return self._create_streams(selected_configs, static_configs)

    def _first_streams(self, count: int) -> Optional[List[AbstractStream]]:
        """Build the first `count` streams, static then dynamic, in `streams()` order.

        `count` must be at least 1. Return None when `streams()` is overridden.
        """
        if not self._uses_default_streams():
            return None
        if count < 1:
            raise ValueError("count must be >= 1")
        self._prepare_for_stream_build()
        stream_configs = self._stream_configs(self._source_config) + self.dynamic_streams
        return self._create_streams(stream_configs[:count], stream_configs)

    def _apply_stream_groups(
        self,
        streams: List[AbstractStream],
        top_level_stream_names: Optional[Set[str]] = None,
    ) -> None:
        """Set block_simultaneous_read on streams based on the manifest's stream_groups config.

        Iterates over the resolved manifest's stream_groups and matches group membership
        against actual created stream instances by name. Validates that no stream shares a
        group with any of its parent streams, which would cause a deadlock.
        """
        stream_groups = self._source_config.get("stream_groups", {})
        if not stream_groups:
            return

        # Build stream_name -> group_name mapping from the resolved manifest
        stream_name_to_group: Dict[str, str] = {}
        for group_name, group_config in stream_groups.items():
            for stream_ref in group_config.get("streams", []):
                if isinstance(stream_ref, dict):
                    stream_name = stream_ref.get("name", "")
                    if stream_name:
                        stream_name_to_group[stream_name] = group_name

        # Validate no stream shares a group with any of its ancestor streams
        stream_name_to_instance: Dict[str, AbstractStream] = {s.name: s for s in streams}

        def _collect_all_ancestor_names(
            stream_name: str, inline_instance: Optional[AbstractStream] = None
        ) -> Set[str]:
            """Recursively collect all ancestor stream names."""
            ancestors: Set[str] = set()
            inst = stream_name_to_instance.get(stream_name)
            if inst is None and stream_name in (top_level_stream_names or set()):
                # A top-level stream that this call did not build: walk the copy inlined in the child
                inst = inline_instance
            if not isinstance(inst, DefaultStream):
                return ancestors
            partition_router = inst.get_partition_router()
            routers = [partition_router] if partition_router is not None else []
            while routers:
                router = routers.pop()
                if isinstance(router, GroupingPartitionRouter):
                    routers.append(router.underlying_partition_router)
                elif isinstance(router, UnionPartitionRouter):
                    routers.extend(router.partition_routers)
                elif isinstance(router, CartesianProductStreamSlicer):
                    routers.extend(router.stream_slicers)
                elif isinstance(router, SubstreamPartitionRouter):
                    for parent_config in router.parent_stream_configs:
                        parent_name = parent_config.stream.name
                        ancestors.add(parent_name)
                        ancestors.update(
                            _collect_all_ancestor_names(parent_name, parent_config.stream)
                        )
            return ancestors

        for stream in streams:
            if not isinstance(stream, DefaultStream) or stream.name not in stream_name_to_group:
                continue
            group_name = stream_name_to_group[stream.name]
            for ancestor_name in _collect_all_ancestor_names(stream.name):
                if stream_name_to_group.get(ancestor_name) == group_name:
                    raise ValueError(
                        f"Stream '{stream.name}' and its parent stream '{ancestor_name}' "
                        f"are both in group '{group_name}'. "
                        f"A child stream must not share a group with its parent to avoid deadlock."
                    )

        # Apply group to matching stream instances
        for stream in streams:
            if isinstance(stream, DefaultStream) and stream.name in stream_name_to_group:
                stream.block_simultaneous_read = stream_name_to_group[stream.name]

    @staticmethod
    def _parent_stream_names(stream_configs: List[Dict[str, Any]]) -> Set[str]:
        parent_stream_names: Set[str] = set()
        for stream_config in stream_configs:
            parent_stream = stream_config.get("incremental_sync", {}).get("parent_stream")
            if parent_stream:
                parent_stream_names.add(parent_stream["name"])
            elif stream_config.get("retriever", {}).get("partition_router", {}):
                partition_router = stream_config["retriever"]["partition_router"]
                routers = (
                    list(partition_router)
                    if isinstance(partition_router, list)
                    else [partition_router]
                )
                while routers:
                    router = routers.pop()
                    if not isinstance(router, dict):
                        continue
                    parent_stream_names.update(
                        parent_config["stream"]["name"]
                        for parent_config in router.get("parent_stream_configs") or []
                    )
                    routers.extend(router.get("partition_routers") or [])
                    if router.get("underlying_partition_router"):
                        routers.append(router["underlying_partition_router"])
        return parent_stream_names

    @staticmethod
    def _initialize_cache_for_parent_streams(
        stream_configs: List[Dict[str, Any]],
        all_stream_configs: Optional[List[Dict[str, Any]]] = None,
    ) -> List[Dict[str, Any]]:
        """Enable caching for parent streams unless explicitly disabled.

        Caching is enabled by default for parent streams to optimize performance when the same
        parent data is needed by multiple child streams. However, explicit `use_cache: false`
        settings are respected for streams that cannot use caching (e.g., scroll-based pagination
        APIs where caching causes duplicate records).
        """
        parent_streams = ConcurrentDeclarativeSource._parent_stream_names(stream_configs)
        parent_streams.update(
            ConcurrentDeclarativeSource._parent_stream_names(all_stream_configs or [])
        )

        def _set_cache_if_not_disabled(requester: Dict[str, Any]) -> None:
            """Set use_cache to True only if not explicitly disabled."""
            if requester.get("use_cache") is not False:
                requester["use_cache"] = True

        def update_with_cache_parent_configs(
            parent_configs: list[dict[str, Any]],
        ) -> None:
            for parent_config in parent_configs:
                if parent_config["stream"]["type"] == "StateDelegatingStream":
                    _set_cache_if_not_disabled(
                        parent_config["stream"]["full_refresh_stream"]["retriever"]["requester"]
                    )
                    _set_cache_if_not_disabled(
                        parent_config["stream"]["incremental_stream"]["retriever"]["requester"]
                    )
                else:
                    _set_cache_if_not_disabled(parent_config["stream"]["retriever"]["requester"])

        for stream_config in stream_configs:
            if stream_config.get("incremental_sync", {}).get("parent_stream"):
                _set_cache_if_not_disabled(
                    stream_config["incremental_sync"]["parent_stream"]["retriever"]["requester"]
                )

            elif stream_config.get("retriever", {}).get("partition_router", {}):
                partition_router = stream_config["retriever"]["partition_router"]

                routers = (
                    list(partition_router)
                    if isinstance(partition_router, list)
                    else [partition_router]
                )
                while routers:
                    router = routers.pop()
                    if not isinstance(router, dict):
                        continue
                    if router.get("parent_stream_configs"):
                        update_with_cache_parent_configs(router["parent_stream_configs"])
                    # Descend into composed partition routers (e.g. UnionPartitionRouter's
                    # partition_routers or GroupingPartitionRouter's underlying_partition_router)
                    # so nested parent streams also get caching enabled.
                    routers.extend(router.get("partition_routers") or [])
                    if router.get("underlying_partition_router"):
                        routers.append(router["underlying_partition_router"])

        for stream_config in stream_configs:
            if stream_config["name"] in parent_streams:
                if stream_config["type"] == "StateDelegatingStream":
                    _set_cache_if_not_disabled(
                        stream_config["full_refresh_stream"]["retriever"]["requester"]
                    )
                    _set_cache_if_not_disabled(
                        stream_config["incremental_stream"]["retriever"]["requester"]
                    )
                else:
                    _set_cache_if_not_disabled(stream_config["retriever"]["requester"])
        return stream_configs

    def spec(self, logger: logging.Logger) -> ConnectorSpecification:
        """
        Returns the connector specification (spec) as defined in the Airbyte Protocol. The spec is an object describing the possible
        configurations (e.g: username and password) which can be configured when running this connector. For low-code connectors, this
        will first attempt to load the spec from the manifest's spec block, otherwise it will load it from "spec.yaml" or "spec.json"
        in the project root.
        """
        return (
            self._spec_component.generate_spec() if self._spec_component else super().spec(logger)
        )

    def check(self, logger: logging.Logger, config: Mapping[str, Any]) -> AirbyteConnectionStatus:
        check = self._source_config.get("check")
        if not check:
            raise ValueError(f"Missing 'check' component definition within the manifest.")

        if "type" not in check:
            check["type"] = "CheckStream"
        connection_checker = self._constructor.create_component(
            COMPONENTS_CHECKER_TYPE_MAPPING[check["type"]],
            check,
            dict(),
            emit_connector_builder_messages=self._emit_connector_builder_messages,
        )
        if not isinstance(connection_checker, ConnectionChecker):
            raise ValueError(
                f"Expected to generate a ConnectionChecker component, but received {connection_checker.__class__}"
            )

        with self._config_overridden_for_check(check.get("config_overrides")):
            check_succeeded, error = connection_checker.check_connection(self, logger, self._config)
        if not check_succeeded:
            return AirbyteConnectionStatus(status=Status.FAILED, message=repr(error))
        return AirbyteConnectionStatus(status=Status.SUCCEEDED)

    def check_section(
        self, logger: logging.Logger, section: str, config: Mapping[str, Any]
    ) -> AirbyteConnectionStatus:
        """
        Section check for the stepped setup form, see `airbyte_cdk.sources.utils.check_section`.

        A declarative source validates a configuration by reading from the streams its `check` component names, so a
        section check runs that same check on the configuration collected so far. The manifest is responsible for
        ordering its `sections` so that the sections which declare `"check": true` already hold every field those
        streams need; the entrypoint has validated that the required fields of the section and of the sections before
        it are present.
        """
        logger.info(f"Checking configuration section '{section}' with the declared check streams.")
        return self.check(logger, config)

    @contextmanager
    def _config_overridden_for_check(
        self, config_overrides: Optional[Mapping[str, Any]]
    ) -> Iterator[None]:
        """Overlay the check component's `config_overrides` onto the config for the duration of a check.

        Rebinding `self._config` reaches the whole component tree, because `streams()` interpolates from
        it and ignores its own `config` argument. Not thread safe; `check` is one command per process.

        Semantics:
          - values are applied verbatim, never interpolated;
          - the merge is one level deep, so an object-valued override replaces rather than merges;
          - it happens after `_migrate_and_transform_config`, so derived fields are not recomputed;
          - `config_validations` run against `self._config_for_validation`, not the overlay.

        The copy is shallow, so a component writing into a nested path writes through to the config the
        source was constructed with and the restore does not undo it. A top-level write to a key the
        check does not override, such as a token a `refresh_token_updater` stores at the top level, is
        copied back when the check ends, so a later operation on the same source does not reuse a token
        the provider has retired. Only writes into an overridden key are discarded.

        The overlay is a `ConfigWithCheckOverrides`, so a CONNECTOR_CONFIG control message emitted during
        the check (a `refresh_token_updater` rotating a token) carries the config without the overrides
        and the platform never saves a check-only value. `_raise_if_overrides_would_be_persisted` refuses
        the two cases this cannot cover.

        Known limitation: `$parameters` declared on a check component still propagate into object-valued
        overrides. See https://github.com/airbytehq/airbyte-internal-issues/issues/16995.
        """
        if not config_overrides:
            yield
            return

        self._raise_on_non_string_override_keys(config_overrides)
        self._raise_on_reserved_override_keys(config_overrides)
        self._raise_if_overrides_would_be_persisted(config_overrides)
        self._warn_on_unknown_override_keys(config_overrides)
        self._register_override_secrets(config_overrides)
        # Keys only. An override may name a secret field, so values must not reach the logs.
        self.logger.info(
            f"Overriding config keys for the check operation: {', '.join(sorted(config_overrides))}"
        )

        unmodified_config = self._config
        overlay = ConfigWithCheckOverrides(self._config, config_overrides)
        self._config = overlay
        try:
            yield
        finally:
            self._config = unmodified_config
            self._keep_check_writes_outside_overrides(overlay, config_overrides)

    def _keep_check_writes_outside_overrides(
        self, overlay: Mapping[str, Any], config_overrides: Mapping[str, Any]
    ) -> None:
        """Copy top-level values written during the check back to `self._config`, except overridden keys."""
        if not isinstance(self._config, MutableMapping):
            return
        for key, value in overlay.items():
            if key in config_overrides:
                continue
            if key not in self._config or self._config[key] is not value:
                self._config[key] = value

    @staticmethod
    def _raise_on_reserved_override_keys(config_overrides: Mapping[str, Any]) -> None:
        """Refuse keys in the platform's reserved `__airbyte` namespace.

        `CheckStream` reads `__airbyte_check_stream_names` out of the config this overlay writes to, so
        an override there would change which streams a check tests. The whole prefix is refused.
        """
        reserved = sorted(key for key in config_overrides if key.startswith("__airbyte"))
        if reserved:
            raise AirbyteTracedException(
                message=(
                    f"This connector's manifest is invalid: its check component overrides the "
                    f"reserved config key(s) {reserved}. Keys prefixed with `__airbyte` belong to "
                    "the platform, not to the connector's spec. This is a bug in the connector "
                    "rather than in this connection's settings."
                ),
                internal_message=(
                    f"config_overrides rejected: reserved __airbyte key(s) {reserved}. "
                    "`CheckStream` reads `__airbyte_check_stream_names` out of the config this "
                    "overlay writes to, so an override there would change which streams a check "
                    "tests. Use `stream_names` instead."
                ),
                failure_type=FailureType.system_error,
            )

    @staticmethod
    def _raise_on_non_string_override_keys(config_overrides: Mapping[str, Any]) -> None:
        """Reject non-string keys, which YAML allows and every consumer below assumes away."""
        non_strings = [key for key in config_overrides if not isinstance(key, str)]
        if non_strings:
            raise AirbyteTracedException(
                message=(
                    "This connector's manifest is invalid: its check component has "
                    f"`config_overrides` key(s) {sorted(map(repr, non_strings))} that are not "
                    "strings, so they cannot name a field in the connector's spec. This is a bug "
                    "in the connector rather than in this connection's settings."
                ),
                internal_message=(
                    "config_overrides rejected: non-string key(s) "
                    f"{sorted(map(repr, non_strings))}. Quote them in the manifest so they name a "
                    "field in the connector's spec."
                ),
                failure_type=FailureType.system_error,
            )

    def _raise_if_overrides_would_be_persisted(self, config_overrides: Mapping[str, Any]) -> None:
        """Reject `config_overrides` where a check-only value could still reach the saved config.

        A `refresh_token_updater` builds a `DeclarativeSingleUseRefreshTokenOauth2Authenticator`, whose
        `_emit_control_message` emits the config it was handed as a `CONNECTOR_CONFIG` message, and the
        platform persists it. During a check that config is a `ConfigWithCheckOverrides`, which is
        emitted without the overrides, so the combination is allowed. Two cases are still refused:

          - a `CustomAuthenticator` that declares a `refresh_token_updater`: custom code can emit the
            config by its own means, so nothing guarantees the overrides are left out;
          - an override of a top-level key the updater writes under: the new tokens would be written
            into the check-only value and dropped with it, while the provider has already retired the
            old refresh token.
        """
        for authenticator in self._config_persisting_authenticators(self._source_config):
            if authenticator.get("type") == "CustomAuthenticator":
                raise AirbyteTracedException(
                    message=(
                        "This connector's manifest is invalid: `config_overrides` cannot be used by a "
                        "manifest whose custom authenticator declares a `refresh_token_updater`. A "
                        "token refresh during `check` emits the config it was handed as a "
                        "CONNECTOR_CONFIG control message, which the platform persists, so the "
                        f"check-only override(s) {sorted(config_overrides)} could be saved as this "
                        "connection's config and applied to every later sync. This is a bug in the "
                        "connector rather than in this connection's settings."
                    ),
                    internal_message=(
                        "config_overrides rejected: a CustomAuthenticator persists config via "
                        "refresh_token_updater. Remove `config_overrides` from the check component, "
                        "or use an `OAuthAuthenticator`."
                    ),
                    failure_type=FailureType.system_error,
                )

            refresh_token_updater = authenticator["refresh_token_updater"]
            written_keys = {
                (refresh_token_updater.get(path_field) or default_path)[0]
                for path_field, default_path in self._REFRESH_TOKEN_UPDATER_CONFIG_PATHS.items()
            }
            clashing_keys = sorted(written_keys.intersection(config_overrides))
            if clashing_keys:
                raise AirbyteTracedException(
                    message=(
                        "This connector's manifest is invalid: its check component overrides the "
                        f"config key(s) {clashing_keys}, which its `refresh_token_updater` writes "
                        "refreshed tokens to. A token refresh during `check` would write the new "
                        "tokens into the check-only value, and they would be lost with it. This is a "
                        "bug in the connector rather than in this connection's settings."
                    ),
                    internal_message=(
                        f"config_overrides rejected: key(s) {clashing_keys} hold a config path of a "
                        "refresh_token_updater. Remove them from `config_overrides`."
                    ),
                    failure_type=FailureType.system_error,
                )

    @staticmethod
    def _manifest_writes_back_config(definition: Any) -> bool:
        """Whether any component in the manifest emits the connector config back to the platform."""
        return any(
            True for _ in ConcurrentDeclarativeSource._config_persisting_authenticators(definition)
        )

    @staticmethod
    def _config_persisting_authenticators(definition: Any) -> Iterator[Mapping[str, Any]]:
        """The components in the manifest that emit the connector config back to the platform.

        Walks the whole manifest, since an authenticator can sit under any requester, inside a
        `SelectiveAuthenticator`, or in a `ConditionalStreams` branch. Callers pass `self._source_config`,
        which is post-`_pre_process_manifest`, so a `$ref`-ed authenticator is already inlined and
        carries its own `type`.

        `is not None` rather than truthiness because `refresh_token_updater: {}` takes every default and
        still builds a single-use authenticator - the factory tests a model instance, which is truthy.
        The type condition is what separates a component from a data blob that happens to use the name.

        Does not detect a `CustomAuthenticator` that persists config without declaring the field.
        """
        if isinstance(definition, Mapping):
            if (
                definition.get("refresh_token_updater") is not None
                and definition.get("type")
                in ConcurrentDeclarativeSource._CONFIG_PERSISTING_AUTHENTICATOR_TYPES
            ):
                yield definition
            for value in definition.values():
                yield from ConcurrentDeclarativeSource._config_persisting_authenticators(value)
        elif isinstance(definition, list):
            for item in definition:
                yield from ConcurrentDeclarativeSource._config_persisting_authenticators(item)

    def _warn_on_unknown_override_keys(self, config_overrides: Mapping[str, Any]) -> None:
        """Warn about override keys the spec does not declare.

        Nothing validates the overlay - the entrypoint validates what the user supplied, and
        `config_validations` run against `self._config_for_validation` - so a typo is a silent no-op.
        """
        if not self._spec_component:
            return
        declared = self._declared_config_properties(self._spec_component.connection_specification)
        if declared is None:
            return
        unknown = sorted(key for key in config_overrides if key not in declared)
        if unknown:
            self.logger.warning(
                f"Check-only config override(s) {unknown} are not declared in the connector spec, so "
                "they will have no effect on any component that reads the config by field name."
            )

    @staticmethod
    def _declared_config_properties(
        connection_specification: Mapping[str, Any],
    ) -> Optional[Set[str]]:
        """Every field name a spec declares, or `None` when it does not enumerate them.

        `oneOf` and `allOf` composition put declarations one level down, so reading only the top-level
        `properties` would report a declared field as undeclared.
        """
        if not isinstance(connection_specification, Mapping):
            return None

        names: Set[str] = set()
        found_any = False
        properties = connection_specification.get("properties")
        if isinstance(properties, Mapping):
            found_any = True
            names.update(str(key) for key in properties)
        for keyword in ("allOf", "anyOf", "oneOf"):
            for branch in connection_specification.get(keyword) or []:
                nested = ConcurrentDeclarativeSource._declared_config_properties(branch)
                if nested is not None:
                    found_any = True
                    names.update(nested)
        return names if found_any else None

    def _register_override_secrets(self, config_overrides: Mapping[str, Any]) -> None:
        """Register override values landing on an `airbyte_secret` field, so they get redacted.

        The entrypoint builds the secret list from the config the user supplied, so a value substituted
        here is unknown to `filter_secrets`. Uses the same discovery as the entrypoint, so the overlay is
        redacted exactly where the user's own value at that path would be.
        """
        if not self._spec_component:
            return
        for secret in get_secrets(
            self._spec_component.connection_specification, dict(config_overrides)
        ):
            if secret is not None:
                add_to_secrets(str(secret))

    @property
    def dynamic_streams(self) -> List[Dict[str, Any]]:
        return self._dynamic_stream_configs(
            manifest=self._source_config,
            with_dynamic_stream_name=True,
        )

    def _stream_configs(self, manifest: Mapping[str, Any]) -> List[Dict[str, Any]]:
        # This has a warning flag for static, but after we finish part 4 we'll replace manifest with self._source_config
        stream_configs = []
        for current_stream_config in manifest.get("streams", []):
            if (
                "type" in current_stream_config
                and current_stream_config["type"] == "ConditionalStreams"
            ):
                interpolated_boolean = InterpolatedBoolean(
                    condition=current_stream_config.get("condition"),
                    parameters={},
                )

                if interpolated_boolean.eval(config=self._config):
                    stream_configs.extend(current_stream_config.get("streams", []))
            else:
                if "type" not in current_stream_config:
                    current_stream_config["type"] = "DeclarativeStream"
                stream_configs.append(current_stream_config)
        return stream_configs

    def _dynamic_stream_configs(
        self,
        manifest: Mapping[str, Any],
        with_dynamic_stream_name: Optional[bool] = None,
    ) -> List[Dict[str, Any]]:
        dynamic_stream_definitions: List[Dict[str, Any]] = manifest.get("dynamic_streams", [])
        dynamic_stream_configs: List[Dict[str, Any]] = []
        seen_dynamic_streams: Set[str] = set()

        for dynamic_definition_index, dynamic_definition in enumerate(dynamic_stream_definitions):
            components_resolver_config = dynamic_definition["components_resolver"]

            if not components_resolver_config:
                raise ValueError(
                    f"Missing 'components_resolver' in dynamic definition: {dynamic_definition}"
                )

            resolver_type = components_resolver_config.get("type")
            if not resolver_type:
                raise ValueError(
                    f"Missing 'type' in components resolver configuration: {components_resolver_config}"
                )

            if resolver_type not in COMPONENTS_RESOLVER_TYPE_MAPPING:
                raise ValueError(
                    f"Invalid components resolver type '{resolver_type}'. "
                    f"Expected one of {list(COMPONENTS_RESOLVER_TYPE_MAPPING.keys())}."
                )

            # AsyncRetriever has no `requester`, and a cached polling request replays a stale status
            if "requester" in components_resolver_config.get("retriever", {}):
                components_resolver_config["retriever"]["requester"]["use_cache"] = True

            # Create a resolver for dynamic components based on type
            if resolver_type == "HttpComponentsResolver":
                components_resolver = self._constructor.create_component(
                    model_type=COMPONENTS_RESOLVER_TYPE_MAPPING[resolver_type],
                    component_definition=components_resolver_config,
                    config=self._config,
                    stream_name=dynamic_definition.get("name"),
                )
            else:
                components_resolver = self._constructor.create_component(
                    model_type=COMPONENTS_RESOLVER_TYPE_MAPPING[resolver_type],
                    component_definition=components_resolver_config,
                    config=self._config,
                )

            stream_template_config = dynamic_definition["stream_template"]

            for dynamic_stream in components_resolver.resolve_components(
                stream_template_config=stream_template_config
            ):
                # Get the use_parent_parameters configuration from the dynamic definition
                # Default to True for backward compatibility, since connectors were already using it by default when this param was added
                use_parent_parameters = dynamic_definition.get("use_parent_parameters", True)

                dynamic_stream = {
                    **ManifestComponentTransformer().propagate_types_and_parameters(
                        "", dynamic_stream, {}, use_parent_parameters=use_parent_parameters
                    )
                }

                if "type" not in dynamic_stream:
                    dynamic_stream["type"] = "DeclarativeStream"

                # Ensure that each stream is created with a unique name
                name = dynamic_stream.get("name")

                if with_dynamic_stream_name:
                    dynamic_stream["dynamic_stream_name"] = dynamic_definition.get(
                        "name", f"dynamic_stream_{dynamic_definition_index}"
                    )

                if not isinstance(name, str):
                    raise ValueError(
                        f"Expected stream name {name} to be a string, got {type(name)}."
                    )

                if name in seen_dynamic_streams:
                    error_message = f"Dynamic streams list contains a duplicate name: {name}. Please contact Airbyte Support."
                    failure_type = FailureType.system_error

                    if resolver_type == "ConfigComponentsResolver":
                        error_message = f"Dynamic streams list contains a duplicate name: {name}. Please check your configuration."
                        failure_type = FailureType.config_error

                    raise AirbyteTracedException(
                        message=error_message,
                        internal_message=error_message,
                        failure_type=failure_type,
                    )

                seen_dynamic_streams.add(name)
                dynamic_stream_configs.append(dynamic_stream)

        return dynamic_stream_configs

    def _select_streams(
        self, streams: List[AbstractStream], configured_catalog: ConfiguredAirbyteCatalog
    ) -> List[AbstractStream]:
        stream_name_to_instance: Mapping[str, AbstractStream] = {s.name: s for s in streams}
        abstract_streams: List[AbstractStream] = []
        for configured_stream in configured_catalog.streams:
            stream_instance = stream_name_to_instance.get(configured_stream.stream.name)
            if stream_instance:
                abstract_streams.append(stream_instance)
            else:
                # Previous behavior in the legacy synchronous CDK was to also raise an error TRACE message if
                # the source was configured with raise_exception_on_missing_stream=True. This was used on very
                # few sources like facebook-marketing and google-ads. We decided not to port this feature over,
                # but we can do so if we feel it necessary. With the current behavior,we should still result
                # in a partial failure since missing streams will be marked as INCOMPLETE.
                self._message_repository.emit_message(
                    as_airbyte_message(configured_stream.stream, AirbyteStreamStatus.INCOMPLETE)
                )
        return abstract_streams
