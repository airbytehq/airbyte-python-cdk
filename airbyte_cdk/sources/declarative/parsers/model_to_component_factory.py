#
# Copyright (c) 2025 Airbyte, Inc., all rights reserved.
#

from __future__ import annotations

import datetime
import hashlib
import importlib
import inspect
import json
import logging
import math
import re
from enum import Enum
from functools import partial
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    List,
    Mapping,
    MutableMapping,
    Optional,
    Sequence,
    Tuple,
    Type,
    Union,
    cast,
    get_args,
    get_origin,
    get_type_hints,
)

if TYPE_CHECKING:
    from airbyte_cdk.legacy.sources.declarative.incremental.datetime_based_cursor import (
        DatetimeBasedCursor,
    )

from airbyte_protocol_dataclasses.models import ConfiguredAirbyteStream
from isodate import parse_duration
from jinja2.exceptions import TemplateSyntaxError, UndefinedError
from pydantic.v1 import BaseModel
from requests import Response

from airbyte_cdk.connector_builder.models import (
    LogMessage as ConnectorBuilderLogMessage,
)
from airbyte_cdk.models import (
    AirbyteStateBlob,
    AirbyteStateMessage,
    AirbyteStateType,
    AirbyteStreamState,
    ConfiguredAirbyteCatalog,
    FailureType,
    Level,
    StreamDescriptor,
)
from airbyte_cdk.sources.connector_state_manager import ConnectorStateManager
from airbyte_cdk.sources.declarative.async_job.job_orchestrator import AsyncJobOrchestrator
from airbyte_cdk.sources.declarative.async_job.job_tracker import JobTracker
from airbyte_cdk.sources.declarative.async_job.repository import AsyncJobRepository
from airbyte_cdk.sources.declarative.async_job.status import AsyncJobStatus
from airbyte_cdk.sources.declarative.auth import DeclarativeOauth2Authenticator, JwtAuthenticator
from airbyte_cdk.sources.declarative.auth.declarative_authenticator import (
    DeclarativeAuthenticator,
    NoAuth,
)
from airbyte_cdk.sources.declarative.auth.jwt import JwtAlgorithm
from airbyte_cdk.sources.declarative.auth.oauth import (
    DeclarativeSingleUseRefreshTokenOauth2Authenticator,
)
from airbyte_cdk.sources.declarative.auth.rate_limited_multiple_token import (
    RateLimitedMultipleTokenAuthenticator,
    RotatingCredential,
    TokenQuota,
)
from airbyte_cdk.sources.declarative.auth.selective_authenticator import SelectiveAuthenticator
from airbyte_cdk.sources.declarative.auth.token import (
    ApiKeyAuthenticator,
    BasicHttpAuthenticator,
    BearerAuthenticator,
    LegacySessionTokenAuthenticator,
)
from airbyte_cdk.sources.declarative.auth.token_provider import (
    InterpolatedSessionTokenProvider,
    InterpolatedStringTokenProvider,
    SessionTokenProvider,
    TokenProvider,
)
from airbyte_cdk.sources.declarative.checks import (
    CheckDynamicStream,
    CheckStream,
    DynamicStreamCheckConfig,
)
from airbyte_cdk.sources.declarative.concurrency_level import ConcurrencyLevel
from airbyte_cdk.sources.declarative.datetime.min_max_datetime import MinMaxDatetime
from airbyte_cdk.sources.declarative.decoders import (
    Decoder,
    IterableDecoder,
    JsonDecoder,
    PaginationDecoderDecorator,
    XmlDecoder,
    ZipfileDecoder,
)
from airbyte_cdk.sources.declarative.decoders.composite_raw_decoder import (
    CompositeRawDecoder,
    CsvParser,
    GzipParser,
    JsonItemsParser,
    JsonLineParser,
    JsonParser,
    Parser,
)
from airbyte_cdk.sources.declarative.expanders.record_expander import (
    OnNoRecords,
    ParentFieldPath,
    RecordExpander,
)
from airbyte_cdk.sources.declarative.extractors import (
    CombinedExtractor,
    CombineMode,
    DpathExtractor,
    RecordFilter,
    RecordSelector,
    ResponseToFileExtractor,
)
from airbyte_cdk.sources.declarative.extractors.record_extractor import RecordExtractor
from airbyte_cdk.sources.declarative.extractors.record_filter import (
    ClientSideIncrementalRecordFilterDecorator,
)
from airbyte_cdk.sources.declarative.incremental import (
    ConcurrentCursorFactory,
    ConcurrentPerPartitionCursor,
    SyncTokenCursor,
)
from airbyte_cdk.sources.declarative.interpolation import InterpolatedString
from airbyte_cdk.sources.declarative.interpolation.interpolated_mapping import InterpolatedMapping
from airbyte_cdk.sources.declarative.interpolation.jinja import JinjaInterpolation
from airbyte_cdk.sources.declarative.migrations.legacy_to_per_partition_state_migration import (
    LegacyToPerPartitionStateMigration,
)
from airbyte_cdk.sources.declarative.models import (
    CustomStateMigration,
    PaginationResetLimits,
)
from airbyte_cdk.sources.declarative.models.base_model_with_deprecations import (
    DEPRECATION_LOGS_TAG,
    BaseModelWithDeprecations,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    Action as HttpResponseFilterActionModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    Action1 as PaginationResetActionModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    AddedFieldDefinition as AddedFieldDefinitionModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    AddFields as AddFieldsModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    ApiKeyAuthenticator as ApiKeyAuthenticatorModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    AsyncJobStatusMap as AsyncJobStatusMapModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    AsyncRetriever as AsyncRetrieverModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    BasicHttpAuthenticator as BasicHttpAuthenticatorModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    BearerAuthenticator as BearerAuthenticatorModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    CheckDynamicStream as CheckDynamicStreamModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    CheckStream as CheckStreamModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    CombinedExtractor as CombinedExtractorModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    ComplexFieldType as ComplexFieldTypeModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    ComponentMappingDefinition as ComponentMappingDefinitionModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    CompositeErrorHandler as CompositeErrorHandlerModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    ConcurrencyLevel as ConcurrencyLevelModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    ConfigAddFields as ConfigAddFieldsModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    ConfigComponentsResolver as ConfigComponentsResolverModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    ConfigMigration as ConfigMigrationModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    ConfigRemapField as ConfigRemapFieldModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    ConfigRemoveFields as ConfigRemoveFieldsModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    ConstantBackoffStrategy as ConstantBackoffStrategyModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    CredentialSet as CredentialSetModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    CsvDecoder as CsvDecoderModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    CursorPagination as CursorPaginationModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    CustomAuthenticator as CustomAuthenticatorModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    CustomBackoffStrategy as CustomBackoffStrategyModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    CustomConfigTransformation as CustomConfigTransformationModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    CustomDecoder as CustomDecoderModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    CustomErrorHandler as CustomErrorHandlerModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    CustomPaginationStrategy as CustomPaginationStrategyModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    CustomPartitionRouter as CustomPartitionRouterModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    CustomRecordExtractor as CustomRecordExtractorModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    CustomRecordFilter as CustomRecordFilterModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    CustomRequester as CustomRequesterModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    CustomRetriever as CustomRetrieverModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    CustomSchemaLoader as CustomSchemaLoader,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    CustomSchemaNormalization as CustomSchemaNormalizationModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    CustomTransformation as CustomTransformationModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    CustomValidationStrategy as CustomValidationStrategyModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    DatetimeBasedCursor as DatetimeBasedCursorModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    DeclarativeStream as DeclarativeStreamModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    DefaultErrorHandler as DefaultErrorHandlerModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    DefaultPaginator as DefaultPaginatorModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    DpathExtractor as DpathExtractorModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    DpathFlattenFields as DpathFlattenFieldsModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    DpathValidator as DpathValidatorModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    DynamicSchemaLoader as DynamicSchemaLoaderModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    DynamicStreamCheckConfig as DynamicStreamCheckConfigModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    ExponentialBackoffStrategy as ExponentialBackoffStrategyModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    FileUploader as FileUploaderModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    FixedWindowCallRatePolicy as FixedWindowCallRatePolicyModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    FlattenFields as FlattenFieldsModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    GroupByKeyMergeStrategy as GroupByKeyMergeStrategyModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    GroupingPartitionRouter as GroupingPartitionRouterModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    GzipDecoder as GzipDecoderModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    HTTPAPIBudget as HTTPAPIBudgetModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    HttpComponentsResolver as HttpComponentsResolverModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    HttpRequester as HttpRequesterModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    HttpRequestRegexMatcher as HttpRequestRegexMatcherModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    HttpResponseFilter as HttpResponseFilterModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    IncrementingCountCursor as IncrementingCountCursorModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    InlineSchemaLoader as InlineSchemaLoaderModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    IterableDecoder as IterableDecoderModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    JsonDecoder as JsonDecoderModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    JsonFileSchemaLoader as JsonFileSchemaLoaderModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    JsonItemsDecoder as JsonItemsDecoderModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    JsonlDecoder as JsonlDecoderModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    JsonSchemaPropertySelector as JsonSchemaPropertySelectorModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    JwtAuthenticator as JwtAuthenticatorModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    JwtHeaders as JwtHeadersModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    JwtPayload as JwtPayloadModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    KeysReplace as KeysReplaceModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    KeysToLower as KeysToLowerModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    KeysToSnakeCase as KeysToSnakeCaseModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    LegacySessionTokenAuthenticator as LegacySessionTokenAuthenticatorModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    LegacyToPerPartitionStateMigration as LegacyToPerPartitionStateMigrationModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    ListPartitionRouter as ListPartitionRouterModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    MinMaxDatetime as MinMaxDatetimeModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    MovingWindowCallRatePolicy as MovingWindowCallRatePolicyModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    NoAuth as NoAuthModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    NoPagination as NoPaginationModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    OAuthAuthenticator as OAuthAuthenticatorModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    OffsetIncrement as OffsetIncrementModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    PageIncrement as PageIncrementModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    PageSizeReduction as PageSizeReductionModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    PaginationReset as PaginationResetModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    ParametrizedComponentsResolver as ParametrizedComponentsResolverModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    ParentFieldPath as ParentFieldPathModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    ParentStreamConfig as ParentStreamConfigModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    PredicateValidator as PredicateValidatorModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    PropertiesFromEndpoint as PropertiesFromEndpointModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    PropertyChunking as PropertyChunkingModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    PropertyLimitType as PropertyLimitTypeModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    QueryProperties as QueryPropertiesModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    Rate as RateModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    RateLimitedMultipleTokenAuthenticator as RateLimitedMultipleTokenAuthenticatorModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    RecordExpander as RecordExpanderModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    RecordFilter as RecordFilterModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    RecordSelector as RecordSelectorModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    RefreshTokenUpdater as RefreshTokenUpdaterModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    RemoveFields as RemoveFieldsModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    RequestOption as RequestOptionModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    RequestPath as RequestPathModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    ResponseToFileExtractor as ResponseToFileExtractorModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    SchemaNormalization as SchemaNormalizationModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    SchemaTypeIdentifier as SchemaTypeIdentifierModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    SelectiveAuthenticator as SelectiveAuthenticatorModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    SessionTokenAuthenticator as SessionTokenAuthenticatorModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    SimpleRetriever as SimpleRetrieverModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import Spec as SpecModel
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    StateDelegatingStream as StateDelegatingStreamModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    StreamConfig as StreamConfigModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    SubstreamPartitionRouter as SubstreamPartitionRouterModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    SyncTokenCursor as SyncTokenCursorModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    TypesMap as TypesMapModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    UnionPartitionRouter as UnionPartitionRouterModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    UnlimitedCallRatePolicy as UnlimitedCallRatePolicyModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    ValidateAdheresToSchema as ValidateAdheresToSchemaModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    ValidateRegex as ValidateRegexModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import ValueType
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    WaitTimeFromHeader as WaitTimeFromHeaderModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    WaitTimeFromResponse as WaitTimeFromResponseModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    WaitUntilTimeFromHeader as WaitUntilTimeFromHeaderModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    XmlDecoder as XmlDecoderModel,
)
from airbyte_cdk.sources.declarative.models.declarative_component_schema import (
    ZipfileDecoder as ZipfileDecoderModel,
)
from airbyte_cdk.sources.declarative.parsers.custom_code_compiler import (
    INJECTED_MANIFEST,
    AirbyteCustomCodeNotPermittedError,
    custom_code_execution_permitted,
)
from airbyte_cdk.sources.declarative.parsers.stop_condition_safety import (
    StopConditionSafety,
    classify_stop_condition,
)
from airbyte_cdk.sources.declarative.partition_routers import (
    CartesianProductStreamSlicer,
    GroupingPartitionRouter,
    ListPartitionRouter,
    PartitionRouter,
    SinglePartitionRouter,
    SubstreamPartitionRouter,
    UnionPartitionRouter,
)
from airbyte_cdk.sources.declarative.partition_routers.async_job_partition_router import (
    AsyncJobPartitionRouter,
)
from airbyte_cdk.sources.declarative.partition_routers.substream_partition_router import (
    ParentStreamConfig,
)
from airbyte_cdk.sources.declarative.requesters import HttpRequester, RequestOption
from airbyte_cdk.sources.declarative.requesters.error_handlers import (
    CompositeErrorHandler,
    DefaultErrorHandler,
    HttpResponseFilter,
)
from airbyte_cdk.sources.declarative.requesters.error_handlers.backoff_strategies import (
    ConstantBackoffStrategy,
    ExponentialBackoffStrategy,
    WaitTimeFromHeaderBackoffStrategy,
    WaitTimeFromResponseBackoffStrategy,
    WaitUntilTimeFromHeaderBackoffStrategy,
)
from airbyte_cdk.sources.declarative.requesters.http_job_repository import AsyncHttpJobRepository
from airbyte_cdk.sources.declarative.requesters.paginators import (
    DefaultPaginator,
    NoPagination,
    PaginatorTestReadDecorator,
)
from airbyte_cdk.sources.declarative.requesters.paginators.strategies import (
    CursorPaginationStrategy,
    CursorStopCondition,
    OffsetIncrement,
    PageIncrement,
    StopConditionPaginationStrategyDecorator,
)
from airbyte_cdk.sources.declarative.requesters.query_properties import (
    PropertiesFromEndpoint,
    PropertyChunking,
    QueryProperties,
)
from airbyte_cdk.sources.declarative.requesters.query_properties.property_chunking import (
    PropertyLimitType,
)
from airbyte_cdk.sources.declarative.requesters.query_properties.property_selector import (
    JsonSchemaPropertySelector,
)
from airbyte_cdk.sources.declarative.requesters.query_properties.strategies import (
    GroupByKey,
)
from airbyte_cdk.sources.declarative.requesters.request_option import RequestOptionType
from airbyte_cdk.sources.declarative.requesters.request_options import (
    DatetimeBasedRequestOptionsProvider,
    DefaultRequestOptionsProvider,
    InterpolatedRequestOptionsProvider,
    RequestOptionsProvider,
    SyncTokenRequestOptionsProvider,
)
from airbyte_cdk.sources.declarative.requesters.request_options.per_partition_request_option_provider import (
    PerPartitionRequestOptionsProvider,
)
from airbyte_cdk.sources.declarative.requesters.request_path import RequestPath
from airbyte_cdk.sources.declarative.requesters.requester import HttpMethod, Requester
from airbyte_cdk.sources.declarative.resolvers import (
    ComponentMappingDefinition,
    ConfigComponentsResolver,
    HttpComponentsResolver,
    ParametrizedComponentsResolver,
    StreamConfig,
    StreamParametersDefinition,
)
from airbyte_cdk.sources.declarative.retrievers import (
    AsyncRetriever,
    LazySimpleRetriever,
    SimpleRetriever,
)
from airbyte_cdk.sources.declarative.retrievers.file_uploader import (
    ConnectorBuilderFileUploader,
    DefaultFileUploader,
    FileUploader,
    LocalFileSystemFileWriter,
    NoopFileWriter,
)
from airbyte_cdk.sources.declarative.retrievers.file_uploader.default_file_uploader import (
    BUILDER_MAX_FILE_SIZE_BYTES,
    DEFAULT_MAX_FILE_SIZE_BYTES,
)
from airbyte_cdk.sources.declarative.retrievers.page_size_reducer import (
    PageSizeReduction,
    PageSizeResetPolicy,
)
from airbyte_cdk.sources.declarative.retrievers.pagination_tracker import PaginationTracker
from airbyte_cdk.sources.declarative.retrievers.request_window_splitting import (
    RequestWindowSplitting,
)
from airbyte_cdk.sources.declarative.schema import (
    ComplexFieldType,
    DefaultSchemaLoader,
    DynamicSchemaLoader,
    InlineSchemaLoader,
    JsonFileSchemaLoader,
    SchemaLoader,
    SchemaTypeIdentifier,
    TypesMap,
)
from airbyte_cdk.sources.declarative.schema.caching_schema_loader_decorator import (
    CachingSchemaLoaderDecorator,
)
from airbyte_cdk.sources.declarative.schema.composite_schema_loader import CompositeSchemaLoader
from airbyte_cdk.sources.declarative.spec import ConfigMigration, Spec
from airbyte_cdk.sources.declarative.stream_slicers import (
    StreamSlicer,
    StreamSlicerTestReadDecorator,
)
from airbyte_cdk.sources.declarative.stream_slicers.declarative_partition_generator import (
    DeclarativePartitionFactory,
    StreamSlicerPartitionGenerator,
)
from airbyte_cdk.sources.declarative.transformations import (
    AddFields,
    RecordTransformation,
    RemoveFields,
)
from airbyte_cdk.sources.declarative.transformations.add_fields import AddedFieldDefinition
from airbyte_cdk.sources.declarative.transformations.config_transformations import (
    ConfigAddFields,
    ConfigRemapField,
    ConfigRemoveFields,
)
from airbyte_cdk.sources.declarative.transformations.config_transformations.config_transformation import (
    ConfigTransformation,
)
from airbyte_cdk.sources.declarative.transformations.dpath_flatten_fields import (
    DpathFlattenFields,
    KeyTransformation,
)
from airbyte_cdk.sources.declarative.transformations.flatten_fields import (
    FlattenFields,
)
from airbyte_cdk.sources.declarative.transformations.keys_replace_transformation import (
    KeysReplaceTransformation,
)
from airbyte_cdk.sources.declarative.transformations.keys_to_lower_transformation import (
    KeysToLowerTransformation,
)
from airbyte_cdk.sources.declarative.transformations.keys_to_snake_transformation import (
    KeysToSnakeCaseTransformation,
)
from airbyte_cdk.sources.declarative.validators import (
    DpathValidator,
    PredicateValidator,
    ValidateAdheresToSchema,
    ValidateRegex,
)
from airbyte_cdk.sources.http_logger import format_http_message
from airbyte_cdk.sources.message import (
    InMemoryMessageRepository,
    LogAppenderMessageRepositoryDecorator,
    MessageRepository,
    NoopMessageRepository,
)
from airbyte_cdk.sources.message.repository import StateFilteringMessageRepository
from airbyte_cdk.sources.streams import NO_CURSOR_STATE_KEY
from airbyte_cdk.sources.streams.call_rate import (
    APIBudget,
    FixedWindowCallRatePolicy,
    HttpAPIBudget,
    HttpRequestRegexMatcher,
    MovingWindowCallRatePolicy,
    Rate,
    UnlimitedCallRatePolicy,
)
from airbyte_cdk.sources.streams.concurrent.abstract_stream import AbstractStream
from airbyte_cdk.sources.streams.concurrent.clamping import (
    ClampingEndProvider,
    ClampingStrategy,
    DayClampingStrategy,
    MonthClampingStrategy,
    NoClamping,
    WeekClampingStrategy,
    Weekday,
)
from airbyte_cdk.sources.streams.concurrent.cursor import (
    ConcurrentCursor,
    Cursor,
    CursorField,
    FinalStateCursor,
)
from airbyte_cdk.sources.streams.concurrent.default_stream import DefaultStream
from airbyte_cdk.sources.streams.concurrent.helpers import get_primary_key_from_stream
from airbyte_cdk.sources.streams.concurrent.partitions.stream_slicer import (
    StreamSlicer as ConcurrentStreamSlicer,
)
from airbyte_cdk.sources.streams.concurrent.state_converters.datetime_stream_state_converter import (
    CustomFormatConcurrentStreamStateConverter,
    DateTimeStreamStateConverter,
)
from airbyte_cdk.sources.streams.concurrent.state_converters.incrementing_count_stream_state_converter import (
    IncrementingCountStreamStateConverter,
)
from airbyte_cdk.sources.streams.http.error_handlers.response_models import ResponseAction
from airbyte_cdk.sources.types import Config
from airbyte_cdk.sources.utils.transform import TransformConfig, TypeTransformer
from airbyte_cdk.utils.traced_exception import AirbyteTracedException

ComponentDefinition = Mapping[str, Any]

SCHEMA_TRANSFORMER_TYPE_MAPPING = {
    SchemaNormalizationModel.None_: TransformConfig.NoTransform,
    SchemaNormalizationModel.Default: TransformConfig.DefaultSchemaNormalization,
}
_NO_STREAM_SLICING = SinglePartitionRouter(parameters={})

# Ideally this should use the value defined in ConcurrentDeclarativeSource, but
# this would be a circular import
MAX_SLICES = 5

# Smallest duration each `DatetimeParser`/`strftime` directive can distinguish, used by
# `_smallest_datetime_format_unit` to check `datetime_format` can represent `cursor_granularity`. A format with
# no entry here (e.g. a bare `%Y`/`%m`) is treated as "cannot determine" rather than rejected.
_DATETIME_FORMAT_DIRECTIVE_GRANULARITY: List[Tuple[str, datetime.timedelta]] = [
    ("%epoch_microseconds", datetime.timedelta(microseconds=1)),
    ("%s_as_float", datetime.timedelta(microseconds=1)),
    ("%f", datetime.timedelta(microseconds=1)),
    ("%_ms", datetime.timedelta(milliseconds=1)),
    ("%ms", datetime.timedelta(milliseconds=1)),
    ("%S", datetime.timedelta(seconds=1)),
    ("%s", datetime.timedelta(seconds=1)),
    ("%M", datetime.timedelta(minutes=1)),
    ("%H", datetime.timedelta(hours=1)),
    ("%I", datetime.timedelta(hours=1)),
    ("%d", datetime.timedelta(days=1)),
]

LOGGER = logging.getLogger(f"airbyte.model_to_component_factory")


class ModelToComponentFactory:
    EPOCH_DATETIME_FORMAT = "%s"

    def __init__(
        self,
        limit_pages_fetched_per_slice: Optional[int] = None,
        limit_slices_fetched: Optional[int] = None,
        emit_connector_builder_messages: bool = False,
        disable_retries: bool = False,
        disable_cache: bool = False,
        message_repository: Optional[MessageRepository] = None,
        connector_state_manager: Optional[ConnectorStateManager] = None,
        max_concurrent_async_job_count: Optional[int] = None,
        configured_catalog: Optional[ConfiguredAirbyteCatalog] = None,
        api_budget: Optional[APIBudget] = None,
        rate_limited_authenticators: Optional[
            Dict[str, RateLimitedMultipleTokenAuthenticator]
        ] = None,
        custom_components_trusted: bool = True,
        rate_limited_credential_identities: Optional[Dict[str, bool]] = None,
        builder_request_deadline: Optional[float] = None,
    ):
        self._init_mappings()
        self._custom_components_trusted = custom_components_trusted
        self._limit_pages_fetched_per_slice = limit_pages_fetched_per_slice
        self._limit_slices_fetched = limit_slices_fetched
        self._emit_connector_builder_messages = emit_connector_builder_messages
        self._builder_request_deadline = builder_request_deadline
        self._disable_retries = disable_retries
        self._disable_cache = disable_cache
        self._message_repository = message_repository or InMemoryMessageRepository(
            self._evaluate_log_level(emit_connector_builder_messages)
        )
        self._stream_name_to_configured_stream = self._create_stream_name_to_configured_stream(
            configured_catalog
        )
        self._connector_state_manager = connector_state_manager or ConnectorStateManager()
        self._api_budget: Optional[Union[APIBudget]] = api_budget
        # Shared instances so all streams see the same token quota counters (like api_budget)
        self._rate_limited_authenticators: Dict[str, RateLimitedMultipleTokenAuthenticator] = (
            rate_limited_authenticators if rate_limited_authenticators is not None else {}
        )
        # Credentials already built into an instance, mapped to whether a second instance for them
        # was reported. Shared with substream factories, like `_rate_limited_authenticators`.
        self._rate_limited_credential_identities: Dict[str, bool] = (
            rate_limited_credential_identities
            if rate_limited_credential_identities is not None
            else {}
        )
        self._job_tracker: JobTracker = JobTracker(max_concurrent_async_job_count or 1)
        # placeholder for deprecation warnings
        self._collected_deprecation_logs: List[ConnectorBuilderLogMessage] = []

    def _init_mappings(self) -> None:
        self.PYDANTIC_MODEL_TO_CONSTRUCTOR: Mapping[Type[BaseModel], Callable[..., Any]] = {
            AddedFieldDefinitionModel: self.create_added_field_definition,
            AddFieldsModel: self.create_add_fields,
            ApiKeyAuthenticatorModel: self.create_api_key_authenticator,
            BasicHttpAuthenticatorModel: self.create_basic_http_authenticator,
            BearerAuthenticatorModel: self.create_bearer_authenticator,
            CheckStreamModel: self.create_check_stream,
            DynamicStreamCheckConfigModel: self.create_dynamic_stream_check_config,
            CheckDynamicStreamModel: self.create_check_dynamic_stream,
            CompositeErrorHandlerModel: self.create_composite_error_handler,
            ConcurrencyLevelModel: self.create_concurrency_level,
            ConfigMigrationModel: self.create_config_migration,
            ConfigAddFieldsModel: self.create_config_add_fields,
            ConfigRemapFieldModel: self.create_config_remap_field,
            ConfigRemoveFieldsModel: self.create_config_remove_fields,
            ConstantBackoffStrategyModel: self.create_constant_backoff_strategy,
            CsvDecoderModel: self.create_csv_decoder,
            CursorPaginationModel: self.create_cursor_pagination,
            CustomAuthenticatorModel: self.create_custom_component,
            CustomBackoffStrategyModel: self.create_custom_component,
            CustomDecoderModel: self.create_custom_component,
            CustomErrorHandlerModel: self.create_custom_component,
            CustomRecordExtractorModel: self.create_custom_component,
            CustomRecordFilterModel: self.create_custom_component,
            CustomRequesterModel: self.create_custom_component,
            CustomRetrieverModel: self.create_custom_component,
            CustomSchemaLoader: self.create_custom_component,
            CustomSchemaNormalizationModel: self.create_custom_component,
            CustomStateMigration: self.create_custom_component,
            CustomPaginationStrategyModel: self.create_custom_component,
            CustomPartitionRouterModel: self.create_custom_component,
            CustomTransformationModel: self.create_custom_component,
            CustomValidationStrategyModel: self.create_custom_component,
            CustomConfigTransformationModel: self.create_custom_component,
            DeclarativeStreamModel: self.create_default_stream,
            DefaultErrorHandlerModel: self.create_default_error_handler,
            DefaultPaginatorModel: self.create_default_paginator,
            CombinedExtractorModel: self.create_combined_extractor,
            DpathExtractorModel: self.create_dpath_extractor,
            DpathValidatorModel: self.create_dpath_validator,
            ResponseToFileExtractorModel: self.create_response_to_file_extractor,
            ExponentialBackoffStrategyModel: self.create_exponential_backoff_strategy,
            SessionTokenAuthenticatorModel: self.create_session_token_authenticator,
            GroupByKeyMergeStrategyModel: self.create_group_by_key,
            HttpRequesterModel: self.create_http_requester,
            HttpResponseFilterModel: self.create_http_response_filter,
            InlineSchemaLoaderModel: self.create_inline_schema_loader,
            JsonDecoderModel: self.create_json_decoder,
            JsonItemsDecoderModel: self.create_json_items_decoder,
            JsonlDecoderModel: self.create_jsonl_decoder,
            JsonSchemaPropertySelectorModel: self.create_json_schema_property_selector,
            GzipDecoderModel: self.create_gzip_decoder,
            KeysToLowerModel: self.create_keys_to_lower_transformation,
            KeysToSnakeCaseModel: self.create_keys_to_snake_transformation,
            KeysReplaceModel: self.create_keys_replace_transformation,
            FlattenFieldsModel: self.create_flatten_fields,
            DpathFlattenFieldsModel: self.create_dpath_flatten_fields,
            IterableDecoderModel: self.create_iterable_decoder,
            XmlDecoderModel: self.create_xml_decoder,
            JsonFileSchemaLoaderModel: self.create_json_file_schema_loader,
            DynamicSchemaLoaderModel: self.create_dynamic_schema_loader,
            SchemaTypeIdentifierModel: self.create_schema_type_identifier,
            TypesMapModel: self.create_types_map,
            ComplexFieldTypeModel: self.create_complex_field_type,
            JwtAuthenticatorModel: self.create_jwt_authenticator,
            LegacyToPerPartitionStateMigrationModel: self.create_legacy_to_per_partition_state_migration,
            ListPartitionRouterModel: self.create_list_partition_router,
            MinMaxDatetimeModel: self.create_min_max_datetime,
            NoAuthModel: self.create_no_auth,
            NoPaginationModel: self.create_no_pagination,
            OAuthAuthenticatorModel: self.create_oauth_authenticator,
            OffsetIncrementModel: self.create_offset_increment,
            PageIncrementModel: self.create_page_increment,
            ParentStreamConfigModel: self.create_parent_stream_config_with_substream_wrapper,
            PredicateValidatorModel: self.create_predicate_validator,
            PropertiesFromEndpointModel: self.create_properties_from_endpoint,
            PropertyChunkingModel: self.create_property_chunking,
            QueryPropertiesModel: self.create_query_properties,
            ParentFieldPathModel: self.create_parent_field_path,
            RecordExpanderModel: self.create_record_expander,
            RecordFilterModel: self.create_record_filter,
            RecordSelectorModel: self.create_record_selector,
            RemoveFieldsModel: self.create_remove_fields,
            RequestPathModel: self.create_request_path,
            RequestOptionModel: self.create_request_option,
            LegacySessionTokenAuthenticatorModel: self.create_legacy_session_token_authenticator,
            SelectiveAuthenticatorModel: self.create_selective_authenticator,
            SimpleRetrieverModel: self.create_simple_retriever,
            StateDelegatingStreamModel: self.create_state_delegating_stream,
            SpecModel: self.create_spec,
            SubstreamPartitionRouterModel: self.create_substream_partition_router,
            ValidateAdheresToSchemaModel: self.create_validate_adheres_to_schema,
            ValidateRegexModel: self.create_validate_regex,
            WaitTimeFromHeaderModel: self.create_wait_time_from_header,
            WaitTimeFromResponseModel: self.create_wait_time_from_response,
            WaitUntilTimeFromHeaderModel: self.create_wait_until_time_from_header,
            AsyncRetrieverModel: self.create_async_retriever,
            HttpComponentsResolverModel: self.create_http_components_resolver,
            ConfigComponentsResolverModel: self.create_config_components_resolver,
            ParametrizedComponentsResolverModel: self.create_parametrized_components_resolver,
            StreamConfigModel: self.create_stream_config,
            ComponentMappingDefinitionModel: self.create_components_mapping_definition,
            ZipfileDecoderModel: self.create_zipfile_decoder,
            HTTPAPIBudgetModel: self.create_http_api_budget,
            FileUploaderModel: self.create_file_uploader,
            FixedWindowCallRatePolicyModel: self.create_fixed_window_call_rate_policy,
            MovingWindowCallRatePolicyModel: self.create_moving_window_call_rate_policy,
            UnlimitedCallRatePolicyModel: self.create_unlimited_call_rate_policy,
            RateModel: self.create_rate,
            HttpRequestRegexMatcherModel: self.create_http_request_matcher,
            RateLimitedMultipleTokenAuthenticatorModel: self.create_rate_limited_multiple_token_authenticator,
            GroupingPartitionRouterModel: self.create_grouping_partition_router,
            UnionPartitionRouterModel: self.create_union_partition_router,
        }

        # Needed for the case where we need to perform a second parse on the fields of a custom component
        self.TYPE_NAME_TO_MODEL = {cls.__name__: cls for cls in self.PYDANTIC_MODEL_TO_CONSTRUCTOR}

    @staticmethod
    def _create_stream_name_to_configured_stream(
        configured_catalog: Optional[ConfiguredAirbyteCatalog],
    ) -> Mapping[str, ConfiguredAirbyteStream]:
        return (
            {stream.stream.name: stream for stream in configured_catalog.streams}
            if configured_catalog
            else {}
        )

    def create_component(
        self,
        model_type: Type[BaseModel],
        component_definition: ComponentDefinition,
        config: Config,
        **kwargs: Any,
    ) -> Any:
        """
        Takes a given Pydantic model type and Mapping representing a component definition and creates a declarative component and
        subcomponents which will be used at runtime. This is done by first parsing the mapping into a Pydantic model and then creating
        creating declarative components from that model.

        :param model_type: The type of declarative component that is being initialized
        :param component_definition: The mapping that represents a declarative component
        :param config: The connector config that is provided by the customer
        :return: The declarative component to be used at runtime
        """

        component_type = component_definition.get("type")
        if component_definition.get("type") != model_type.__name__:
            raise ValueError(
                f"Expected manifest component of type {model_type.__name__}, but received {component_type} instead"
            )

        declarative_component_model = model_type.parse_obj(component_definition)

        if not isinstance(declarative_component_model, model_type):
            raise ValueError(
                f"Expected {model_type.__name__} component, but received {declarative_component_model.__class__.__name__}"
            )

        return self._create_component_from_model(
            model=declarative_component_model, config=config, **kwargs
        )

    def _create_component_from_model(self, model: BaseModel, config: Config, **kwargs: Any) -> Any:
        if model.__class__ not in self.PYDANTIC_MODEL_TO_CONSTRUCTOR:
            raise ValueError(
                f"{model.__class__} with attributes {model} is not a valid component type"
            )
        component_constructor = self.PYDANTIC_MODEL_TO_CONSTRUCTOR.get(model.__class__)
        if not component_constructor:
            raise ValueError(f"Could not find constructor for {model.__class__}")

        # collect deprecation warnings for supported models.
        if isinstance(model, BaseModelWithDeprecations):
            self._collect_model_deprecations(model)

        return component_constructor(model=model, config=config, **kwargs)

    def get_model_deprecations(self) -> List[ConnectorBuilderLogMessage]:
        """
        Returns the deprecation warnings that were collected during the creation of components.
        """
        return self._collected_deprecation_logs

    def _collect_model_deprecations(self, model: BaseModelWithDeprecations) -> None:
        """
        Collects deprecation logs from the given model and appends any new logs to the internal collection.

        This method checks if the provided model has deprecation logs (identified by the presence of the DEPRECATION_LOGS_TAG attribute and a non-None `_deprecation_logs` property). It iterates through each deprecation log in the model and appends it to the `_collected_deprecation_logs` list if it has not already been collected, ensuring that duplicate logs are avoided.

        Args:
            model (BaseModelWithDeprecations): The model instance from which to collect deprecation logs.
        """
        if hasattr(model, DEPRECATION_LOGS_TAG) and model._deprecation_logs is not None:
            for log in model._deprecation_logs:
                # avoid duplicates for deprecation logs observed.
                if log not in self._collected_deprecation_logs:
                    self._collected_deprecation_logs.append(log)

    def create_config_migration(
        self, model: ConfigMigrationModel, config: Config
    ) -> ConfigMigration:
        transformations: List[ConfigTransformation] = [
            self._create_component_from_model(transformation, config)
            for transformation in model.transformations
        ]

        return ConfigMigration(
            description=model.description,
            transformations=transformations,
        )

    def create_config_add_fields(
        self, model: ConfigAddFieldsModel, config: Config, **kwargs: Any
    ) -> ConfigAddFields:
        fields = [self._create_component_from_model(field, config) for field in model.fields]
        return ConfigAddFields(
            fields=fields,
            condition=model.condition or "",
        )

    @staticmethod
    def create_config_remove_fields(
        model: ConfigRemoveFieldsModel, config: Config, **kwargs: Any
    ) -> ConfigRemoveFields:
        return ConfigRemoveFields(
            field_pointers=model.field_pointers,
            condition=model.condition or "",
        )

    @staticmethod
    def create_config_remap_field(
        model: ConfigRemapFieldModel, config: Config, **kwargs: Any
    ) -> ConfigRemapField:
        mapping = cast(Mapping[str, Any], model.map)
        return ConfigRemapField(
            map=mapping,
            field_path=model.field_path,
            config=config,
        )

    def create_dpath_validator(self, model: DpathValidatorModel, config: Config) -> DpathValidator:
        strategy = self._create_component_from_model(model.validation_strategy, config)

        return DpathValidator(
            field_path=model.field_path,
            strategy=strategy,
        )

    def create_predicate_validator(
        self, model: PredicateValidatorModel, config: Config
    ) -> PredicateValidator:
        strategy = self._create_component_from_model(model.validation_strategy, config)

        return PredicateValidator(
            value=model.value,
            strategy=strategy,
        )

    @staticmethod
    def create_validate_adheres_to_schema(
        model: ValidateAdheresToSchemaModel, config: Config, **kwargs: Any
    ) -> ValidateAdheresToSchema:
        base_schema = cast(Mapping[str, Any], model.base_schema)
        return ValidateAdheresToSchema(
            schema=base_schema,
        )

    @staticmethod
    def create_validate_regex(model: ValidateRegexModel, config: Config) -> ValidateRegex:
        return ValidateRegex(pattern=model.pattern, error_message=model.error_message)

    @staticmethod
    def create_added_field_definition(
        model: AddedFieldDefinitionModel, config: Config, **kwargs: Any
    ) -> AddedFieldDefinition:
        interpolated_value = InterpolatedString.create(
            model.value, parameters=model.parameters or {}
        )
        return AddedFieldDefinition(
            path=model.path,
            value=interpolated_value,
            value_type=ModelToComponentFactory._json_schema_type_name_to_type(model.value_type),
            parameters=model.parameters or {},
        )

    def create_add_fields(self, model: AddFieldsModel, config: Config, **kwargs: Any) -> AddFields:
        added_field_definitions = [
            self._create_component_from_model(
                model=added_field_definition_model,
                value_type=ModelToComponentFactory._json_schema_type_name_to_type(
                    added_field_definition_model.value_type
                ),
                config=config,
            )
            for added_field_definition_model in model.fields
        ]
        return AddFields(
            fields=added_field_definitions,
            condition=model.condition or "",
            parameters=model.parameters or {},
        )

    def create_keys_to_lower_transformation(
        self, model: KeysToLowerModel, config: Config, **kwargs: Any
    ) -> KeysToLowerTransformation:
        return KeysToLowerTransformation()

    def create_keys_to_snake_transformation(
        self, model: KeysToSnakeCaseModel, config: Config, **kwargs: Any
    ) -> KeysToSnakeCaseTransformation:
        return KeysToSnakeCaseTransformation()

    def create_keys_replace_transformation(
        self, model: KeysReplaceModel, config: Config, **kwargs: Any
    ) -> KeysReplaceTransformation:
        return KeysReplaceTransformation(
            old=model.old, new=model.new, parameters=model.parameters or {}
        )

    def create_flatten_fields(
        self, model: FlattenFieldsModel, config: Config, **kwargs: Any
    ) -> FlattenFields:
        return FlattenFields(
            flatten_lists=model.flatten_lists if model.flatten_lists is not None else True
        )

    def create_dpath_flatten_fields(
        self, model: DpathFlattenFieldsModel, config: Config, **kwargs: Any
    ) -> DpathFlattenFields:
        model_field_path: List[Union[InterpolatedString, str]] = [x for x in model.field_path]
        key_transformation = (
            KeyTransformation(
                config=config,
                prefix=model.key_transformation.prefix,
                suffix=model.key_transformation.suffix,
                parameters=model.parameters or {},
            )
            if model.key_transformation is not None
            else None
        )
        return DpathFlattenFields(
            config=config,
            field_path=model_field_path,
            delete_origin_value=model.delete_origin_value
            if model.delete_origin_value is not None
            else False,
            replace_record=model.replace_record if model.replace_record is not None else False,
            key_transformation=key_transformation,
            parameters=model.parameters or {},
        )

    @staticmethod
    def _json_schema_type_name_to_type(value_type: Optional[ValueType]) -> Optional[Type[Any]]:
        if not value_type:
            return None
        names_to_types = {
            ValueType.string: str,
            ValueType.number: float,
            ValueType.integer: int,
            ValueType.boolean: bool,
        }
        return names_to_types[value_type]

    def create_api_key_authenticator(
        self,
        model: ApiKeyAuthenticatorModel,
        config: Config,
        token_provider: Optional[TokenProvider] = None,
        **kwargs: Any,
    ) -> ApiKeyAuthenticator:
        if model.inject_into is None and model.header is None:
            raise ValueError(
                "Expected either inject_into or header to be set for ApiKeyAuthenticator"
            )

        if model.inject_into is not None and model.header is not None:
            raise ValueError(
                "inject_into and header cannot be set both for ApiKeyAuthenticator - remove the deprecated header option"
            )

        if token_provider is not None and model.api_token != "":
            raise ValueError(
                "If token_provider is set, api_token is ignored and has to be set to empty string."
            )

        request_option = (
            self._create_component_from_model(
                model.inject_into, config, parameters=model.parameters or {}
            )
            if model.inject_into
            else RequestOption(
                inject_into=RequestOptionType.header,
                field_name=model.header or "",
                parameters=model.parameters or {},
            )
        )

        return ApiKeyAuthenticator(
            token_provider=(
                token_provider
                if token_provider is not None
                else InterpolatedStringTokenProvider(
                    api_token=model.api_token or "",
                    config=config,
                    parameters=model.parameters or {},
                )
            ),
            request_option=request_option,
            config=config,
            parameters=model.parameters or {},
        )

    def create_legacy_to_per_partition_state_migration(
        self,
        model: LegacyToPerPartitionStateMigrationModel,
        config: Mapping[str, Any],
        declarative_stream: DeclarativeStreamModel,
    ) -> LegacyToPerPartitionStateMigration:
        retriever = declarative_stream.retriever
        if not isinstance(retriever, (SimpleRetrieverModel, AsyncRetrieverModel)):
            raise ValueError(
                f"LegacyToPerPartitionStateMigrations can only be applied on a DeclarativeStream with a SimpleRetriever or AsyncRetriever. Got {type(retriever)}"
            )
        partition_router = retriever.partition_router
        if not isinstance(
            partition_router,
            (
                SubstreamPartitionRouterModel,
                CustomPartitionRouterModel,
                UnionPartitionRouterModel,
            ),
        ):
            raise ValueError(
                f"LegacyToPerPartitionStateMigrations can only be applied on a SimpleRetriever with a SubstreamPartitionRouter, UnionPartitionRouter or CustomPartitionRouter. Got {type(partition_router)}"
            )
        if not isinstance(partition_router, UnionPartitionRouterModel) and not hasattr(
            partition_router, "parent_stream_configs"
        ):
            raise ValueError(
                "LegacyToPerPartitionStateMigrations can only be applied with a parent stream configuration."
            )

        if not hasattr(declarative_stream, "incremental_sync"):
            raise ValueError(
                "LegacyToPerPartitionStateMigrations can only be applied with an incremental_sync configuration."
            )

        return LegacyToPerPartitionStateMigration(
            partition_router,  # type: ignore # was already checked above
            declarative_stream.incremental_sync,  # type: ignore # was already checked. Migration can be applied only to incremental streams.
            config,
            declarative_stream.parameters,  # type: ignore # different type is expected here Mapping[str, Any], got Dict[str, Any]
        )

    def create_session_token_authenticator(
        self, model: SessionTokenAuthenticatorModel, config: Config, *, name: str, **kwargs: Any
    ) -> Union[ApiKeyAuthenticator, BearerAuthenticator]:
        self._reject_reduce_page_size_action(
            model.login_requester, f"`login_requester` of the SessionTokenAuthenticator of {name}"
        )
        self._reject_split_request_window_action(
            model.login_requester, f"`login_requester` of the SessionTokenAuthenticator of {name}"
        )
        decoder = (
            self._create_component_from_model(model=model.decoder, config=config)
            if model.decoder
            else JsonDecoder(parameters={})
        )
        login_requester = self._create_component_from_model(
            model=model.login_requester,
            config=config,
            name=f"{name}_login_requester",
            decoder=decoder,
        )
        token_provider = SessionTokenProvider(
            login_requester=login_requester,
            session_token_path=model.session_token_path,
            expiration_duration=parse_duration(model.expiration_duration)
            if model.expiration_duration
            else None,
            parameters=model.parameters or {},
            message_repository=self._message_repository,
            decoder=decoder,
        )
        if model.request_authentication.type == "Bearer":
            return ModelToComponentFactory.create_bearer_authenticator(
                BearerAuthenticatorModel(type="BearerAuthenticator", api_token=""),  # type: ignore # $parameters has a default value
                config,
                token_provider=token_provider,
            )
        else:
            # Get the api_token template if specified, default to just the session token
            api_token_template = (
                getattr(model.request_authentication, "api_token", None) or "{{ session_token }}"
            )
            final_token_provider: TokenProvider = InterpolatedSessionTokenProvider(
                config=config,
                api_token=api_token_template,
                session_token_provider=token_provider,
                parameters=model.parameters or {},
            )
            return self.create_api_key_authenticator(
                ApiKeyAuthenticatorModel(
                    type="ApiKeyAuthenticator",
                    api_token="",
                    inject_into=model.request_authentication.inject_into,
                ),  # type: ignore # $parameters and headers default to None
                config=config,
                token_provider=final_token_provider,
            )

    @staticmethod
    def create_basic_http_authenticator(
        model: BasicHttpAuthenticatorModel, config: Config, **kwargs: Any
    ) -> BasicHttpAuthenticator:
        return BasicHttpAuthenticator(
            password=model.password or "",
            username=model.username,
            config=config,
            parameters=model.parameters or {},
        )

    @staticmethod
    def create_bearer_authenticator(
        model: BearerAuthenticatorModel,
        config: Config,
        token_provider: Optional[TokenProvider] = None,
        **kwargs: Any,
    ) -> BearerAuthenticator:
        if token_provider is not None and model.api_token != "":
            raise ValueError(
                "If token_provider is set, api_token is ignored and has to be set to empty string."
            )
        return BearerAuthenticator(
            token_provider=(
                token_provider
                if token_provider is not None
                else InterpolatedStringTokenProvider(
                    api_token=model.api_token or "",
                    config=config,
                    parameters=model.parameters or {},
                )
            ),
            config=config,
            parameters=model.parameters or {},
        )

    @staticmethod
    def create_dynamic_stream_check_config(
        model: DynamicStreamCheckConfigModel, config: Config, **kwargs: Any
    ) -> DynamicStreamCheckConfig:
        return DynamicStreamCheckConfig(
            dynamic_stream_name=model.dynamic_stream_name,
            stream_count=model.stream_count,
        )

    def create_check_stream(
        self, model: CheckStreamModel, config: Config, **kwargs: Any
    ) -> CheckStream:
        if model.dynamic_streams_check_configs is None and model.stream_names is None:
            raise ValueError(
                "Expected either stream_names or dynamic_streams_check_configs to be set for CheckStream"
            )

        dynamic_streams_check_configs = (
            [
                self._create_component_from_model(model=dynamic_stream_check_config, config=config)
                for dynamic_stream_check_config in model.dynamic_streams_check_configs
            ]
            if model.dynamic_streams_check_configs
            else []
        )

        # `model.config_overrides` is deliberately not read here. The source applies it around the whole
        # check operation (`ConcurrentDeclarativeSource._config_overridden_for_check`), which is what makes
        # it work for every checker type rather than only this one. Do not wire it in a second time.
        return CheckStream(
            stream_names=model.stream_names or [],
            dynamic_streams_check_configs=dynamic_streams_check_configs,
            parameters={},
        )

    @staticmethod
    def create_check_dynamic_stream(
        model: CheckDynamicStreamModel, config: Config, **kwargs: Any
    ) -> CheckDynamicStream:
        assert model.use_check_availability is not None  # for mypy

        use_check_availability = model.use_check_availability

        # See `create_check_stream`: `model.config_overrides` is applied by the source, not here.
        return CheckDynamicStream(
            stream_count=model.stream_count,
            use_check_availability=use_check_availability,
            parameters={},
        )

    def create_composite_error_handler(
        self, model: CompositeErrorHandlerModel, config: Config, **kwargs: Any
    ) -> CompositeErrorHandler:
        error_handlers = [
            self._create_component_from_model(model=error_handler_model, config=config)
            for error_handler_model in model.error_handlers
        ]
        return CompositeErrorHandler(
            error_handlers=error_handlers, parameters=model.parameters or {}
        )

    @staticmethod
    def create_concurrency_level(
        model: ConcurrencyLevelModel, config: Config, **kwargs: Any
    ) -> ConcurrencyLevel:
        return ConcurrencyLevel(
            default_concurrency=model.default_concurrency,
            max_concurrency=model.max_concurrency,
            config=config,
            parameters={},
        )

    @staticmethod
    def apply_stream_state_migrations(
        stream_state_migrations: List[Any] | None, stream_state: MutableMapping[str, Any]
    ) -> MutableMapping[str, Any]:
        if stream_state_migrations:
            for state_migration in stream_state_migrations:
                if state_migration.should_migrate(stream_state):
                    # The state variable is expected to be mutable but the migrate method returns an immutable mapping.
                    stream_state = dict(state_migration.migrate(stream_state))
        return stream_state

    def create_concurrent_cursor_from_datetime_based_cursor(
        self,
        model_type: Type[BaseModel],
        component_definition: ComponentDefinition,
        stream_name: str,
        stream_namespace: Optional[str],
        stream_state: MutableMapping[str, Any],
        config: Config,
        message_repository: Optional[MessageRepository] = None,
        runtime_lookback_window: Optional[datetime.timedelta] = None,
        **kwargs: Any,
    ) -> ConcurrentCursor:
        component_type = component_definition.get("type")
        if component_definition.get("type") != model_type.__name__:
            raise ValueError(
                f"Expected manifest component of type {model_type.__name__}, but received {component_type} instead"
            )

        # FIXME the interfaces of the concurrent cursor are kind of annoying as they take a `ComponentDefinition` instead of the actual model. This was done because the ConcurrentDeclarativeSource didn't have access to the models [here for example](https://github.com/airbytehq/airbyte-python-cdk/blob/f525803b3fec9329e4cc8478996a92bf884bfde9/airbyte_cdk/sources/declarative/concurrent_declarative_source.py#L354C54-L354C91). So now we have two cases:
        # * The ComponentDefinition comes from model.__dict__ in which case we have `parameters`
        # * The ComponentDefinition comes from the manifest as a dict in which case we have `$parameters`
        # We should change those interfaces to use the model once we clean up the code in CDS at which point the parameter propagation should happen as part of the ModelToComponentFactory.
        if "$parameters" not in component_definition and "parameters" in component_definition:
            component_definition["$parameters"] = component_definition.get("parameters")  # type: ignore  # This is a dict
        datetime_based_cursor_model = model_type.parse_obj(component_definition)

        if not isinstance(datetime_based_cursor_model, DatetimeBasedCursorModel):
            raise ValueError(
                f"Expected {model_type.__name__} component, but received {datetime_based_cursor_model.__class__.__name__}"
            )

        model_parameters = datetime_based_cursor_model.parameters or {}

        cursor_field = self._get_catalog_defined_cursor_field(
            stream_name=stream_name,
            allow_catalog_defined_cursor_field=datetime_based_cursor_model.allow_catalog_defined_cursor_field
            or False,
        )

        if not cursor_field:
            interpolated_cursor_field = InterpolatedString.create(
                datetime_based_cursor_model.cursor_field,
                parameters=model_parameters,
            )
            cursor_field = CursorField(
                cursor_field_key=interpolated_cursor_field.eval(config=config),
                supports_catalog_defined_cursor_field=datetime_based_cursor_model.allow_catalog_defined_cursor_field
                or False,
            )

        interpolated_partition_field_start = InterpolatedString.create(
            datetime_based_cursor_model.partition_field_start or "start_time",
            parameters=model_parameters,
        )
        interpolated_partition_field_end = InterpolatedString.create(
            datetime_based_cursor_model.partition_field_end or "end_time",
            parameters=model_parameters,
        )

        slice_boundary_fields = (
            interpolated_partition_field_start.eval(config=config),
            interpolated_partition_field_end.eval(config=config),
        )

        datetime_format = datetime_based_cursor_model.datetime_format

        cursor_granularity = (
            parse_duration(datetime_based_cursor_model.cursor_granularity)
            if datetime_based_cursor_model.cursor_granularity
            else None
        )

        lookback_window = None
        interpolated_lookback_window = (
            InterpolatedString.create(
                datetime_based_cursor_model.lookback_window,
                parameters=model_parameters,
            )
            if datetime_based_cursor_model.lookback_window
            else None
        )
        if interpolated_lookback_window:
            evaluated_lookback_window = interpolated_lookback_window.eval(config=config)
            if evaluated_lookback_window:
                lookback_window = parse_duration(evaluated_lookback_window)

        connector_state_converter: DateTimeStreamStateConverter
        connector_state_converter = CustomFormatConcurrentStreamStateConverter(
            datetime_format=datetime_format,
            input_datetime_formats=datetime_based_cursor_model.cursor_datetime_formats,
            is_sequential_state=True,  # ConcurrentPerPartitionCursor only works with sequential state
            cursor_granularity=cursor_granularity,
        )

        # Adjusts the stream state by applying the runtime lookback window.
        # This is used to ensure correct state handling in case of failed partitions.
        stream_state_value = stream_state.get(cursor_field.cursor_field_key)
        if runtime_lookback_window and stream_state_value:
            new_stream_state = (
                connector_state_converter.parse_timestamp(stream_state_value)
                - runtime_lookback_window
            )
            stream_state[cursor_field.cursor_field_key] = connector_state_converter.output_format(
                new_stream_state
            )

        start_date_runtime_value: Union[InterpolatedString, str, MinMaxDatetime]
        if isinstance(datetime_based_cursor_model.start_datetime, MinMaxDatetimeModel):
            start_date_runtime_value = self.create_min_max_datetime(
                model=datetime_based_cursor_model.start_datetime, config=config
            )
        else:
            start_date_runtime_value = datetime_based_cursor_model.start_datetime

        end_date_runtime_value: Optional[Union[InterpolatedString, str, MinMaxDatetime]]
        if isinstance(datetime_based_cursor_model.end_datetime, MinMaxDatetimeModel):
            end_date_runtime_value = self.create_min_max_datetime(
                model=datetime_based_cursor_model.end_datetime, config=config
            )
        else:
            end_date_runtime_value = datetime_based_cursor_model.end_datetime

        interpolated_start_date = MinMaxDatetime.create(
            interpolated_string_or_min_max_datetime=start_date_runtime_value,
            parameters=datetime_based_cursor_model.parameters,
        )
        interpolated_end_date = (
            None
            if not end_date_runtime_value
            else MinMaxDatetime.create(
                end_date_runtime_value, datetime_based_cursor_model.parameters
            )
        )

        # If datetime format is not specified then start/end datetime should inherit it from the stream slicer
        if not interpolated_start_date.datetime_format:
            interpolated_start_date.datetime_format = datetime_format
        if interpolated_end_date and not interpolated_end_date.datetime_format:
            interpolated_end_date.datetime_format = datetime_format

        start_date = interpolated_start_date.get_datetime(config=config)
        end_date_provider = (
            partial(interpolated_end_date.get_datetime, config)
            if interpolated_end_date
            else connector_state_converter.get_end_provider()
        )

        if (
            datetime_based_cursor_model.step and not datetime_based_cursor_model.cursor_granularity
        ) or (
            not datetime_based_cursor_model.step and datetime_based_cursor_model.cursor_granularity
        ):
            raise ValueError(
                f"If step is defined, cursor_granularity should be as well and vice-versa. "
                f"Right now, step is `{datetime_based_cursor_model.step}` and cursor_granularity is `{datetime_based_cursor_model.cursor_granularity}`"
            )

        # When step is not defined, default to a step size from the starting date to the present moment
        step_length = datetime.timedelta.max
        interpolated_step = (
            InterpolatedString.create(
                datetime_based_cursor_model.step,
                parameters=model_parameters,
            )
            if datetime_based_cursor_model.step
            else None
        )
        if interpolated_step:
            evaluated_step = interpolated_step.eval(config)
            if evaluated_step:
                step_length = parse_duration(evaluated_step)

        clamping_strategy: ClampingStrategy = NoClamping()
        if datetime_based_cursor_model.clamping:
            # While it is undesirable to interpolate within the model factory (as opposed to at runtime),
            # it is still better than shifting interpolation low-code concept into the ConcurrentCursor runtime
            # object which we want to keep agnostic of being low-code
            target = InterpolatedString(
                string=datetime_based_cursor_model.clamping.target,
                parameters=model_parameters,
            )
            evaluated_target = target.eval(config=config)
            match evaluated_target:
                case "DAY":
                    clamping_strategy = DayClampingStrategy()
                    end_date_provider = ClampingEndProvider(
                        DayClampingStrategy(is_ceiling=False),
                        end_date_provider,  # type: ignore  # Having issues w/ inspection for GapType and CursorValueType as shown in existing tests. Confirmed functionality is working in practice
                        granularity=cursor_granularity or datetime.timedelta(seconds=1),
                    )
                case "WEEK":
                    if (
                        not datetime_based_cursor_model.clamping.target_details
                        or "weekday" not in datetime_based_cursor_model.clamping.target_details
                    ):
                        raise ValueError(
                            "Given WEEK clamping, weekday needs to be provided as target_details"
                        )
                    weekday = self._assemble_weekday(
                        datetime_based_cursor_model.clamping.target_details["weekday"]
                    )
                    clamping_strategy = WeekClampingStrategy(weekday)
                    end_date_provider = ClampingEndProvider(
                        WeekClampingStrategy(weekday, is_ceiling=False),
                        end_date_provider,  # type: ignore  # Having issues w/ inspection for GapType and CursorValueType as shown in existing tests. Confirmed functionality is working in practice
                        granularity=cursor_granularity or datetime.timedelta(days=1),
                    )
                case "MONTH":
                    clamping_strategy = MonthClampingStrategy()
                    end_date_provider = ClampingEndProvider(
                        MonthClampingStrategy(is_ceiling=False),
                        end_date_provider,  # type: ignore  # Having issues w/ inspection for GapType and CursorValueType as shown in existing tests. Confirmed functionality is working in practice
                        granularity=cursor_granularity or datetime.timedelta(days=1),
                    )
                case _:
                    raise ValueError(
                        f"Invalid clamping target {evaluated_target}, expected DAY, WEEK, MONTH"
                    )

        return ConcurrentCursor(
            stream_name=stream_name,
            stream_namespace=stream_namespace,
            stream_state=stream_state,
            message_repository=message_repository or self._message_repository,
            connector_state_manager=self._connector_state_manager,
            connector_state_converter=connector_state_converter,
            cursor_field=cursor_field,
            slice_boundary_fields=slice_boundary_fields,
            start=start_date,  # type: ignore  # Having issues w/ inspection for GapType and CursorValueType as shown in existing tests. Confirmed functionality is working in practice
            end_provider=end_date_provider,  # type: ignore  # Having issues w/ inspection for GapType and CursorValueType as shown in existing tests. Confirmed functionality is working in practice
            lookback_window=lookback_window,
            slice_range=step_length,
            cursor_granularity=cursor_granularity,
            clamping_strategy=clamping_strategy,
            is_compare_strictly=datetime_based_cursor_model.is_compare_strictly or False,
        )

    def create_concurrent_cursor_from_incrementing_count_cursor(
        self,
        model_type: Type[BaseModel],
        component_definition: ComponentDefinition,
        stream_name: str,
        stream_namespace: Optional[str],
        stream_state: MutableMapping[str, Any],
        config: Config,
        message_repository: Optional[MessageRepository] = None,
        **kwargs: Any,
    ) -> ConcurrentCursor:
        component_type = component_definition.get("type")
        if component_definition.get("type") != model_type.__name__:
            raise ValueError(
                f"Expected manifest component of type {model_type.__name__}, but received {component_type} instead"
            )

        incrementing_count_cursor_model = model_type.parse_obj(component_definition)

        if not isinstance(incrementing_count_cursor_model, IncrementingCountCursorModel):
            raise ValueError(
                f"Expected {model_type.__name__} component, but received {incrementing_count_cursor_model.__class__.__name__}"
            )

        start_value: Union[int, str, None] = incrementing_count_cursor_model.start_value
        # Pydantic Union type coercion can convert int 0 to string '0' depending on Union order.
        # We need to handle both int and str representations of numeric values.
        # Evaluate the InterpolatedString and convert to int for the ConcurrentCursor.
        if start_value is not None:
            interpolated_start_value = InterpolatedString.create(
                str(start_value),  # Ensure we pass a string to InterpolatedString.create
                parameters=incrementing_count_cursor_model.parameters or {},
            )
            evaluated_start_value: int = int(interpolated_start_value.eval(config=config))
        else:
            evaluated_start_value = 0

        cursor_field = self._get_catalog_defined_cursor_field(
            stream_name=stream_name,
            allow_catalog_defined_cursor_field=incrementing_count_cursor_model.allow_catalog_defined_cursor_field
            or False,
        )

        if not cursor_field:
            interpolated_cursor_field = InterpolatedString.create(
                incrementing_count_cursor_model.cursor_field,
                parameters=incrementing_count_cursor_model.parameters or {},
            )
            cursor_field = CursorField(
                cursor_field_key=interpolated_cursor_field.eval(config=config),
                supports_catalog_defined_cursor_field=incrementing_count_cursor_model.allow_catalog_defined_cursor_field
                or False,
            )

        connector_state_converter = IncrementingCountStreamStateConverter(
            is_sequential_state=True,  # ConcurrentPerPartitionCursor only works with sequential state
        )

        return ConcurrentCursor(
            stream_name=stream_name,
            stream_namespace=stream_namespace,
            stream_state=stream_state,
            message_repository=message_repository or self._message_repository,
            connector_state_manager=self._connector_state_manager,
            connector_state_converter=connector_state_converter,
            cursor_field=cursor_field,
            slice_boundary_fields=None,
            start=evaluated_start_value,  # type: ignore  # Having issues w/ inspection for GapType and CursorValueType as shown in existing tests. Confirmed functionality is working in practice
            end_provider=connector_state_converter.get_end_provider(),  # type: ignore  # Having issues w/ inspection for GapType and CursorValueType as shown in existing tests. Confirmed functionality is working in practice
        )

    def _assemble_weekday(self, weekday: str) -> Weekday:
        match weekday:
            case "MONDAY":
                return Weekday.MONDAY
            case "TUESDAY":
                return Weekday.TUESDAY
            case "WEDNESDAY":
                return Weekday.WEDNESDAY
            case "THURSDAY":
                return Weekday.THURSDAY
            case "FRIDAY":
                return Weekday.FRIDAY
            case "SATURDAY":
                return Weekday.SATURDAY
            case "SUNDAY":
                return Weekday.SUNDAY
            case _:
                raise ValueError(f"Unknown weekday {weekday}")

    def create_concurrent_cursor_from_perpartition_cursor(
        self,
        state_manager: ConnectorStateManager,
        model_type: Type[BaseModel],
        component_definition: ComponentDefinition,
        stream_name: str,
        stream_namespace: Optional[str],
        config: Config,
        stream_state: MutableMapping[str, Any],
        partition_router: PartitionRouter,
        attempt_to_create_cursor_if_not_provided: bool = False,
        **kwargs: Any,
    ) -> ConcurrentPerPartitionCursor:
        component_type = component_definition.get("type")
        if component_definition.get("type") != model_type.__name__:
            raise ValueError(
                f"Expected manifest component of type {model_type.__name__}, but received {component_type} instead"
            )

        # FIXME the interfaces of the concurrent cursor are kind of annoying as they take a `ComponentDefinition` instead of the actual model. This was done because the ConcurrentDeclarativeSource didn't have access to the models [here for example](https://github.com/airbytehq/airbyte-python-cdk/blob/f525803b3fec9329e4cc8478996a92bf884bfde9/airbyte_cdk/sources/declarative/concurrent_declarative_source.py#L354C54-L354C91). So now we have two cases:
        # * The ComponentDefinition comes from model.__dict__ in which case we have `parameters`
        # * The ComponentDefinition comes from the manifest as a dict in which case we have `$parameters`
        # We should change those interfaces to use the model once we clean up the code in CDS at which point the parameter propagation should happen as part of the ModelToComponentFactory.
        if "$parameters" not in component_definition and "parameters" in component_definition:
            component_definition["$parameters"] = component_definition.get("parameters")  # type: ignore  # This is a dict
        datetime_based_cursor_model = model_type.parse_obj(component_definition)

        if not isinstance(datetime_based_cursor_model, DatetimeBasedCursorModel):
            raise ValueError(
                f"Expected {model_type.__name__} component, but received {datetime_based_cursor_model.__class__.__name__}"
            )

        cursor_field = self._get_catalog_defined_cursor_field(
            stream_name=stream_name,
            allow_catalog_defined_cursor_field=datetime_based_cursor_model.allow_catalog_defined_cursor_field
            or False,
        )

        if not cursor_field:
            interpolated_cursor_field = InterpolatedString.create(
                datetime_based_cursor_model.cursor_field,
                # FIXME the interfaces of the concurrent cursor are kind of annoying as they take a `ComponentDefinition` instead of the actual model. This was done because the ConcurrentDeclarativeSource didn't have access to the models [here for example](https://github.com/airbytehq/airbyte-python-cdk/blob/f525803b3fec9329e4cc8478996a92bf884bfde9/airbyte_cdk/sources/declarative/concurrent_declarative_source.py#L354C54-L354C91). So now we have two cases:
                # * The ComponentDefinition comes from model.__dict__ in which case we have `parameters`
                # * The ComponentDefinition comes from the manifest as a dict in which case we have `$parameters`
                # We should change those interfaces to use the model once we clean up the code in CDS at which point the parameter propagation should happen as part of the ModelToComponentFactory.
                parameters=datetime_based_cursor_model.parameters or {},
            )
            cursor_field = CursorField(
                cursor_field_key=interpolated_cursor_field.eval(config=config),
                supports_catalog_defined_cursor_field=datetime_based_cursor_model.allow_catalog_defined_cursor_field
                or False,
            )

        datetime_format = datetime_based_cursor_model.datetime_format

        cursor_granularity = (
            parse_duration(datetime_based_cursor_model.cursor_granularity)
            if datetime_based_cursor_model.cursor_granularity
            else None
        )

        connector_state_converter: DateTimeStreamStateConverter
        connector_state_converter = CustomFormatConcurrentStreamStateConverter(
            datetime_format=datetime_format,
            input_datetime_formats=datetime_based_cursor_model.cursor_datetime_formats,
            is_sequential_state=True,  # ConcurrentPerPartitionCursor only works with sequential state
            cursor_granularity=cursor_granularity,
        )

        # Create the cursor factory
        cursor_factory = ConcurrentCursorFactory(
            partial(
                self.create_concurrent_cursor_from_datetime_based_cursor,
                state_manager=state_manager,
                model_type=model_type,
                component_definition=component_definition,
                stream_name=stream_name,
                stream_namespace=stream_namespace,
                config=config,
                message_repository=NoopMessageRepository(),
            )
        )

        # Per-partition state doesn't make sense for GroupingPartitionRouter, so force the global state
        use_global_cursor = isinstance(
            partition_router, GroupingPartitionRouter
        ) or component_definition.get("global_substream_cursor", False)

        # Return the concurrent cursor and state converter
        return ConcurrentPerPartitionCursor(
            cursor_factory=cursor_factory,
            partition_router=partition_router,
            stream_name=stream_name,
            stream_namespace=stream_namespace,
            stream_state=stream_state,
            message_repository=self._message_repository,  # type: ignore
            connector_state_manager=state_manager,
            connector_state_converter=connector_state_converter,
            cursor_field=cursor_field,
            use_global_cursor=use_global_cursor,
            attempt_to_create_cursor_if_not_provided=attempt_to_create_cursor_if_not_provided,
        )

    @staticmethod
    def create_constant_backoff_strategy(
        model: ConstantBackoffStrategyModel, config: Config, **kwargs: Any
    ) -> ConstantBackoffStrategy:
        ModelToComponentFactory._validate_jitter_range(model.jitter_range_in_seconds)
        return ConstantBackoffStrategy(
            backoff_time_in_seconds=model.backoff_time_in_seconds,
            jitter_range_in_seconds=model.jitter_range_in_seconds,
            config=config,
            parameters=model.parameters or {},
        )

    @staticmethod
    def _validate_jitter_range(jitter_range_in_seconds: Optional[float]) -> None:
        if jitter_range_in_seconds is not None and jitter_range_in_seconds < 0:
            raise ValueError("jitter_range_in_seconds must be greater than or equal to 0")

    def create_cursor_pagination(
        self,
        model: CursorPaginationModel,
        config: Config,
        decoder: Optional[Decoder] = None,
        **kwargs: Any,
    ) -> CursorPaginationStrategy:
        # None when nested under a custom component, which cannot pass a decoder
        if decoder is None:
            decoder = JsonDecoder(parameters={})
        if isinstance(decoder, PaginationDecoderDecorator):
            inner_decoder = decoder.decoder
        else:
            inner_decoder = decoder
            decoder = PaginationDecoderDecorator(decoder=decoder)

        if self._is_supported_decoder_for_pagination(inner_decoder):
            decoder_to_use = decoder
        else:
            raise ValueError(
                self._UNSUPPORTED_DECODER_ERROR.format(decoder_type=type(inner_decoder))
            )

        # Pydantic v1 Union type coercion can convert int to string depending on Union order.
        # If page_size is a string that represents an integer (not an interpolation), convert it back.
        page_size = model.page_size
        if isinstance(page_size, str) and page_size.isdigit():
            page_size = int(page_size)

        return CursorPaginationStrategy(
            cursor_value=model.cursor_value,
            decoder=decoder_to_use,
            page_size=page_size,
            stop_condition=model.stop_condition,
            config=config,
            parameters=model.parameters or {},
        )

    def create_custom_component(self, model: Any, config: Config, **kwargs: Any) -> Any:
        """
        Generically creates a custom component based on the model type and a class_name reference to the custom Python class being
        instantiated. Only the model's additional properties that match the custom class definition are passed to the constructor
        :param model: The Pydantic model of the custom component being created
        :param config: The custom defined connector config
        :return: The declarative component built from the Pydantic model to be used at runtime
        """
        # Instantiating a custom component means importing and executing arbitrary code referenced
        # by `class_name`. Manifests supplied by a caller, whether through the config or directly to
        # the manifest server, are untrusted input and could point `class_name` at any importable
        # callable, so they honor the same `AIRBYTE_ENABLE_UNSAFE_CODE` gate as injected
        # `components.py` code. Manifests bundled in a published connector image are trusted and may
        # always use their bundled custom components.
        manifest_is_untrusted = not self._custom_components_trusted or bool(
            config.get(INJECTED_MANIFEST)
        )
        if manifest_is_untrusted and not custom_code_execution_permitted():
            raise AirbyteCustomCodeNotPermittedError

        custom_component_class = self._get_class_from_fully_qualified_class_name(model.class_name)
        component_fields = get_type_hints(custom_component_class)
        model_args = model.dict()
        model_args["config"] = config

        # There are cases where a parent component will pass arguments to a child component via kwargs. When there are field collisions
        # we defer to these arguments over the component's definition
        for key, arg in kwargs.items():
            model_args[key] = arg

        # Pydantic is unable to parse a custom component's fields that are subcomponents into models because their fields and types are not
        # defined in the schema. The fields and types are defined within the Python class implementation. Pydantic can only parse down to
        # the custom component and this code performs a second parse to convert the sub-fields first into models, then declarative components
        for model_field, model_value in model_args.items():
            # If a custom component field doesn't have a type set, we try to use the type hints to infer the type
            if (
                isinstance(model_value, dict)
                and "type" not in model_value
                and model_field in component_fields
            ):
                derived_type = self._derive_component_type_from_type_hints(
                    component_fields.get(model_field)
                )
                if derived_type:
                    model_value["type"] = derived_type

            if self._is_component(model_value):
                model_args[model_field] = self._create_nested_component(
                    model,
                    model_field,
                    model_value,
                    config,
                    **kwargs,
                )
            elif isinstance(model_value, list):
                vals = []
                for v in model_value:
                    if isinstance(v, dict) and "type" not in v and model_field in component_fields:
                        derived_type = self._derive_component_type_from_type_hints(
                            component_fields.get(model_field)
                        )
                        if derived_type:
                            v["type"] = derived_type
                    if self._is_component(v):
                        vals.append(
                            self._create_nested_component(
                                model,
                                model_field,
                                v,
                                config,
                                **kwargs,
                            )
                        )
                    else:
                        vals.append(v)
                model_args[model_field] = vals

        kwargs = {
            class_field: model_args[class_field]
            for class_field in component_fields.keys()
            if class_field in model_args
        }

        if "api_budget" in component_fields and kwargs.get("api_budget") is None:
            kwargs["api_budget"] = self._api_budget

        return custom_component_class(**kwargs)

    @staticmethod
    def _get_class_from_fully_qualified_class_name(
        full_qualified_class_name: str,
    ) -> Any:
        """Get a class from its fully qualified name.

        If a custom components module is needed, we assume it is already registered - probably
        as `source_declarative_manifest.components` or `components`.

        Args:
            full_qualified_class_name (str): The fully qualified name of the class (e.g., "module.ClassName").

        Returns:
            Any: The class object.

        Raises:
            ValueError: If the class cannot be loaded.
        """
        split = full_qualified_class_name.split(".")
        module_name_full = ".".join(split[:-1])
        class_name = split[-1]

        try:
            module_ref = importlib.import_module(module_name_full)
        except ModuleNotFoundError as e:
            if split[0] == "source_declarative_manifest":
                # During testing, the modules containing the custom components are not moved to source_declarative_manifest. In order to run the test, add the source folder to your PYTHONPATH or add it runtime using sys.path.append
                try:
                    module_name_with_source_declarative_manifest = ".".join(split[1:-1])
                    module_ref = importlib.import_module(
                        module_name_with_source_declarative_manifest
                    )
                except ModuleNotFoundError:
                    raise ValueError(f"Could not load module `{module_name_full}`.") from e
            else:
                raise ValueError(f"Could not load module `{module_name_full}`.") from e

        try:
            return getattr(module_ref, class_name)
        except AttributeError as e:
            raise ValueError(
                f"Could not load class `{class_name}` from module `{module_name_full}`.",
            ) from e

    @staticmethod
    def _derive_component_type_from_type_hints(field_type: Any) -> Optional[str]:
        interface = field_type
        while True:
            origin = get_origin(interface)
            if origin:
                # Unnest types until we reach the raw type
                # List[T] -> T
                # Optional[List[T]] -> T
                args = get_args(interface)
                interface = args[0]
            else:
                break
        if isinstance(interface, type) and not ModelToComponentFactory.is_builtin_type(interface):
            return interface.__name__
        return None

    @staticmethod
    def is_builtin_type(cls: Optional[Type[Any]]) -> bool:
        if not cls:
            return False
        return cls.__module__ == "builtins"

    @staticmethod
    def _extract_missing_parameters(error: TypeError) -> List[str]:
        parameter_search = re.search(r"keyword-only.*:\s(.*)", str(error))
        if parameter_search:
            return re.findall(r"\'(.+?)\'", parameter_search.group(1))
        else:
            return []

    def _create_nested_component(
        self, model: Any, model_field: str, model_value: Any, config: Config, **kwargs: Any
    ) -> Any:
        type_name = model_value.get("type", None)
        if not type_name:
            # If no type is specified, we can assume this is a dictionary object which can be returned instead of a subcomponent
            return model_value

        model_type = self.TYPE_NAME_TO_MODEL.get(type_name, None)
        if model_type:
            parsed_model = model_type.parse_obj(model_value)
            try:
                # To improve usability of the language, certain fields are shared between components. This can come in the form of
                # a parent component passing some of its fields to a child component or the parent extracting fields from other child
                # components and passing it to others. One example is the DefaultPaginator referencing the HttpRequester url_base
                # while constructing a SimpleRetriever. However, custom components don't support this behavior because they are created
                # generically in create_custom_component(). This block allows developers to specify extra arguments in $parameters that
                # are needed by a component and could not be shared.
                model_constructor = self.PYDANTIC_MODEL_TO_CONSTRUCTOR.get(parsed_model.__class__)
                constructor_kwargs = inspect.getfullargspec(model_constructor).kwonlyargs
                model_parameters = model_value.get("$parameters", {})
                matching_parameters = {
                    kwarg: model_parameters[kwarg]
                    for kwarg in constructor_kwargs
                    if kwarg in model_parameters
                }
                matching_kwargs = {
                    kwarg: kwargs[kwarg] for kwarg in constructor_kwargs if kwarg in kwargs
                }
                return self._create_component_from_model(
                    model=parsed_model, config=config, **(matching_parameters | matching_kwargs)
                )
            except TypeError as error:
                missing_parameters = self._extract_missing_parameters(error)
                if missing_parameters:
                    raise ValueError(
                        f"Error creating component '{type_name}' with parent custom component {model.class_name}: Please provide "
                        + ", ".join(
                            (
                                f"{type_name}.$parameters.{parameter}"
                                for parameter in missing_parameters
                            )
                        )
                    )
                raise TypeError(
                    f"Error creating component '{type_name}' with parent custom component {model.class_name}: {error}"
                )
        else:
            raise ValueError(
                f"Error creating custom component {model.class_name}. Subcomponent creation has not been implemented for '{type_name}'"
            )

    @staticmethod
    def _is_component(model_value: Any) -> bool:
        return isinstance(model_value, dict) and model_value.get("type") is not None

    def create_default_stream(
        self, model: DeclarativeStreamModel, config: Config, is_parent: bool = False, **kwargs: Any
    ) -> AbstractStream:
        primary_key = model.primary_key.__root__ if model.primary_key else None
        self._validate_sync_token_stream(model)
        self._migrate_state(model, config)
        self._warn_on_ineffective_incremental_dependency(model)

        partition_router = self._build_stream_slicer_from_partition_router(
            model.retriever,
            config,
            stream_name=model.name,
            **kwargs,
        )
        concurrent_cursor = self._build_concurrent_cursor(model, partition_router, config)
        request_options_provider: Optional[RequestOptionsProvider]
        if model.incremental_sync and isinstance(model.incremental_sync, DatetimeBasedCursorModel):
            cursor_model: DatetimeBasedCursorModel = model.incremental_sync

            end_time_option = (
                self._create_component_from_model(
                    cursor_model.end_time_option, config, parameters=cursor_model.parameters or {}
                )
                if cursor_model.end_time_option
                else None
            )
            start_time_option = (
                self._create_component_from_model(
                    cursor_model.start_time_option, config, parameters=cursor_model.parameters or {}
                )
                if cursor_model.start_time_option
                else None
            )

            datetime_request_options_provider = DatetimeBasedRequestOptionsProvider(
                start_time_option=start_time_option,
                end_time_option=end_time_option,
                partition_field_start=cursor_model.partition_field_start,
                partition_field_end=cursor_model.partition_field_end,
                config=config,
                parameters=model.parameters or {},
            )
            request_options_provider = (
                datetime_request_options_provider
                if not isinstance(concurrent_cursor, ConcurrentPerPartitionCursor)
                else PerPartitionRequestOptionsProvider(
                    partition_router, datetime_request_options_provider
                )
            )
        elif isinstance(model.incremental_sync, SyncTokenCursorModel):
            sync_token_cursor_model = model.incremental_sync
            token_option = self._create_component_from_model(
                sync_token_cursor_model.token_option,
                config,
                parameters=sync_token_cursor_model.parameters or {},
            )
            sync_token_request_options_provider = SyncTokenRequestOptionsProvider(
                token_option=token_option,
                config=config,
                parameters=sync_token_cursor_model.parameters or {},
                initial_token=sync_token_cursor_model.initial_token,
            )
            request_options_provider = (
                PerPartitionRequestOptionsProvider(
                    partition_router, sync_token_request_options_provider
                )
                if isinstance(concurrent_cursor, SyncTokenCursor) and concurrent_cursor.partitioned
                else sync_token_request_options_provider
            )
        elif model.incremental_sync and isinstance(
            model.incremental_sync, IncrementingCountCursorModel
        ):
            if isinstance(concurrent_cursor, ConcurrentPerPartitionCursor):
                raise ValueError(
                    "PerPartition does not support per partition states because switching to global state is time based"
                )

            cursor_model: IncrementingCountCursorModel = model.incremental_sync  # type: ignore

            start_time_option = (
                self._create_component_from_model(
                    cursor_model.start_value_option,  # type: ignore # mypy still thinks cursor_model of type DatetimeBasedCursor
                    config,
                    parameters=cursor_model.parameters or {},
                )
                if cursor_model.start_value_option  # type: ignore # mypy still thinks cursor_model of type DatetimeBasedCursor
                else None
            )

            # The concurrent engine defaults the start/end fields on the slice to "start" and "end", but
            # the default DatetimeBasedRequestOptionsProvider() sets them to start_time/end_time
            partition_field_start = "start"

            request_options_provider = DatetimeBasedRequestOptionsProvider(
                start_time_option=start_time_option,
                partition_field_start=partition_field_start,
                config=config,
                parameters=model.parameters or {},
            )
        else:
            request_options_provider = None

        transformations = []
        if model.transformations:
            for transformation_model in model.transformations:
                transformations.append(
                    self._create_component_from_model(model=transformation_model, config=config)
                )
        file_uploader = None
        if model.file_uploader:
            file_uploader = self._create_component_from_model(
                model=model.file_uploader, config=config
            )

        stream_slicer: ConcurrentStreamSlicer = (
            partition_router
            if isinstance(concurrent_cursor, FinalStateCursor)
            else concurrent_cursor
        )

        retriever = self._create_component_from_model(
            model=model.retriever,
            config=config,
            name=model.name,
            primary_key=primary_key,
            request_options_provider=request_options_provider,
            stream_slicer=stream_slicer,
            partition_router=partition_router,
            has_stop_condition_cursor=self._is_stop_condition_on_cursor(model),
            is_client_side_incremental_sync=self._is_client_side_filtering_enabled(model),
            cursor=concurrent_cursor,
            transformations=transformations,
            file_uploader=file_uploader,
            incremental_sync=model.incremental_sync,
        )
        if isinstance(retriever, AsyncRetriever):
            stream_slicer = retriever.stream_slicer

        schema_loader: SchemaLoader
        if model.schema_loader and isinstance(model.schema_loader, list):
            nested_schema_loaders = [
                self._create_component_from_model(model=nested_schema_loader, config=config)
                for nested_schema_loader in model.schema_loader
            ]
            schema_loader = CompositeSchemaLoader(
                schema_loaders=nested_schema_loaders, parameters={}
            )
        elif model.schema_loader:
            schema_loader = self._create_component_from_model(
                model=model.schema_loader,  # type: ignore # If defined, schema_loader is guaranteed not to be a list and will be one of the existing base models
                config=config,
            )
        else:
            options = model.parameters or {}
            if "name" not in options:
                options["name"] = model.name
            schema_loader = DefaultSchemaLoader(config=config, parameters=options)
        schema_loader = CachingSchemaLoaderDecorator(schema_loader)

        stream_name = model.name or ""
        return DefaultStream(
            partition_generator=StreamSlicerPartitionGenerator(
                DeclarativePartitionFactory(
                    stream_name,
                    schema_loader,
                    retriever,
                    self._message_repository,
                ),
                stream_slicer,
                slice_limit=self._limit_slices_fetched,
            ),
            name=stream_name,
            json_schema=schema_loader.get_json_schema,
            primary_key=get_primary_key_from_stream(primary_key),
            cursor_field=(
                concurrent_cursor.cursor_field
                if hasattr(concurrent_cursor, "cursor_field")
                else None
            ),
            logger=logging.getLogger(f"airbyte.{stream_name}"),
            cursor=concurrent_cursor,
            supports_file_transfer=hasattr(model, "file_uploader") and bool(model.file_uploader),
            source_defined_incremental=isinstance(model.incremental_sync, SyncTokenCursorModel),
        )

    @staticmethod
    def _flatten_partition_router_models(router_model: Any) -> list[Any]:
        if router_model is None:
            return []
        if isinstance(router_model, list):
            return [
                nested_router
                for router in router_model
                for nested_router in ModelToComponentFactory._flatten_partition_router_models(
                    router
                )
            ]
        if isinstance(router_model, UnionPartitionRouterModel):
            return [
                router_model,
                *ModelToComponentFactory._flatten_partition_router_models(
                    getattr(router_model, "partition_routers", None)
                ),
            ]
        if isinstance(router_model, GroupingPartitionRouterModel):
            return [
                router_model,
                *ModelToComponentFactory._flatten_partition_router_models(
                    getattr(router_model, "underlying_partition_router", None)
                ),
            ]
        return [router_model]

    @staticmethod
    def _validate_sync_token_stream(model: DeclarativeStreamModel) -> None:
        cursor_model = model.incremental_sync
        stream_name = model.name or ""
        retriever_model = model.retriever
        router_model = getattr(retriever_model, "partition_router", None)
        routers = ModelToComponentFactory._flatten_partition_router_models(router_model)
        for router in routers:
            if isinstance(router, SubstreamPartitionRouterModel):
                for parent in router.parent_stream_configs:
                    parent_sync = getattr(parent.stream, "incremental_sync", None)
                    if isinstance(parent.stream, StateDelegatingStreamModel):
                        parent_sync = parent.stream.incremental_stream.incremental_sync
                    if parent.incremental_dependency and isinstance(
                        parent_sync, SyncTokenCursorModel
                    ):
                        raise ValueError(
                            f"Stream {stream_name}: a SyncTokenCursor parent cannot be used with "
                            "`incremental_dependency`."
                        )
        if not isinstance(cursor_model, SyncTokenCursorModel):
            return
        datetime_only_keys = {
            "start_datetime",
            "end_datetime",
            "step",
            "cursor_granularity",
            "datetime_format",
            "cursor_datetime_formats",
            "start_time_option",
            "end_time_option",
            "lookback_window",
            "partition_field_start",
            "partition_field_end",
            "is_data_feed",
            "is_client_side_incremental",
            "is_compare_strictly",
            "global_substream_cursor",
            "clamping",
        }
        unsupported = sorted(
            datetime_only_keys.intersection(cursor_model.__dict__).difference(
                cursor_model.parameters or {}
            )
        )
        if unsupported:
            raise ValueError(
                f"Stream {stream_name}: SyncTokenCursor does not support datetime-only setting(s): "
                f"{', '.join(unsupported)}."
            )
        if isinstance(model.retriever, AsyncRetrieverModel):
            raise ValueError(
                f"Stream {stream_name}: SyncTokenCursor is not supported with AsyncRetriever; "
                "use SimpleRetriever so response pages can be observed."
            )
        if isinstance(retriever_model, CustomRetrieverModel):
            LOGGER.warning(
                "Stream %s: CustomRetriever does not expose response pages to SyncTokenCursor; "
                "no sync token will be captured.",
                stream_name,
            )

        for router in routers:
            if isinstance(router, GroupingPartitionRouterModel):
                raise ValueError(
                    f"Stream {stream_name}: SyncTokenCursor does not support GroupingPartitionRouter; "
                    "use an ungrouped partition router."
                )
            if isinstance(router, ListPartitionRouterModel) and router.cursor_field == "token":
                raise ValueError(
                    f"Stream {stream_name}: partition router field 'token' conflicts with SyncTokenCursor."
                )
            if isinstance(router, SubstreamPartitionRouterModel):
                for parent in router.parent_stream_configs:
                    if parent.partition_field == "token":
                        raise ValueError(
                            f"Stream {stream_name}: parent partition field 'token' conflicts with SyncTokenCursor."
                        )
                    if parent.lazy_read_pointer:
                        raise ValueError(
                            f"Stream {stream_name}: SyncTokenCursor is not supported with parent "
                            "`lazy_read_pointer`; remove the lazy pointer."
                        )
                    if parent.incremental_dependency:
                        raise ValueError(
                            f"Stream {stream_name}: SyncTokenCursor is not supported with "
                            "`incremental_dependency` on a SubstreamPartitionRouter."
                        )
        pagination_reset = getattr(retriever_model, "pagination_reset", None)
        if pagination_reset and pagination_reset.limits:
            raise ValueError(
                f"Stream {stream_name}: pagination reset `limits` are not supported with SyncTokenCursor."
            )
        requester_model = getattr(retriever_model, "requester", None)
        query_properties = [getattr(requester_model, "query_properties", None)]
        request_parameters = getattr(requester_model, "request_parameters", None)
        if isinstance(request_parameters, Mapping):
            query_properties.extend(
                value
                for value in request_parameters.values()
                if isinstance(value, QueryPropertiesModel)
                or (isinstance(value, Mapping) and value.get("type") == "QueryProperties")
            )
        for properties in query_properties:
            property_chunking = (
                properties.get("property_chunking")
                if isinstance(properties, Mapping)
                else getattr(properties, "property_chunking", None)
            )
            if property_chunking:
                raise ValueError(
                    f"Stream {stream_name}: query property chunking is not supported with "
                    "SyncTokenCursor."
                )

    def _warn_on_ineffective_incremental_dependency(self, model: DeclarativeStreamModel) -> None:
        """
        `incremental_dependency: true` only takes effect when the substream defines its own
        `incremental_sync`: the parent cursor is persisted under the `parent_state` key of the
        substream's state, which is only emitted by incremental substreams. On a stream without
        `incremental_sync`, the setting is silently ignored and all parent records are re-read on
        every sync, so we warn about the misconfiguration instead.
        """
        if model.incremental_sync:
            return

        partition_router = getattr(model.retriever, "partition_router", None)
        if not partition_router:
            return

        routers = partition_router if isinstance(partition_router, list) else [partition_router]
        for router in routers:
            if isinstance(router, GroupingPartitionRouterModel):
                router = router.underlying_partition_router
            if isinstance(router, SubstreamPartitionRouterModel) and any(
                parent_stream_config.incremental_dependency
                for parent_stream_config in router.parent_stream_configs
            ):
                LOGGER.warning(
                    f"Stream `{model.name}` has `incremental_dependency: true` in its parent stream configuration but does not define `incremental_sync`. "
                    "The parent stream's cursor is only persisted in the state of an incremental substream, so this setting has no effect and all parent records will be re-read on every sync. "
                    "Define `incremental_sync` on this stream or remove `incremental_dependency`."
                )
                return

    def _migrate_state(self, model: DeclarativeStreamModel, config: Config) -> None:
        stream_name = model.name or ""
        stream_state = self._connector_state_manager.get_stream_state(
            stream_name=stream_name, namespace=None
        )
        if model.state_migrations:
            state_transformations = [
                self._create_component_from_model(state_migration, config, declarative_stream=model)
                for state_migration in model.state_migrations
            ]
        else:
            state_transformations = []
        stream_state = self.apply_stream_state_migrations(state_transformations, stream_state)
        self._connector_state_manager.update_state_for_stream(
            stream_name=stream_name, namespace=None, value=stream_state
        )

    def _is_stop_condition_on_cursor(self, model: DeclarativeStreamModel) -> bool:
        return bool(
            model.incremental_sync
            and hasattr(model.incremental_sync, "is_data_feed")
            and model.incremental_sync.is_data_feed
        )

    def _is_client_side_filtering_enabled(self, model: DeclarativeStreamModel) -> bool:
        return bool(
            model.incremental_sync
            and hasattr(model.incremental_sync, "is_client_side_incremental")
            and model.incremental_sync.is_client_side_incremental
        )

    def _build_stream_slicer_from_partition_router(
        self,
        model: Union[
            AsyncRetrieverModel,
            CustomRetrieverModel,
            SimpleRetrieverModel,
        ],
        config: Config,
        stream_name: Optional[str] = None,
        **kwargs: Any,
    ) -> PartitionRouter:
        if (
            hasattr(model, "partition_router")
            and isinstance(model, (SimpleRetrieverModel, AsyncRetrieverModel, CustomRetrieverModel))
            and model.partition_router
        ):
            stream_slicer_model = model.partition_router
            if isinstance(stream_slicer_model, list):
                return CartesianProductStreamSlicer(
                    [
                        self._create_component_from_model(
                            model=slicer, config=config, stream_name=stream_name or ""
                        )
                        for slicer in stream_slicer_model
                    ],
                    parameters={},
                )
            elif isinstance(stream_slicer_model, dict):
                # partition router comes from CustomRetrieverModel therefore has not been parsed as a model
                params = stream_slicer_model.get("$parameters")
                if not isinstance(params, dict):
                    params = {}
                    stream_slicer_model["$parameters"] = params

                if stream_name is not None:
                    params["stream_name"] = stream_name

                return self._create_nested_component(  # type: ignore[no-any-return] # There is no guarantee that this will return a stream slicer. If not, we expect an AttributeError during the call to `stream_slices`
                    model,
                    "partition_router",
                    stream_slicer_model,
                    config,
                    **kwargs,
                )
            else:
                return self._create_component_from_model(  # type: ignore[no-any-return] # Will be created PartitionRouter as stream_slicer_model is model.partition_router
                    model=stream_slicer_model, config=config, stream_name=stream_name or ""
                )
        return SinglePartitionRouter(parameters={})

    def _build_concurrent_cursor(
        self,
        model: DeclarativeStreamModel,
        stream_slicer: Optional[PartitionRouter],
        config: Config,
    ) -> Cursor:
        stream_name = model.name or ""
        stream_state = self._connector_state_manager.get_stream_state(stream_name, None)

        if isinstance(model.incremental_sync, SyncTokenCursorModel):
            return self.create_sync_token_cursor(
                model.incremental_sync,
                config=config,
                stream_name=stream_name,
                stream_state=stream_state,
                partition_router=stream_slicer or SinglePartitionRouter(parameters={}),
                retriever_model=model.retriever,
            )

        if (
            model.incremental_sync
            and stream_slicer
            and not isinstance(stream_slicer, SinglePartitionRouter)
        ):
            if isinstance(model.incremental_sync, IncrementingCountCursorModel):
                # We don't currently support usage of partition routing and IncrementingCountCursor at the
                # same time because we didn't solve for design questions like what the lookback window would
                # be as well as global cursor fall backs. We have not seen customers that have needed both
                # at the same time yet and are currently punting on this until we need to solve it.
                raise ValueError(
                    f"The low-code framework does not currently support usage of a PartitionRouter and an IncrementingCountCursor at the same time. Please specify only one of these options for stream {stream_name}."
                )
            return self.create_concurrent_cursor_from_perpartition_cursor(  # type: ignore # This is a known issue that we are creating and returning a ConcurrentCursor which does not technically implement the (low-code) StreamSlicer. However, (low-code) StreamSlicer and ConcurrentCursor both implement StreamSlicer.stream_slices() which is the primary method needed for checkpointing
                state_manager=self._connector_state_manager,
                model_type=DatetimeBasedCursorModel,
                component_definition=model.incremental_sync.__dict__,
                stream_name=stream_name,
                stream_state=stream_state,
                stream_namespace=None,
                config=config or {},
                partition_router=stream_slicer,
                attempt_to_create_cursor_if_not_provided=True,  # FIXME can we remove that now?
            )
        elif model.incremental_sync:
            if type(model.incremental_sync) == IncrementingCountCursorModel:
                return self.create_concurrent_cursor_from_incrementing_count_cursor(  # type: ignore # This is a known issue that we are creating and returning a ConcurrentCursor which does not technically implement the (low-code) StreamSlicer. However, (low-code) StreamSlicer and ConcurrentCursor both implement StreamSlicer.stream_slices() which is the primary method needed for checkpointing
                    model_type=IncrementingCountCursorModel,
                    component_definition=model.incremental_sync.__dict__,
                    stream_name=stream_name,
                    stream_namespace=None,
                    stream_state=stream_state,
                    config=config or {},
                )
            elif type(model.incremental_sync) == DatetimeBasedCursorModel:
                return self.create_concurrent_cursor_from_datetime_based_cursor(  # type: ignore # This is a known issue that we are creating and returning a ConcurrentCursor which does not technically implement the (low-code) StreamSlicer. However, (low-code) StreamSlicer and ConcurrentCursor both implement StreamSlicer.stream_slices() which is the primary method needed for checkpointing
                    model_type=type(model.incremental_sync),
                    component_definition=model.incremental_sync.__dict__,
                    stream_name=stream_name,
                    stream_namespace=None,
                    stream_state=stream_state,
                    config=config or {},
                    attempt_to_create_cursor_if_not_provided=True,
                )
            else:
                raise ValueError(
                    f"Incremental sync of type {type(model.incremental_sync)} is not supported"
                )
        return FinalStateCursor(stream_name, None, self._message_repository)

    def create_sync_token_cursor(
        self,
        model: SyncTokenCursorModel,
        *,
        config: Config,
        stream_name: str,
        stream_state: Optional[Mapping[str, Any]],
        partition_router: PartitionRouter,
        retriever_model: Any,
    ) -> SyncTokenCursor:
        decoder_model = getattr(retriever_model, "decoder", None)
        decoder = (
            self._create_component_from_model(model=decoder_model, config=config)
            if isinstance(decoder_model, BaseModel)
            else JsonDecoder(parameters={})
        )
        if self._decoder_streams_in_production(decoder):
            raise AirbyteTracedException(
                message=f"Stream {stream_name}: SyncTokenCursor is not supported with a streaming decoder.",
                internal_message=(
                    f"Stream {stream_name} uses {type(decoder).__name__}, which streams the response "
                    f"and can only read it once. SyncTokenCursor reads the token from the response "
                    f"after the record selector has consumed it. Use a non-streaming decoder such "
                    f"as JsonDecoder or XmlDecoder."
                ),
                failure_type=FailureType.config_error,
            )
        return SyncTokenCursor(
            stream_name=stream_name,
            stream_namespace=None,
            stream_state=stream_state,
            message_repository=self._message_repository,
            connector_state_manager=self._connector_state_manager,
            partition_router=partition_router,
            token_path=model.token_path,
            decoder=decoder,
            config=config or {},
            parameters=model.parameters or {},
            completion_condition=model.completion_condition,
            cursor_field=(
                InterpolatedString.create(
                    model.cursor_field, parameters=model.parameters or {}
                ).eval(config=config)
                if model.cursor_field
                else None
            ),
        )

    def create_default_error_handler(
        self, model: DefaultErrorHandlerModel, config: Config, **kwargs: Any
    ) -> DefaultErrorHandler:
        backoff_strategies = []
        if model.backoff_strategies:
            for backoff_strategy_model in model.backoff_strategies:
                backoff_strategies.append(
                    self._create_component_from_model(model=backoff_strategy_model, config=config)
                )

        response_filters = []
        if model.response_filters:
            for response_filter_model in model.response_filters:
                response_filters.append(
                    self._create_component_from_model(model=response_filter_model, config=config)
                )
        response_filters.append(
            HttpResponseFilter(config=config, parameters=model.parameters or {})
        )

        return DefaultErrorHandler(
            backoff_strategies=backoff_strategies,
            max_retries=model.max_retries,
            response_filters=response_filters,
            config=config,
            parameters=model.parameters or {},
        )

    def create_default_paginator(
        self,
        model: DefaultPaginatorModel,
        config: Config,
        *,
        url_base: str,
        extractor_model: Optional[
            Union[CustomRecordExtractorModel, DpathExtractorModel, CombinedExtractorModel]
        ] = None,
        decoder: Optional[Decoder] = None,
        cursor_used_for_stop_condition: Optional[Cursor] = None,
    ) -> Union[DefaultPaginator, PaginatorTestReadDecorator]:
        if decoder:
            if self._is_supported_decoder_for_pagination(decoder):
                decoder_to_use = PaginationDecoderDecorator(decoder=decoder)
            else:
                raise ValueError(self._UNSUPPORTED_DECODER_ERROR.format(decoder_type=type(decoder)))
        else:
            decoder_to_use = PaginationDecoderDecorator(decoder=JsonDecoder(parameters={}))
        page_size_option = (
            self._create_component_from_model(model=model.page_size_option, config=config)
            if model.page_size_option
            else None
        )
        page_token_option = (
            self._create_component_from_model(model=model.page_token_option, config=config)
            if model.page_token_option
            else None
        )
        pagination_strategy = self._create_component_from_model(
            model=model.pagination_strategy,
            config=config,
            decoder=decoder_to_use,
            extractor_model=extractor_model,
        )
        if cursor_used_for_stop_condition:
            pagination_strategy = StopConditionPaginationStrategyDecorator(
                pagination_strategy, CursorStopCondition(cursor_used_for_stop_condition)
            )
        paginator = DefaultPaginator(
            decoder=decoder_to_use,
            page_size_option=page_size_option,
            page_token_option=page_token_option,
            pagination_strategy=pagination_strategy,
            url_base=url_base,
            config=config,
            parameters=model.parameters or {},
        )
        if self._limit_pages_fetched_per_slice:
            return PaginatorTestReadDecorator(paginator, self._limit_pages_fetched_per_slice)
        return paginator

    @staticmethod
    def _is_decoder_downgraded_by_connector_builder(decoder: Decoder) -> bool:
        """Is this the buffered stand-in the Connector Builder builds for a streaming decoder?

        `create_csv_decoder`, `create_jsonl_decoder`, `create_json_items_decoder` and
        `create_gzip_decoder` build a `CompositeRawDecoder` with `stream_response=False` when
        `_emit_connector_builder_messages` is set, so a Builder test read can be replayed. Those
        four instances are the only ones that stream in production while reporting
        `is_stream_response() == False` in the Builder.

        The match is on the exact class and on the parser, not on `isinstance`: a `CustomDecoder`
        subclassing `CompositeRawDecoder` with `stream_response=False`, or a buffered
        `CompositeRawDecoder` built around a `JsonParser`, reads the body from `response.content`
        in production too and must not be rejected.
        """
        return type(decoder) is CompositeRawDecoder and isinstance(
            decoder.parser, (CsvParser, JsonLineParser, JsonItemsParser, GzipParser)
        )

    def _decoder_streams_in_production(self, decoder: Decoder) -> bool:
        """Can this decoder read a response body only once in production?

        True for decoders that stream (`is_stream_response()`), and, in the Connector Builder, for
        the buffered stand-ins it builds for them (`_is_decoder_downgraded_by_connector_builder`).
        """
        inner_decoder = (
            decoder.decoder if isinstance(decoder, PaginationDecoderDecorator) else decoder
        )
        return inner_decoder.is_stream_response() or (
            self._emit_connector_builder_messages
            and self._is_decoder_downgraded_by_connector_builder(inner_decoder)
        )

    def _reject_combined_extractor_over_streaming_decoder(self, decoder: Optional[Decoder]) -> None:
        """Refuse to build a `CombinedExtractor` whose response body can only be read once.

        Every sub-extractor is handed the same `requests.Response`. A streaming decoder consumes
        and closes `response.raw`, so every sub-extractor after the first reads a closed
        `urllib3.HTTPResponse`, which returns an empty body instead of raising: `union` emits only
        the first sub-extractor's records and `first_match` emits nothing when the first path
        misses. Rejecting the manifest is the only way to make that loud.

        The Connector Builder downgrades those same decoders to `stream_response=False` so a test
        read can be replayed, which would let a manifest look correct in the Builder and lose
        records once published. The downgraded decoders are therefore rejected in the Builder too.
        """
        if decoder is None or not self._decoder_streams_in_production(decoder):
            return
        inner_decoder = (
            decoder.decoder if isinstance(decoder, PaginationDecoderDecorator) else decoder
        )
        raise AirbyteTracedException(
            message="CombinedExtractor is not supported with a streaming decoder.",
            internal_message=(
                f"CombinedExtractor was configured with {type(inner_decoder).__name__}, which "
                f"streams the response and can only be read once. Sub-extractors after the first "
                f"would read a closed response and silently return no records. The streaming "
                f"decoders are CsvDecoder, JsonlDecoder, JsonItemsDecoder, GzipDecoder and "
                f"IterableDecoder; use JsonDecoder, XmlDecoder or ZipfileDecoder, or declare a "
                f"single extractor."
            ),
            failure_type=FailureType.config_error,
        )

    def create_combined_extractor(
        self,
        model: CombinedExtractorModel,
        config: Config,
        decoder: Optional[Decoder] = None,
        **kwargs: Any,
    ) -> CombinedExtractor:
        self._reject_combined_extractor_over_streaming_decoder(decoder)
        extractors = [
            self._create_component_from_model(model=sub_extractor, config=config, decoder=decoder)
            for sub_extractor in model.extractors
        ]
        return CombinedExtractor(
            extractors=extractors,
            mode=CombineMode(model.mode.value) if model.mode else CombineMode.union,
            skip_empty_records=bool(model.skip_empty_records),
            parameters=model.parameters or {},
        )

    def create_dpath_extractor(
        self,
        model: DpathExtractorModel,
        config: Config,
        decoder: Optional[Decoder] = None,
        **kwargs: Any,
    ) -> DpathExtractor:
        if decoder:
            decoder_to_use = decoder
        else:
            decoder_to_use = JsonDecoder(parameters={})
        model_field_path: List[Union[InterpolatedString, str]] = [x for x in model.field_path]

        record_expander = None
        if model.record_expander:
            record_expander = self._create_component_from_model(
                model=model.record_expander,
                config=config,
            )

        return DpathExtractor(
            decoder=decoder_to_use,
            field_path=model_field_path,
            config=config,
            parameters=model.parameters or {},
            record_expander=record_expander,
        )

    def create_record_expander(
        self,
        model: RecordExpanderModel,
        config: Config,
        **kwargs: Any,
    ) -> RecordExpander:
        truncated_list_retriever = None
        suppress_incomplete_fetch_warning = False
        if model.truncated_list_retriever:
            retriever_model = model.truncated_list_retriever
            name = "record_expander_truncated_list"
            # `CustomRetriever` allows extra fields, so read from the dumped model to cover both types.
            retriever_fields = retriever_model.dict()
            for unsupported_option in ("partition_router", "pagination_reset"):
                if retriever_fields.get(unsupported_option):
                    raise ValueError(
                        f"`{unsupported_option}` is not supported on `truncated_list_retriever`."
                    )
            log_formatter = lambda response: format_http_message(
                response,
                f"Record expander '{name}' request",
                "Request performed in order to fetch the complete nested list of a truncated record.",
                name,
                is_auxiliary=True,
            )
            # `name`/`primary_key`/`transformations` are also what a `CustomRetriever` forwards to its
            # nested `requester`/`record_selector`, so they are passed for both retriever types.
            truncated_list_retriever = self._create_component_from_model(
                model=retriever_model,
                config=config,
                name=name,
                primary_key=None,
                transformations=[],
                log_formatter=log_formatter,
            )
            # Only a capped paginator makes a shortfall expected; `NoPagination` and retrievers
            # without a paginator are never capped.
            suppress_incomplete_fetch_warning = isinstance(
                truncated_list_retriever, SimpleRetriever
            ) and isinstance(truncated_list_retriever.paginator, PaginatorTestReadDecorator)
        return RecordExpander(
            expand_records_from_field=model.expand_records_from_field,
            config=config,
            parameters=model.parameters or {},
            remain_original_record=model.remain_original_record or False,
            parent_fields=[
                self._create_component_from_model(model=parent_field, config=config)
                for parent_field in model.parent_fields
            ]
            if model.parent_fields
            else None,
            merge_parent=model.merge_parent or False,
            on_no_records=OnNoRecords(model.on_no_records.value)
            if model.on_no_records
            else OnNoRecords.skip,
            truncation_indicator_path=model.truncation_indicator_path,
            truncated_list_retriever=truncated_list_retriever,
            message_repository=self._message_repository,
            suppress_incomplete_fetch_warning=suppress_incomplete_fetch_warning,
        )

    @staticmethod
    def create_parent_field_path(
        model: ParentFieldPathModel,
        config: Config,
        **kwargs: Any,
    ) -> ParentFieldPath:
        return ParentFieldPath(
            parent_path=model.parent_path,
            record_path=model.record_path,
            config=config,
            parameters=model.parameters or {},
        )

    @staticmethod
    def create_response_to_file_extractor(
        model: ResponseToFileExtractorModel,
        **kwargs: Any,
    ) -> ResponseToFileExtractor:
        return ResponseToFileExtractor(
            parameters=model.parameters or {},
            preserve_na_values=model.preserve_na_values or False,
        )

    @staticmethod
    def create_exponential_backoff_strategy(
        model: ExponentialBackoffStrategyModel, config: Config
    ) -> ExponentialBackoffStrategy:
        ModelToComponentFactory._validate_jitter_range(model.jitter_range_in_seconds)
        return ExponentialBackoffStrategy(
            factor=model.factor or 5,
            jitter_range_in_seconds=model.jitter_range_in_seconds,
            parameters=model.parameters or {},
            config=config,
        )

    @staticmethod
    def create_group_by_key(model: GroupByKeyMergeStrategyModel, config: Config) -> GroupByKey:
        return GroupByKey(model.key, config=config, parameters=model.parameters or {})

    def create_http_requester(
        self,
        model: HttpRequesterModel,
        config: Config,
        decoder: Decoder = JsonDecoder(parameters={}),
        query_properties_key: Optional[str] = None,
        use_cache: Optional[bool] = None,
        *,
        name: str,
    ) -> HttpRequester:
        authenticator = (
            self._create_component_from_model(
                model=model.authenticator,
                config=config,
                url_base=model.url or model.url_base,
                name=name,
                decoder=decoder,
            )
            if model.authenticator
            else None
        )
        error_handler = (
            self._create_component_from_model(model=model.error_handler, config=config)
            if model.error_handler
            else DefaultErrorHandler(
                backoff_strategies=[],
                response_filters=[],
                config=config,
                parameters=model.parameters or {},
            )
        )

        api_budget = self._api_budget

        request_options_provider = InterpolatedRequestOptionsProvider(
            request_body=model.request_body,
            request_body_data=model.request_body_data,
            request_body_json=model.request_body_json,
            request_headers=model.request_headers,
            request_parameters=model.request_parameters,  # type: ignore  # QueryProperties have been removed in `create_simple_retriever`
            query_properties_key=query_properties_key,
            config=config,
            parameters=model.parameters or {},
        )

        assert model.use_cache is not None  # for mypy
        assert model.http_method is not None  # for mypy

        should_use_cache = (model.use_cache or bool(use_cache)) and not self._disable_cache

        return HttpRequester(
            name=name,
            url=model.url,
            url_base=model.url_base,
            path=model.path,
            authenticator=authenticator,
            error_handler=error_handler,
            api_budget=api_budget,
            http_method=HttpMethod[model.http_method.value],
            request_options_provider=request_options_provider,
            config=config,
            disable_retries=self._disable_retries,
            parameters=model.parameters or {},
            message_repository=self._message_repository,
            use_cache=should_use_cache,
            connect_timeout_in_seconds=model.connect_timeout_in_seconds,
            read_timeout_in_seconds=model.read_timeout_in_seconds,
            use_tcp_keepalive=model.use_tcp_keepalive or False,
            request_deadline=self._builder_request_deadline,
            decoder=decoder,
            stream_response=decoder.is_stream_response() if decoder else False,
            restrict_redirects_to_same_origin=self._emit_connector_builder_messages,
        )

    @staticmethod
    def create_http_response_filter(
        model: HttpResponseFilterModel, config: Config, **kwargs: Any
    ) -> HttpResponseFilter:
        if model.action:
            action = ResponseAction(model.action.value)
        else:
            action = None

        failure_type = FailureType(model.failure_type.value) if model.failure_type else None

        http_codes = (
            set(model.http_codes) if model.http_codes else set()
        )  # JSON schema notation has no set data type. The schema enforces an array of unique elements

        return HttpResponseFilter(
            action=action,
            failure_type=failure_type,
            error_message=model.error_message or "",
            error_message_contains=model.error_message_contains or "",
            http_codes=http_codes,
            predicate=model.predicate or "",
            config=config,
            parameters=model.parameters or {},
        )

    @staticmethod
    def create_inline_schema_loader(
        model: InlineSchemaLoaderModel, config: Config, **kwargs: Any
    ) -> InlineSchemaLoader:
        return InlineSchemaLoader(schema=model.schema_ or {}, parameters={})

    def create_complex_field_type(
        self, model: ComplexFieldTypeModel, config: Config, **kwargs: Any
    ) -> ComplexFieldType:
        items = (
            self._create_component_from_model(model=model.items, config=config)
            if isinstance(model.items, ComplexFieldTypeModel)
            else model.items
        )

        return ComplexFieldType(field_type=model.field_type, items=items)

    def create_types_map(self, model: TypesMapModel, config: Config, **kwargs: Any) -> TypesMap:
        target_type = (
            self._create_component_from_model(model=model.target_type, config=config)
            if isinstance(model.target_type, ComplexFieldTypeModel)
            else model.target_type
        )

        return TypesMap(
            target_type=target_type,
            current_type=model.current_type,
            condition=model.condition if model.condition is not None else "True",
        )

    def create_schema_type_identifier(
        self, model: SchemaTypeIdentifierModel, config: Config, **kwargs: Any
    ) -> SchemaTypeIdentifier:
        types_mapping = []
        if model.types_mapping:
            types_mapping.extend(
                [
                    self._create_component_from_model(types_map, config=config)
                    for types_map in model.types_mapping
                ]
            )
        model_schema_pointer: List[Union[InterpolatedString, str]] = (
            [x for x in model.schema_pointer] if model.schema_pointer else []
        )
        model_key_pointer: List[Union[InterpolatedString, str]] = [x for x in model.key_pointer]
        model_type_pointer: Optional[List[Union[InterpolatedString, str]]] = (
            [x for x in model.type_pointer] if model.type_pointer else None
        )

        return SchemaTypeIdentifier(
            schema_pointer=model_schema_pointer,
            key_pointer=model_key_pointer,
            type_pointer=model_type_pointer,
            types_mapping=types_mapping,
            parameters=model.parameters or {},
        )

    def create_dynamic_schema_loader(
        self, model: DynamicSchemaLoaderModel, config: Config, **kwargs: Any
    ) -> DynamicSchemaLoader:
        schema_transformations = []
        if model.schema_transformations:
            for transformation_model in model.schema_transformations:
                schema_transformations.append(
                    self._create_component_from_model(model=transformation_model, config=config)
                )
        name = "dynamic_properties"
        partition_router = self._build_stream_slicer_from_partition_router(model.retriever, config)
        retriever_kwargs: Dict[str, Any] = {}
        if isinstance(model.retriever, AsyncRetrieverModel):
            if model.retriever.partition_router:
                raise ValueError(
                    "DynamicSchemaLoader does not support an AsyncRetriever with a partition_router: only the first record is read, so jobs for other partitions would be orphaned. Remove the partition_router from the schema loader's AsyncRetriever."
                )
            # create_async_retriever requires stream_slicer; passing it to a CustomRetriever would override its own
            retriever_kwargs["stream_slicer"] = partition_router
        retriever = self._create_component_from_model(
            model=model.retriever,
            config=config,
            name=name,
            primary_key=None,
            partition_router=partition_router,
            **retriever_kwargs,
            transformations=[],
            use_cache=True,
            log_formatter=(
                lambda response: format_http_message(
                    response,
                    f"Schema loader '{name}' request",
                    f"Request performed in order to extract schema.",
                    name,
                    is_auxiliary=True,
                )
            ),
        )
        schema_type_identifier = self._create_component_from_model(
            model.schema_type_identifier, config=config, parameters=model.parameters or {}
        )
        schema_filter = (
            self._create_component_from_model(
                model.schema_filter, config=config, parameters=model.parameters or {}
            )
            if model.schema_filter is not None
            else None
        )

        return DynamicSchemaLoader(
            retriever=retriever,
            config=config,
            schema_transformations=schema_transformations,
            schema_filter=schema_filter,
            schema_type_identifier=schema_type_identifier,
            parameters=model.parameters or {},
        )

    @staticmethod
    def create_json_decoder(model: JsonDecoderModel, config: Config, **kwargs: Any) -> Decoder:
        return JsonDecoder(parameters={})

    def create_csv_decoder(self, model: CsvDecoderModel, config: Config, **kwargs: Any) -> Decoder:
        return CompositeRawDecoder(
            parser=ModelToComponentFactory._get_parser(model, config),
            stream_response=False if self._emit_connector_builder_messages else True,
        )

    def create_jsonl_decoder(
        self, model: JsonlDecoderModel, config: Config, **kwargs: Any
    ) -> Decoder:
        return CompositeRawDecoder(
            parser=ModelToComponentFactory._get_parser(model, config),
            stream_response=False if self._emit_connector_builder_messages else True,
        )

    def create_json_items_decoder(
        self, model: JsonItemsDecoderModel, config: Config, **kwargs: Any
    ) -> Decoder:
        return CompositeRawDecoder(
            parser=ModelToComponentFactory._get_parser(model, config),
            stream_response=False if self._emit_connector_builder_messages else True,
        )

    def create_gzip_decoder(
        self, model: GzipDecoderModel, config: Config, **kwargs: Any
    ) -> Decoder:
        _compressed_response_types = {
            "gzip",
            "x-gzip",
            "gzip, deflate",
            "x-gzip, deflate",
            "application/zip",
            "application/gzip",
            "application/x-gzip",
            "application/x-zip-compressed",
        }

        gzip_parser: GzipParser = ModelToComponentFactory._get_parser(model, config)  # type: ignore  # based on the model, we know this will be a GzipParser

        if self._emit_connector_builder_messages:
            return CompositeRawDecoder(gzip_parser, False)

        transport_gzip_parser = GzipParser(inner_parser=gzip_parser)
        return CompositeRawDecoder.by_headers(
            [
                ({"Content-Encoding"}, {"gzip"}, transport_gzip_parser),
                ({"Content-Type"}, _compressed_response_types, gzip_parser),
            ],
            stream_response=True,
            fallback_parser=gzip_parser,
        )

    @staticmethod
    def create_iterable_decoder(
        model: IterableDecoderModel, config: Config, **kwargs: Any
    ) -> IterableDecoder:
        return IterableDecoder(parameters={})

    @staticmethod
    def create_xml_decoder(model: XmlDecoderModel, config: Config, **kwargs: Any) -> XmlDecoder:
        return XmlDecoder(parameters={})

    def create_zipfile_decoder(
        self, model: ZipfileDecoderModel, config: Config, **kwargs: Any
    ) -> ZipfileDecoder:
        return ZipfileDecoder(parser=ModelToComponentFactory._get_parser(model.decoder, config))

    @staticmethod
    def _get_parser(model: BaseModel, config: Config) -> Parser:
        if isinstance(model, JsonDecoderModel):
            # Note that the logic is a bit different from the JsonDecoder as there is some legacy that is maintained to return {} on error cases
            return JsonParser()
        elif isinstance(model, JsonItemsDecoderModel):
            return JsonItemsParser(
                items_path=model.items_path,
                encoding=model.encoding,
            )
        elif isinstance(model, JsonlDecoderModel):
            return JsonLineParser()
        elif isinstance(model, CsvDecoderModel):
            return CsvParser(
                encoding=model.encoding,
                delimiter=model.delimiter,
                set_values_to_none=model.set_values_to_none,
            )
        elif isinstance(model, GzipDecoderModel):
            return GzipParser(
                inner_parser=ModelToComponentFactory._get_parser(model.decoder, config)
            )
        elif isinstance(
            model, (CustomDecoderModel, IterableDecoderModel, XmlDecoderModel, ZipfileDecoderModel)
        ):
            raise ValueError(f"Decoder type {model} does not have parser associated to it")

        raise ValueError(f"Unknown decoder type {model}")

    @staticmethod
    def create_json_file_schema_loader(
        model: JsonFileSchemaLoaderModel, config: Config, **kwargs: Any
    ) -> JsonFileSchemaLoader:
        return JsonFileSchemaLoader(
            file_path=model.file_path or "", config=config, parameters=model.parameters or {}
        )

    def create_jwt_authenticator(
        self, model: JwtAuthenticatorModel, config: Config, **kwargs: Any
    ) -> JwtAuthenticator:
        jwt_headers = model.jwt_headers or JwtHeadersModel(kid=None, typ="JWT", cty=None)
        jwt_payload = model.jwt_payload or JwtPayloadModel(iss=None, sub=None, aud=None)
        request_option = (
            self._create_component_from_model(model.request_option, config)
            if model.request_option
            else None
        )
        return JwtAuthenticator(
            config=config,
            parameters=model.parameters or {},
            algorithm=JwtAlgorithm(model.algorithm.value),
            secret_key=model.secret_key,
            base64_encode_secret_key=model.base64_encode_secret_key,
            token_duration=model.token_duration,
            iat_backdate_seconds=model.iat_backdate_seconds or 0,
            header_prefix=model.header_prefix,
            kid=jwt_headers.kid,
            typ=jwt_headers.typ,
            cty=jwt_headers.cty,
            iss=jwt_payload.iss,
            sub=jwt_payload.sub,
            aud=jwt_payload.aud,
            additional_jwt_headers=model.additional_jwt_headers,
            additional_jwt_payload=model.additional_jwt_payload,
            passphrase=model.passphrase,
            request_option=request_option,
        )

    def create_list_partition_router(
        self, model: ListPartitionRouterModel, config: Config, **kwargs: Any
    ) -> ListPartitionRouter:
        request_option = (
            self._create_component_from_model(model.request_option, config)
            if model.request_option
            else None
        )
        return ListPartitionRouter(
            cursor_field=model.cursor_field,
            request_option=request_option,
            values=model.values,
            config=config,
            parameters=model.parameters or {},
        )

    @staticmethod
    def create_min_max_datetime(
        model: MinMaxDatetimeModel, config: Config, **kwargs: Any
    ) -> MinMaxDatetime:
        return MinMaxDatetime(
            datetime=model.datetime,
            datetime_format=model.datetime_format or "",
            max_datetime=model.max_datetime or "",
            min_datetime=model.min_datetime or "",
            parameters=model.parameters or {},
        )

    @staticmethod
    def create_no_auth(model: NoAuthModel, config: Config, **kwargs: Any) -> NoAuth:
        return NoAuth(parameters=model.parameters or {})

    @staticmethod
    def create_no_pagination(
        model: NoPaginationModel, config: Config, **kwargs: Any
    ) -> NoPagination:
        return NoPagination(parameters={})

    def create_oauth_authenticator(
        self, model: OAuthAuthenticatorModel, config: Config, **kwargs: Any
    ) -> DeclarativeOauth2Authenticator:
        profile_assertion = (
            self._create_component_from_model(model.profile_assertion, config=config)
            if model.profile_assertion
            else None
        )

        refresh_token_error_status_codes, refresh_token_error_key, refresh_token_error_values = (
            self._get_refresh_token_error_information(model)
        )
        if model.refresh_token_updater:
            # ignore type error because fixing it would have a lot of dependencies, revisit later
            return DeclarativeSingleUseRefreshTokenOauth2Authenticator(  # type: ignore
                config,
                InterpolatedString.create(
                    model.token_refresh_endpoint,  # type: ignore
                    parameters=model.parameters or {},
                ).eval(config),
                access_token_name=InterpolatedString.create(
                    model.access_token_name or "access_token", parameters=model.parameters or {}
                ).eval(config),
                refresh_token_name=model.refresh_token_updater.refresh_token_name,
                expires_in_name=InterpolatedString.create(
                    model.expires_in_name or "expires_in", parameters=model.parameters or {}
                ).eval(config),
                client_id_name=InterpolatedString.create(
                    model.client_id_name or "client_id", parameters=model.parameters or {}
                ).eval(config),
                client_id=InterpolatedString.create(
                    model.client_id, parameters=model.parameters or {}
                ).eval(config)
                if model.client_id
                else model.client_id,
                client_secret_name=InterpolatedString.create(
                    model.client_secret_name or "client_secret", parameters=model.parameters or {}
                ).eval(config),
                client_secret=InterpolatedString.create(
                    model.client_secret, parameters=model.parameters or {}
                ).eval(config)
                if model.client_secret
                else model.client_secret,
                access_token_config_path=model.refresh_token_updater.access_token_config_path,
                refresh_token_config_path=model.refresh_token_updater.refresh_token_config_path,
                token_expiry_date_config_path=model.refresh_token_updater.token_expiry_date_config_path,
                grant_type_name=InterpolatedString.create(
                    model.grant_type_name or "grant_type", parameters=model.parameters or {}
                ).eval(config),
                grant_type=InterpolatedString.create(
                    model.grant_type or "refresh_token", parameters=model.parameters or {}
                ).eval(config),
                refresh_request_body=InterpolatedMapping(
                    model.refresh_request_body or {}, parameters=model.parameters or {}
                ).eval(config),
                refresh_request_headers=InterpolatedMapping(
                    model.refresh_request_headers or {}, parameters=model.parameters or {}
                ).eval(config),
                send_refresh_request_as_query_params=bool(
                    model.send_refresh_request_as_query_params
                ),
                scopes=model.scopes,
                token_expiry_date_format=model.token_expiry_date_format,
                token_expiry_is_time_of_expiration=bool(model.token_expiry_date_format),
                message_repository=self._message_repository,
                emit_control_message_to_message_repository=self._emit_connector_builder_messages,
                refresh_token_error_status_codes=refresh_token_error_status_codes,
                refresh_token_error_key=refresh_token_error_key,
                refresh_token_error_values=refresh_token_error_values,
                refresh_token_error_messages=self._get_refresh_token_error_messages(model),
            )
        # ignore type error because fixing it would have a lot of dependencies, revisit later
        return DeclarativeOauth2Authenticator(  # type: ignore
            access_token_name=model.access_token_name or "access_token",
            access_token_value=model.access_token_value,
            client_id_name=model.client_id_name or "client_id",
            client_id=model.client_id,
            client_secret_name=model.client_secret_name or "client_secret",
            client_secret=model.client_secret,
            expires_in_name=model.expires_in_name or "expires_in",
            grant_type_name=model.grant_type_name or "grant_type",
            grant_type=model.grant_type or "refresh_token",
            refresh_request_body=model.refresh_request_body,
            refresh_request_headers=model.refresh_request_headers,
            send_refresh_request_as_query_params=bool(model.send_refresh_request_as_query_params),
            refresh_token_name=model.refresh_token_name or "refresh_token",
            refresh_token=model.refresh_token,
            scopes=model.scopes,
            token_expiry_date=model.token_expiry_date,
            token_expiry_date_format=model.token_expiry_date_format,
            token_expiry_is_time_of_expiration=bool(model.token_expiry_date_format),
            token_refresh_endpoint=model.token_refresh_endpoint,
            config=config,
            parameters=model.parameters or {},
            message_repository=self._message_repository,
            profile_assertion=profile_assertion,
            use_profile_assertion=model.use_profile_assertion,
            refresh_token_error_status_codes=refresh_token_error_status_codes,
            refresh_token_error_key=refresh_token_error_key,
            refresh_token_error_values=refresh_token_error_values,
            refresh_token_error_messages=self._get_refresh_token_error_messages(model),
        )

    @staticmethod
    def _get_refresh_token_error_information(
        model: OAuthAuthenticatorModel,
    ) -> Tuple[Tuple[int, ...], str, Tuple[str, ...]]:
        """
        In a previous version of the CDK, the auth error as config_error was only done if a refresh token updater was
        defined. As a transition, we added those fields on the OAuthAuthenticatorModel. This method ensures that the
        information is defined only once and return the right fields.
        """
        refresh_token_updater = model.refresh_token_updater
        is_defined_on_refresh_token_updated = refresh_token_updater and (
            refresh_token_updater.refresh_token_error_status_codes
            or refresh_token_updater.refresh_token_error_key
            or refresh_token_updater.refresh_token_error_values
        )
        is_defined_on_oauth_authenticator = (
            model.refresh_token_error_status_codes
            or model.refresh_token_error_key
            or model.refresh_token_error_values
        )
        if is_defined_on_refresh_token_updated and is_defined_on_oauth_authenticator:
            raise ValueError(
                "refresh_token_error should either be defined on the OAuthAuthenticatorModel or the RefreshTokenUpdaterModel, not both"
            )

        if is_defined_on_refresh_token_updated:
            not_optional_refresh_token_updater: RefreshTokenUpdaterModel = refresh_token_updater  # type: ignore  # we know from the condition that this is not None
            return (
                tuple(not_optional_refresh_token_updater.refresh_token_error_status_codes)
                if not_optional_refresh_token_updater.refresh_token_error_status_codes
                else (),
                not_optional_refresh_token_updater.refresh_token_error_key or "",
                tuple(not_optional_refresh_token_updater.refresh_token_error_values)
                if not_optional_refresh_token_updater.refresh_token_error_values
                else (),
            )
        elif is_defined_on_oauth_authenticator:
            return (
                tuple(model.refresh_token_error_status_codes)
                if model.refresh_token_error_status_codes
                else (),
                model.refresh_token_error_key or "",
                tuple(model.refresh_token_error_values) if model.refresh_token_error_values else (),
            )

        # returning default values we think cover most cases
        return (400,), "error", ("invalid_grant", "invalid_permissions")

    @staticmethod
    def _get_refresh_token_error_messages(model: OAuthAuthenticatorModel) -> Dict[str, str]:
        """Resolve messages separately so they never disable the default gate."""
        return dict(model.refresh_token_error_messages or {})

    @staticmethod
    def _reject_union_combined_extractor_for_offset_increment(
        extractor_model: Optional[BaseModel],
    ) -> None:
        """Refuse an `OffsetIncrement` paginator driven by a `union` `CombinedExtractor`.

        `OffsetIncrement.next_page_token` advances the offset by the number of records its
        extractor returns for the page. Under `union` that number is the sum over all
        sub-extractors, so the offset overshoots the API page size and every page after the first
        starts past the records that were never read: with two sub-extractors returning two records
        each and `page_size: 2`, the requested offsets are 0, 4, 8 instead of 0, 2, 4 and two
        thirds of the records are silently dropped.

        `first_match` returns the winning sub-extractor's count, which does not inflate the count,
        and is left alone. A `union` nested anywhere in the tree inflates the count of the node
        above it, so the whole tree is walked.
        """
        if not isinstance(extractor_model, CombinedExtractorModel):
            return
        if not ModelToComponentFactory._combined_extractor_tree_contains_union(extractor_model):
            return
        raise AirbyteTracedException(
            message=(
                'CombinedExtractor mode "union" is not supported with an OffsetIncrement paginator.'
            ),
            internal_message=(
                "OffsetIncrement counts the records of its extractor to advance the offset. A "
                "`union` CombinedExtractor returns the sum of its sub-extractors' records, which "
                "overshoots the page the API returned, so records would be skipped. Use the "
                "`first_match` mode, a CursorPagination or PageIncrement paginator, or a single "
                "extractor."
            ),
            failure_type=FailureType.config_error,
        )

    @staticmethod
    def _combined_extractor_tree_contains_union(model: CombinedExtractorModel) -> bool:
        mode = CombineMode(model.mode.value) if model.mode else CombineMode.union
        if mode == CombineMode.union:
            return True
        return any(
            isinstance(sub_extractor, CombinedExtractorModel)
            and ModelToComponentFactory._combined_extractor_tree_contains_union(sub_extractor)
            for sub_extractor in model.extractors
        )

    @staticmethod
    def _count_dropped_empty_records(extractor: RecordExtractor) -> None:
        """Make the record selector count the empty records a `CombinedExtractor` drops.

        `OffsetIncrement` and `PageIncrement` stop when that count falls below the page size, so a
        full page holding a null would otherwise look short and silently end pagination.
        """
        if not isinstance(extractor, CombinedExtractor):
            return
        extractor.count_dropped_empty_records = True
        for sub_extractor in extractor.extractors:
            ModelToComponentFactory._count_dropped_empty_records(sub_extractor)

    def create_offset_increment(
        self,
        model: OffsetIncrementModel,
        config: Config,
        decoder: Optional[Decoder] = None,
        extractor_model: Optional[
            Union[CustomRecordExtractorModel, DpathExtractorModel, CombinedExtractorModel]
        ] = None,
        **kwargs: Any,
    ) -> OffsetIncrement:
        # None when nested under a custom component, which cannot pass a decoder
        if decoder is None:
            decoder = JsonDecoder(parameters={})
        if isinstance(decoder, PaginationDecoderDecorator):
            inner_decoder = decoder.decoder
        else:
            inner_decoder = decoder
            decoder = PaginationDecoderDecorator(decoder=decoder)

        if self._is_supported_decoder_for_pagination(inner_decoder):
            decoder_to_use = decoder
        else:
            raise ValueError(
                self._UNSUPPORTED_DECODER_ERROR.format(decoder_type=type(inner_decoder))
            )

        self._reject_union_combined_extractor_for_offset_increment(extractor_model)

        # Pydantic v1 Union type coercion can convert int to string depending on Union order.
        # If page_size is a string that represents an integer (not an interpolation), convert it back.
        page_size = model.page_size
        if isinstance(page_size, str) and page_size.isdigit():
            page_size = int(page_size)

        return OffsetIncrement(
            page_size=page_size,
            config=config,
            decoder=decoder_to_use,
            inject_on_first_request=model.inject_on_first_request or False,
            parameters=model.parameters or {},
        )

    @staticmethod
    def create_page_increment(
        model: PageIncrementModel, config: Config, **kwargs: Any
    ) -> PageIncrement:
        # Pydantic v1 Union type coercion can convert int to string depending on Union order.
        # If page_size is a string that represents an integer (not an interpolation), convert it back.
        page_size = model.page_size
        if isinstance(page_size, str) and page_size.isdigit():
            page_size = int(page_size)

        return PageIncrement(
            page_size=page_size,
            config=config,
            start_from_page=model.start_from_page or 0,
            inject_on_first_request=model.inject_on_first_request or False,
            parameters=model.parameters or {},
        )

    def create_parent_stream_config(
        self, model: ParentStreamConfigModel, config: Config, *, stream_name: str, **kwargs: Any
    ) -> ParentStreamConfig:
        declarative_stream = self._create_component_from_model(
            model.stream,
            config=config,
            is_parent=True,
            **kwargs,
        )
        request_option = (
            self._create_component_from_model(model.request_option, config=config)
            if model.request_option
            else None
        )

        if model.lazy_read_pointer and any("*" in pointer for pointer in model.lazy_read_pointer):
            raise ValueError(
                "The '*' wildcard in 'lazy_read_pointer' is not supported — only direct paths are allowed."
            )

        model_lazy_read_pointer: List[Union[InterpolatedString, str]] = (
            [x for x in model.lazy_read_pointer] if model.lazy_read_pointer else []
        )

        return ParentStreamConfig(
            parent_key=model.parent_key,
            request_option=request_option,
            stream=declarative_stream,
            partition_field=model.partition_field,
            config=config,
            incremental_dependency=model.incremental_dependency or False,
            parameters=model.parameters or {},
            extra_fields=model.extra_fields,
            lazy_read_pointer=model_lazy_read_pointer,
        )

    def create_properties_from_endpoint(
        self, model: PropertiesFromEndpointModel, config: Config, **kwargs: Any
    ) -> PropertiesFromEndpoint:
        retriever = self._create_component_from_model(
            model=model.retriever,
            config=config,
            name="dynamic_properties",
            primary_key=None,
            stream_slicer=None,
            transformations=[],
            use_cache=True,  # Enable caching on the HttpRequester/HttpClient because the properties endpoint will be called for every slice being processed, and it is highly unlikely for the response to different
        )
        return PropertiesFromEndpoint(
            property_field_path=model.property_field_path,
            retriever=retriever,
            config=config,
            parameters=model.parameters or {},
        )

    def create_property_chunking(
        self, model: PropertyChunkingModel, config: Config, **kwargs: Any
    ) -> PropertyChunking:
        record_merge_strategy = (
            self._create_component_from_model(
                model=model.record_merge_strategy, config=config, **kwargs
            )
            if model.record_merge_strategy
            else None
        )

        property_limit_type: PropertyLimitType
        match model.property_limit_type:
            case PropertyLimitTypeModel.property_count:
                property_limit_type = PropertyLimitType.property_count
            case PropertyLimitTypeModel.characters:
                property_limit_type = PropertyLimitType.characters
            case _:
                raise ValueError(f"Invalid PropertyLimitType {property_limit_type}")

        return PropertyChunking(
            property_limit_type=property_limit_type,
            property_limit=model.property_limit,
            record_merge_strategy=record_merge_strategy,
            config=config,
            parameters=model.parameters or {},
        )

    def create_query_properties(
        self, model: QueryPropertiesModel, config: Config, *, stream_name: str, **kwargs: Any
    ) -> QueryProperties:
        if isinstance(model.property_list, list):
            property_list = model.property_list
        else:
            property_list = self._create_component_from_model(
                model=model.property_list, config=config, **kwargs
            )

        property_chunking = (
            self._create_component_from_model(
                model=model.property_chunking, config=config, **kwargs
            )
            if model.property_chunking
            else None
        )

        property_selector = (
            self._create_component_from_model(
                model=model.property_selector, config=config, stream_name=stream_name, **kwargs
            )
            if model.property_selector
            else None
        )

        return QueryProperties(
            property_list=property_list,
            always_include_properties=model.always_include_properties,
            property_chunking=property_chunking,
            property_selector=property_selector,
            config=config,
            parameters=model.parameters or {},
        )

    def create_json_schema_property_selector(
        self,
        model: JsonSchemaPropertySelectorModel,
        config: Config,
        *,
        stream_name: str,
        **kwargs: Any,
    ) -> JsonSchemaPropertySelector:
        configured_stream = self._stream_name_to_configured_stream.get(stream_name)

        transformations = []
        if model.transformations:
            for transformation_model in model.transformations:
                transformations.append(
                    self._create_component_from_model(model=transformation_model, config=config)
                )

        return JsonSchemaPropertySelector(
            configured_stream=configured_stream,
            properties_transformations=transformations,
            config=config,
            parameters=model.parameters or {},
        )

    @staticmethod
    def create_record_filter(
        model: RecordFilterModel, config: Config, **kwargs: Any
    ) -> RecordFilter:
        return RecordFilter(
            condition=model.condition or "", config=config, parameters=model.parameters or {}
        )

    @staticmethod
    def create_request_path(model: RequestPathModel, config: Config, **kwargs: Any) -> RequestPath:
        return RequestPath(parameters={})

    @staticmethod
    def create_request_option(
        model: RequestOptionModel, config: Config, **kwargs: Any
    ) -> RequestOption:
        inject_into = RequestOptionType(model.inject_into.value)
        field_path: Optional[List[Union[InterpolatedString, str]]] = (
            [
                InterpolatedString.create(segment, parameters=kwargs.get("parameters", {}))
                for segment in model.field_path
            ]
            if model.field_path
            else None
        )
        field_name = (
            InterpolatedString.create(model.field_name, parameters=kwargs.get("parameters", {}))
            if model.field_name
            else None
        )
        return RequestOption(
            field_name=field_name,
            field_path=field_path,
            inject_into=inject_into,
            parameters=kwargs.get("parameters", {}),
        )

    def create_record_selector(
        self,
        model: RecordSelectorModel,
        config: Config,
        *,
        name: str,
        transformations: List[RecordTransformation] | None = None,
        decoder: Decoder | None = None,
        client_side_incremental_sync_cursor: Optional[Cursor] = None,
        is_client_side_incremental_sync: bool = False,
        file_uploader: Optional[DefaultFileUploader] = None,
        **kwargs: Any,
    ) -> RecordSelector:
        extractor = self._create_component_from_model(
            model=model.extractor, decoder=decoder, config=config
        )
        self._count_dropped_empty_records(extractor)
        record_filter = (
            self._create_component_from_model(model.record_filter, config=config)
            if model.record_filter
            else None
        )

        # A client-side incremental stream transforms before filtering by default. That default belongs to the flag,
        # not to the component that ends up doing the cursor comparison: a data feed does it in the retriever and
        # receives no cursor here, but its `record_filter` condition must keep running after the transformations.
        default_transform_before_filtering = bool(
            client_side_incremental_sync_cursor or is_client_side_incremental_sync
        )
        transform_before_filtering = (
            default_transform_before_filtering
            if model.transform_before_filtering is None
            else model.transform_before_filtering
        )
        if client_side_incremental_sync_cursor:
            record_filter = ClientSideIncrementalRecordFilterDecorator(
                config=config,
                parameters=model.parameters,
                condition=model.record_filter.condition
                if (model.record_filter and hasattr(model.record_filter, "condition"))
                else None,
                cursor=client_side_incremental_sync_cursor,
            )

        if model.schema_normalization is None:
            # default to no schema normalization if not set
            model.schema_normalization = SchemaNormalizationModel.None_

        schema_normalization = (
            TypeTransformer(SCHEMA_TRANSFORMER_TYPE_MAPPING[model.schema_normalization])
            if isinstance(model.schema_normalization, SchemaNormalizationModel)
            else self._create_component_from_model(model.schema_normalization, config=config)  # type: ignore[arg-type] # custom normalization model expected here
        )

        return RecordSelector(
            extractor=extractor,
            name=name,
            config=config,
            record_filter=record_filter,
            transformations=transformations or [],
            file_uploader=file_uploader,
            schema_normalization=schema_normalization,
            parameters=model.parameters or {},
            transform_before_filtering=transform_before_filtering,
        )

    @staticmethod
    def create_remove_fields(
        model: RemoveFieldsModel, config: Config, **kwargs: Any
    ) -> RemoveFields:
        return RemoveFields(
            field_pointers=model.field_pointers, condition=model.condition or "", parameters={}
        )

    def create_selective_authenticator(
        self,
        model: SelectiveAuthenticatorModel,
        config: Config,
        *,
        name: Optional[str] = None,
        url_base: Optional[str] = None,
        **kwargs: Any,
    ) -> DeclarativeAuthenticator:
        # Keyword-only so that _create_nested_component also fills them under a custom component,
        # from the parent's kwargs or $parameters. None is not forwarded, so a missing required one
        # keeps its hint.
        nested_kwargs = {
            key: value
            for key, value in {"name": name, "url_base": url_base}.items()
            if value is not None
        }
        authenticators = {
            key: self._create_component_from_model(
                model=auth, config=config, **nested_kwargs, **kwargs
            )
            for key, auth in model.authenticators.items()
        }
        # SelectiveAuthenticator will return instance of DeclarativeAuthenticator or raise ValueError error
        return SelectiveAuthenticator(  # type: ignore[abstract]
            config=config,
            authenticators=authenticators,
            authenticator_selection_path=model.authenticator_selection_path,
            **kwargs,
        )

    def create_legacy_session_token_authenticator(
        self,
        model: LegacySessionTokenAuthenticatorModel,
        config: Config,
        *,
        url_base: str,
        **kwargs: Any,
    ) -> LegacySessionTokenAuthenticator:
        return LegacySessionTokenAuthenticator(
            api_url=url_base,
            header=model.header,
            login_url=model.login_url,
            password=model.password or "",
            session_token=model.session_token or "",
            session_token_response_key=model.session_token_response_key or "",
            username=model.username or "",
            validate_session_url=model.validate_session_url,
            config=config,
            parameters=model.parameters or {},
            request_deadline=self._builder_request_deadline,
        )

    def create_simple_retriever(
        self,
        model: SimpleRetrieverModel,
        config: Config,
        *,
        name: str,
        primary_key: Optional[Union[str, List[str], List[List[str]]]],
        request_options_provider: Optional[RequestOptionsProvider] = None,
        cursor: Optional[Cursor] = None,
        has_stop_condition_cursor: bool = False,
        is_client_side_incremental_sync: bool = False,
        transformations: List[RecordTransformation],
        file_uploader: Optional[DefaultFileUploader] = None,
        incremental_sync: Optional[
            Union[
                IncrementingCountCursorModel,
                DatetimeBasedCursorModel,
                SyncTokenCursorModel,
            ]
        ] = None,
        use_cache: Optional[bool] = None,
        log_formatter: Optional[Callable[[Response], Any]] = None,
        partition_router: Optional[PartitionRouter] = None,
        **kwargs: Any,
    ) -> SimpleRetriever:
        def _get_url(req: Requester) -> str:
            """
            Closure to get the URL from the requester. This is used to get the URL in the case of a lazy retriever.
            This is needed because the URL is not set until the requester is created.
            """

            _url: str = (
                model.requester.url
                if hasattr(model.requester, "url") and model.requester.url is not None
                else req.get_url(stream_state=None, stream_slice=None, next_page_token=None)
            )
            _url_base: str = (
                model.requester.url_base
                if hasattr(model.requester, "url_base") and model.requester.url_base is not None
                else req.get_url_base(stream_state=None, stream_slice=None, next_page_token=None)
            )

            return _url or _url_base

        if cursor is None:
            cursor = FinalStateCursor(name, None, self._message_repository)

        # A data feed drops the records the cursor considers already synced in the retriever, which sits downstream of
        # the paginator. Letting the record selector drop them as well would be redundant and would hide them from the
        # pagination stop condition, so a data feed never delegates that filtering to the record selector, whether
        # `is_client_side_incremental` is set or not. The `condition` from `record_filter` is intentionally left out of
        # the post-pagination filter and stays in the record selector, which preserves the existing behaviour: the
        # selector runs inside the page loop, so the records the condition rejects never reach the paginator's
        # accounting. Moving it downstream would start counting them.
        post_pagination_filter = (
            ClientSideIncrementalRecordFilterDecorator(
                config=config,
                parameters=model.parameters or {},
                condition=None,
                cursor=cursor,
            )
            if has_stop_condition_cursor
            else None
        )
        client_side_incremental_cursor = (
            cursor if is_client_side_incremental_sync and not post_pagination_filter else None
        )
        if post_pagination_filter and is_client_side_incremental_sync:
            LOGGER.warning(
                f"Stream {name}: `is_client_side_incremental` adds no record filtering when `is_data_feed` is set, "
                "as a data feed already filters on the cursor value. It still makes the record selector apply the "
                "transformations before the `record_filter` condition."
            )

        decoder = (
            cursor.decoder
            if isinstance(cursor, SyncTokenCursor)
            else (
                self._create_component_from_model(model=model.decoder, config=config)
                if model.decoder
                else JsonDecoder(parameters={})
            )
        )
        record_selector = self._create_component_from_model(
            model=model.record_selector,
            name=name,
            config=config,
            decoder=decoder,
            transformations=transformations,
            client_side_incremental_sync_cursor=client_side_incremental_cursor,
            is_client_side_incremental_sync=is_client_side_incremental_sync,
            file_uploader=file_uploader,
        )

        query_properties: Optional[QueryProperties] = None
        query_properties_key: Optional[str] = None
        self._ensure_query_properties_to_model(model.requester)
        if self._has_query_properties_in_request_parameters(model.requester):
            # It is better to be explicit about an error if PropertiesFromEndpoint is defined in multiple
            # places instead of default to request_parameters which isn't clearly documented
            if (
                hasattr(model.requester, "fetch_properties_from_endpoint")
                and model.requester.fetch_properties_from_endpoint
            ):
                raise ValueError(
                    f"PropertiesFromEndpoint should only be specified once per stream, but found in {model.requester.type}.fetch_properties_from_endpoint and {model.requester.type}.request_parameters"
                )

            query_properties_definitions = []
            for key, request_parameter in model.requester.request_parameters.items():  # type: ignore # request_parameters is already validated to be a Mapping using _has_query_properties_in_request_parameters()
                if isinstance(request_parameter, QueryPropertiesModel):
                    query_properties_key = key
                    query_properties_definitions.append(request_parameter)

            if len(query_properties_definitions) > 1:
                raise ValueError(
                    f"request_parameters only supports defining one QueryProperties field, but found {len(query_properties_definitions)} usages"
                )

            if len(query_properties_definitions) == 1:
                query_properties = self._create_component_from_model(
                    model=query_properties_definitions[0], stream_name=name, config=config
                )

            # Removes QueryProperties components from the interpolated mappings because it has been designed
            # to be used by the SimpleRetriever and will be resolved from the provider from the slice directly
            # instead of through jinja interpolation
            if hasattr(model.requester, "request_parameters") and isinstance(
                model.requester.request_parameters, Mapping
            ):
                model.requester.request_parameters = self._remove_query_properties(
                    model.requester.request_parameters
                )
        elif (
            hasattr(model.requester, "fetch_properties_from_endpoint")
            and model.requester.fetch_properties_from_endpoint
        ):
            # todo: Deprecate this condition once dependent connectors migrate to query_properties
            query_properties_definition = QueryPropertiesModel(
                type="QueryProperties",
                property_list=model.requester.fetch_properties_from_endpoint,
                always_include_properties=None,
                property_chunking=None,
            )  # type: ignore # $parameters has a default value

            query_properties = self.create_query_properties(
                model=query_properties_definition,
                stream_name=name,
                config=config,
            )
        elif hasattr(model.requester, "query_properties") and model.requester.query_properties:
            query_properties = self.create_query_properties(
                model=model.requester.query_properties,
                stream_name=name,
                config=config,
            )

        requester = self._create_component_from_model(
            model=model.requester,
            decoder=decoder,
            name=name,
            query_properties_key=query_properties_key,
            use_cache=use_cache,
            config=config,
        )

        if not request_options_provider:
            request_options_provider = DefaultRequestOptionsProvider(parameters={})
        if isinstance(request_options_provider, DefaultRequestOptionsProvider) and isinstance(
            partition_router, PartitionRouter
        ):
            request_options_provider = partition_router

        paginator = (
            self._create_component_from_model(
                model=model.paginator,
                config=config,
                url_base=_get_url(requester),
                extractor_model=model.record_selector.extractor,
                decoder=decoder,
                cursor_used_for_stop_condition=cursor if has_stop_condition_cursor else None,
            )
            if model.paginator
            else NoPagination(parameters={})
        )

        ignore_stream_slicer_parameters_on_paginated_requests = (
            model.ignore_stream_slicer_parameters_on_paginated_requests or False
        )

        reads_parent_stream_lazily = bool(
            model.partition_router
            and isinstance(model.partition_router, SubstreamPartitionRouterModel)
            and any(
                parent_stream_config.lazy_read_pointer
                for parent_stream_config in model.partition_router.parent_stream_configs
            )
        )
        if reads_parent_stream_lazily and (
            model.page_size_reduction
            or self._uses_reduce_page_size_action(getattr(model.requester, "error_handler", None))
        ):
            # Checked outside of the LazySimpleRetriever branch below, which only applies on the first
            # sync of a stream: gating it on the absence of state would accept the same manifest from the
            # second sync onwards. LazySimpleRetriever paginates the parent's embedded pages, so there is
            # no page of its own to re-issue with a smaller page size.
            raise ValueError(
                f"`page_size_reduction` and the REDUCE_PAGE_SIZE response action are not supported when "
                f"reading a parent stream lazily. Remove either the page size reduction or the parent "
                f"stream's `lazy_read_pointer` for stream {name}."
            )

        if reads_parent_stream_lazily and (
            model.request_window_splitting
            or self._uses_split_request_window_action(
                getattr(model.requester, "error_handler", None)
            )
        ):
            # Same reasoning as the page_size_reduction check above: LazySimpleRetriever reads records
            # embedded in the parent's own pages rather than requesting a window of its own, so there is
            # nothing here for a split child window to be read from.
            raise ValueError(
                f"`request_window_splitting` and the SPLIT_REQUEST_WINDOW response action are not "
                f"supported when reading a parent stream lazily. Remove either the request window "
                f"splitting or the parent stream's `lazy_read_pointer` for stream {name}."
            )

        if reads_parent_stream_lazily and not bool(
            self._connector_state_manager.get_stream_state(name, None)
        ):
            if incremental_sync:
                if incremental_sync.type != "DatetimeBasedCursor":
                    raise ValueError(
                        f"LazySimpleRetriever only supports DatetimeBasedCursor. Found: {incremental_sync.type}."
                    )

                elif incremental_sync.step or incremental_sync.cursor_granularity:
                    raise ValueError(
                        f"Found more that one slice per parent. LazySimpleRetriever only supports single slice read for stream - {name}."
                    )

            if model.decoder and model.decoder.type != "JsonDecoder":
                raise ValueError(
                    f"LazySimpleRetriever only supports JsonDecoder. Found: {model.decoder.type}."
                )

            return LazySimpleRetriever(
                name=name,
                paginator=paginator,
                primary_key=primary_key,
                requester=requester,
                record_selector=record_selector,
                stream_slicer=_NO_STREAM_SLICING,
                request_option_provider=request_options_provider,
                config=config,
                ignore_stream_slicer_parameters_on_paginated_requests=ignore_stream_slicer_parameters_on_paginated_requests,
                post_pagination_filter=post_pagination_filter,
                parameters=model.parameters or {},
            )

        if (
            model.record_selector.record_filter
            and model.pagination_reset
            and model.pagination_reset.limits
        ):
            raise ValueError("PaginationResetLimits are not supported while having record filter.")

        request_window_splitting = self._create_request_window_splitting(
            model, name, cursor, incremental_sync, query_properties, file_uploader
        )
        return SimpleRetriever(
            name=name,
            paginator=paginator,
            primary_key=primary_key,
            requester=requester,
            record_selector=record_selector,
            stream_slicer=_NO_STREAM_SLICING,
            request_option_provider=request_options_provider,
            config=config,
            ignore_stream_slicer_parameters_on_paginated_requests=ignore_stream_slicer_parameters_on_paginated_requests,
            additional_query_properties=query_properties,
            log_formatter=self._get_log_formatter(log_formatter, name),
            pagination_tracker_factory=self._create_pagination_tracker_factory(
                model.pagination_reset, cursor
            ),
            page_size_reduction=self._create_page_size_reduction(
                model, name, query_properties, file_uploader
            ),
            request_window_splitting=request_window_splitting,
            request_window_splitter=(
                cursor.split_request_window
                if request_window_splitting and hasattr(cursor, "split_request_window")
                else None
            ),
            post_pagination_filter=post_pagination_filter,
            page_observer=(
                cursor.on_page_completed if isinstance(cursor, SyncTokenCursor) else None
            ),
            parameters=model.parameters or {},
        )

    def _create_page_size_reduction(
        self,
        model: SimpleRetrieverModel,
        name: str,
        query_properties: Optional[QueryProperties],
        file_uploader: Optional[DefaultFileUploader] = None,
    ) -> Optional[PageSizeReduction]:
        # A CustomRequester does not necessarily define an error handler. A CustomRequester that does define
        # one keeps it as a raw dict rather than a typed model, so this returns False for it as well.
        error_handler = getattr(model.requester, "error_handler", None)
        uses_action = self._uses_reduce_page_size_action(error_handler)
        if uses_action and not model.page_size_reduction:
            raise ValueError(
                f"Stream {name} has a response filter with the REDUCE_PAGE_SIZE action but the retriever does not "
                f"define `page_size_reduction`. Add a `page_size_reduction` block to the retriever."
            )

        if not model.page_size_reduction:
            return None

        if not uses_action:
            # Not raised: a CustomErrorHandler can resolve to REDUCE_PAGE_SIZE without us being able to see
            # it, so the only safe reaction to a block we cannot tie to an action is a warning. Without it a
            # misspelled action leaves the feature silently dead on a stream that only exists because it
            # would otherwise fail.
            LOGGER.warning(
                f"Stream {name} defines `page_size_reduction` but no response filter with the "
                f"REDUCE_PAGE_SIZE action was found on its requester. The page size will never be reduced "
                f"unless a custom error handler resolves to that action."
            )

        self._validate_page_size_reduction_is_supported(
            model, name, query_properties, file_uploader
        )

        reset_policy = model.page_size_reduction.reset_policy
        return PageSizeReduction(
            reduction_factor=model.page_size_reduction.reduction_factor,  # type: ignore[arg-type]  # the schema defines a default
            minimum_page_size=model.page_size_reduction.minimum_page_size,  # type: ignore[arg-type]  # the schema defines a default
            max_attempts=model.page_size_reduction.max_attempts,  # type: ignore[arg-type]  # the schema defines a default
            backoff_seconds=model.page_size_reduction.backoff_seconds,  # type: ignore[arg-type]  # the schema defines a default
            retries_at_minimum_page_size=model.page_size_reduction.retries_at_minimum_page_size,  # type: ignore[arg-type]  # the schema defines a default
            failure_message=model.page_size_reduction.failure_message,
            reset_policy=PageSizeResetPolicy(reset_policy.value)
            if reset_policy is not None
            else PageSizeResetPolicy.NEVER,
        )

    def _validate_page_size_reduction_is_supported(
        self,
        model: SimpleRetrieverModel,
        name: str,
        query_properties: Optional[QueryProperties],
        file_uploader: Optional[DefaultFileUploader] = None,
    ) -> None:
        """
        Page size reduction re-issues the same page with a smaller page size. That is only correct when the next
        page does not depend on the page size, and it only has an effect when the paginator injects the page size
        in the request. A custom pagination strategy is accepted when it can receive the reduced page size, which
        is checked by inspecting its signature rather than by recognizing its type.
        """
        if query_properties:
            raise ValueError(
                f"`page_size_reduction` cannot be used together with query properties on stream {name}. Records "
                f"from the earlier property chunks have already been emitted when a chunk asks for a smaller page, "
                f"so retrying the page would emit them twice."
            )

        if file_uploader:
            raise ValueError(
                f"`page_size_reduction` cannot be used together with a `file_uploader` on stream {name}. The "
                f"file uploader sends one request per record from inside the page's record generator, so a "
                f"reduction asked for halfway through a page would re-emit the records already yielded by it."
            )

        if not isinstance(model.paginator, DefaultPaginatorModel):
            raise ValueError(
                f"`page_size_reduction` requires a DefaultPaginator on stream {name} so that the connector can "
                f"send a smaller page size."
            )

        if not model.paginator.page_size_option:
            raise ValueError(
                f"`page_size_reduction` requires `page_size_option` on the paginator of stream {name}: without it "
                f"the connector cannot tell the API to send a smaller page."
            )

        if isinstance(model.paginator.page_token_option, RequestPathModel):
            # A RequestPath page token is a full URL built by the API, and it already carries the page size the
            # API echoed back. The reduced page size is injected as a request option on top of that URL, so the
            # request goes out with the page size twice - the original one from the URL and the reduced one -
            # and which of the two the API honors is up to the API. Every page after the first would then keep
            # asking for the page size that just failed.
            raise ValueError(
                f"`page_size_reduction` does not support a `page_token_option` of type RequestPath on stream "
                f"{name}. The next page is then requested through a URL returned by the API, which already "
                f"carries the page size, so the reduced page size would be sent alongside the original one. Use "
                f"a CursorPagination strategy with a `page_token_option` of type RequestOption instead."
            )

        strategy = model.paginator.pagination_strategy
        if isinstance(strategy, PageIncrementModel):
            raise ValueError(
                f"`page_size_reduction` does not support the PageIncrement pagination strategy used by stream "
                f"{name}. Pages are addressed as page number * page size, so a smaller page size shifts every "
                f"following page boundary and would skip records. Use OffsetIncrement or CursorPagination."
            )
        if isinstance(strategy, CustomPaginationStrategyModel):
            # A custom strategy is written by the same person enabling the reduction, so the
            # question is not whether we recognize it but whether it can be told the reduced
            # page size. Checking the signature keeps a strategy that would raise TypeError
            # mid-sync from being accepted at config time.
            custom_class = self._get_class_from_fully_qualified_class_name(strategy.class_name)
            if isinstance(custom_class, type) and issubclass(custom_class, PageIncrement):
                # `PageIncrement.next_page_token` declares `page_size_override` only to reject it, so a
                # subclass that does not override the method would pass the signature check below and only
                # fail once the first reduction is requested, mid-sync.
                raise ValueError(
                    f"`page_size_reduction` does not support the PageIncrement pagination strategy that the "
                    f"custom pagination strategy {strategy.class_name} used by stream {name} inherits from. "
                    f"Pages are addressed as page number * page size, so a smaller page size shifts every "
                    f"following page boundary and would skip records. Use OffsetIncrement or CursorPagination."
                )
            try:
                parameters = inspect.signature(custom_class.next_page_token).parameters
            except (AttributeError, TypeError, ValueError) as exception:
                raise ValueError(
                    f"`page_size_reduction` could not check the signature of `next_page_token` on the custom "
                    f"pagination strategy {strategy.class_name} used by stream {name}: {exception}. Make sure "
                    f"`class_name` points at a PaginationStrategy subclass whose `next_page_token` accepts a "
                    f"`page_size_override` keyword argument."
                )
            accepts_override = "page_size_override" in parameters or any(
                parameter.kind == inspect.Parameter.VAR_KEYWORD for parameter in parameters.values()
            )
            if not accepts_override:
                raise ValueError(
                    f"`page_size_reduction` requires the custom pagination strategy "
                    f"{strategy.class_name} used by stream {name} to accept a `page_size_override` keyword "
                    f"argument in `next_page_token`, so that it can honor the reduced page size. Add "
                    f"`page_size_override: Optional[int] = None` to its signature; a strategy that does not "
                    f"use its page size as a stop condition can ignore the value."
                )
        elif not isinstance(strategy, (CursorPaginationModel, OffsetIncrementModel)):
            raise ValueError(
                f"`page_size_reduction` only supports the CursorPagination, OffsetIncrement and "
                f"CustomPaginationStrategy pagination strategies. Stream {name} uses "
                f"{type(strategy).__name__}."
            )
        else:
            # A CustomPaginationStrategy carries its page size in its own code, so this is only checkable
            # for the strategies the CDK defines. `page_size` is optional on both of them, and without it
            # `get_page_size` returns None, the paginator injects nothing, and the reduction is a dead end
            # that only surfaces on the first failing response - after records have been emitted.
            self._validate_page_size_is_reducible(strategy, model.page_size_reduction, name)
            if isinstance(strategy, CursorPaginationModel):
                self._validate_stop_condition_is_reduction_aware(
                    strategy, model.page_size_reduction, name
                )

    @staticmethod
    def _validate_stop_condition_is_reduction_aware(
        strategy: CursorPaginationModel,
        page_size_reduction: Optional[PageSizeReductionModel],
        name: str,
    ) -> None:
        """
        A `stop_condition` comparing `last_page_size` to a hardcoded page size reads a full reduced page as a
        short page and ends the pagination early, dropping the rest of the partition without failing. The
        strategy exposes the page size that was actually requested as `page_size`, so the condition can be
        written correctly - but only if it is, which is what this checks.

        The condition is parsed as a Jinja expression rather than matched as a string: only the AST tells
        `page_size`, which follows the reduction, apart from `config['page_size']`, which does not, and only the
        AST tells an inequality, which a reduction can invalidate, apart from `last_page_size == 0`, which it
        cannot. A condition that never names `last_page_size` is not waved through: a count read from the
        response body - `{{ response['data'] | length < 100 }}` - truncates in exactly the same way, and which
        response field counts the records of a page is not knowable here. A shape the analysis does not
        understand is warned about rather than rejected - this runs at stream construction, so a false
        rejection takes `check`, `discover` and `read` down with it.
        """
        stop_condition = strategy.stop_condition
        if not stop_condition:
            return

        minimum_page_size = (
            page_size_reduction.minimum_page_size if page_size_reduction else None
        ) or 1
        verdict, reason = classify_stop_condition(stop_condition, minimum_page_size)
        if verdict is StopConditionSafety.TRUNCATES:
            raise ValueError(
                f"`page_size_reduction` on stream {name} cannot be used with the `stop_condition` "
                f"{stop_condition!r}: {reason}. The pagination would then end early, silently dropping the "
                f"rest of the partition. Compare against the `page_size` interpolation variable instead, "
                f"which holds the page size that was actually requested (for example "
                f"`{{{{ last_page_size < page_size }}}}`), or test the page for emptiness with "
                f"`{{{{ last_page_size == 0 }}}}`."
            )
        if verdict is StopConditionSafety.UNKNOWN:
            LOGGER.warning(
                f"Stream {name} uses `page_size_reduction` with the `stop_condition` {stop_condition!r}, "
                f"which could not be checked against the reduction because {reason}. Make sure a page that is "
                f"full at a reduced page size does not satisfy it, otherwise the pagination ends early and the "
                f"rest of the partition is silently dropped. Comparing against the `page_size` interpolation "
                f"variable, which holds the page size that was actually requested, is always safe."
            )

    @staticmethod
    def _validate_page_size_is_reducible(
        strategy: Union[CursorPaginationModel, OffsetIncrementModel],
        page_size_reduction: Optional[PageSizeReductionModel],
        name: str,
    ) -> None:
        page_size = strategy.page_size
        if page_size is None:
            raise ValueError(
                f"`page_size_reduction` requires `page_size` on the pagination strategy of stream {name}: "
                f"without it the paginator does not send a page size, so there is nothing to reduce."
            )

        # The schema allows a string so that the page size can be interpolated. `page_size` is
        # `Optional[Union[int, str]]` and pydantic v1 tries `int` first, so both `100` and `"100"` arrive as
        # an int and only a genuinely non-numeric template stays a str. Such a template is only known once
        # the config is available, so it is left to the runtime check in `PageSizeReducer.reduce`.
        try:
            configured_page_size: Optional[int] = int(page_size)
        except ValueError:
            configured_page_size = None

        minimum_page_size = (
            page_size_reduction.minimum_page_size if page_size_reduction else None
        ) or 1
        if configured_page_size is not None and configured_page_size <= minimum_page_size:
            raise ValueError(
                f"`page_size_reduction` on stream {name} can never reduce its page size: the pagination "
                f"strategy's `page_size` is {configured_page_size} and `minimum_page_size` is "
                f"{minimum_page_size}. Lower `minimum_page_size` or raise `page_size`."
            )

        # Each reduction divides the page size by `reduction_factor` and spends one attempt, so an unbroken
        # run of failures bottoms out at `page_size / reduction_factor ** max_attempts` whatever
        # `minimum_page_size` says. Only warned about, and not raised: pages that succeed in between restart
        # the budget while `NEVER` keeps the page size, so the floor is reachable over a partition even when
        # it is out of reach of a single run - and a manifest that deliberately gives up earlier than its
        # floor is not wrong, only worth pointing out.
        reduction_factor = (
            page_size_reduction.reduction_factor if page_size_reduction else None
        ) or 2.0
        max_attempts = (page_size_reduction.max_attempts if page_size_reduction else None) or 5
        # Only when there is a floor worth reaching. The default of 1 is out of reach of the default budget on
        # any page size above 32, so this would otherwise fire on nearly every stream that opts in - and
        # `__fields_set__` would not help, since it records that a value was supplied and not that it differs
        # from the default, so spelling `minimum_page_size: 1` out longhand would earn the warning.
        if (
            configured_page_size is not None
            and minimum_page_size > 1
            and reduction_factor**max_attempts < configured_page_size / minimum_page_size
        ):
            reachable_page_size = max(
                minimum_page_size, int(configured_page_size // reduction_factor**max_attempts)
            )
            LOGGER.warning(
                f"Stream {name} sets `minimum_page_size` to {minimum_page_size}, which `page_size_reduction` "
                f"cannot reach in one run of failing pages: `max_attempts` is {max_attempts} and "
                f"`reduction_factor` is {reduction_factor}, so {max_attempts} reductions of a page size of "
                f"{configured_page_size} stop at {reachable_page_size} records per page and the sync then "
                f"fails with a transient error. Whichever of the two bounds is tighter wins; reaching "
                f"{minimum_page_size} in one run needs `max_attempts` of at least "
                f"{math.ceil(math.log(configured_page_size / minimum_page_size, reduction_factor))}."
            )

    def _reject_reduce_page_size_action(self, requester: Any, description: str) -> None:
        """
        `error_handler` is defined on `HttpRequester`, which is referenced by requesters that have no page of
        their own, so REDUCE_PAGE_SIZE is schema-legal in places where nothing can honor it. Only
        `SimpleRetriever._read_pages` re-issues a page, so every other requester is rejected here rather than
        surfacing the exception mid-sync as a generic failure.
        """
        if requester is None:
            return
        if self._uses_reduce_page_size_action(getattr(requester, "error_handler", None)):
            raise ValueError(
                f"The REDUCE_PAGE_SIZE response action is not supported on the {description}: only the main "
                f"requester of a SimpleRetriever can re-issue its page with a smaller page size. Use a "
                f"different action on that error handler."
            )

    def _uses_reduce_page_size_action(self, error_handler: Any) -> bool:
        if isinstance(error_handler, CompositeErrorHandlerModel):
            return any(
                self._uses_reduce_page_size_action(nested)
                for nested in error_handler.error_handlers
            )
        if isinstance(error_handler, DefaultErrorHandlerModel):
            return any(
                response_filter.action == HttpResponseFilterActionModel.REDUCE_PAGE_SIZE
                for response_filter in error_handler.response_filters or []
            )
        # A CustomErrorHandler can return any action and we cannot inspect it, so we do not validate it.
        return False

    def _create_request_window_splitting(
        self,
        model: SimpleRetrieverModel,
        name: str,
        cursor: Optional[Cursor],
        incremental_sync: Optional[
            Union[IncrementingCountCursorModel, DatetimeBasedCursorModel, SyncTokenCursorModel]
        ] = None,
        query_properties: Optional[QueryProperties] = None,
        file_uploader: Optional[DefaultFileUploader] = None,
    ) -> Optional[RequestWindowSplitting]:
        # A CustomRequester does not necessarily define an error handler. A CustomRequester that does define
        # one keeps it as a raw dict rather than a typed model, so this returns False for it as well.
        error_handler = getattr(model.requester, "error_handler", None)
        uses_action = self._uses_split_request_window_action(error_handler)
        if uses_action and not model.request_window_splitting:
            raise ValueError(
                f"Stream {name} has a response filter with the SPLIT_REQUEST_WINDOW action but the "
                f"retriever does not define `request_window_splitting`. Add a `request_window_splitting` "
                f"block to the retriever."
            )

        if not model.request_window_splitting:
            return None

        if not uses_action:
            # Not raised: a CustomErrorHandler can resolve to SPLIT_REQUEST_WINDOW without us being able to
            # see it, and custom code can raise RequestWindowSplitRequiredException directly without
            # going through any error handler at all - so the only safe reaction to a block we cannot tie to
            # a known trigger is a warning.
            LOGGER.warning(
                f"Stream {name} defines `request_window_splitting` but no response filter with the "
                f"SPLIT_REQUEST_WINDOW action was found on its requester. The request window will never "
                f"be split unless a custom error handler or custom code resolves to that action."
            )

        self._validate_request_window_splitting_is_supported(
            name,
            cursor,
            incremental_sync,
            model.request_window_splitting.min_split_window,
            query_properties,
            file_uploader,
        )

        return RequestWindowSplitting(
            failure_message=model.request_window_splitting.failure_message,
            min_split_window=parse_duration(model.request_window_splitting.min_split_window)
            if model.request_window_splitting.min_split_window
            else None,
        )

    def _validate_request_window_splitting_is_supported(
        self,
        name: str,
        cursor: Optional[Cursor],
        incremental_sync: Optional[
            Union[IncrementingCountCursorModel, DatetimeBasedCursorModel, SyncTokenCursorModel]
        ] = None,
        min_split_window: Optional[str] = None,
        query_properties: Optional[QueryProperties] = None,
        file_uploader: Optional[DefaultFileUploader] = None,
    ) -> None:
        """
        Request window splitting replaces a failing slice with smaller children derived from the stream's own
        cursor, so it only makes sense on a stream whose cursor exposes a `split_request_window` method and it
        is rejected for the same structural reasons `page_size_reduction` is: `additional_query_properties` and
        a `file_uploader` both mean records of the failing window may already have been emitted by the time the
        split is requested, from inside the record generator rather than from a page boundary this retriever
        controls.
        """
        if not hasattr(cursor, "split_request_window"):
            raise ValueError(
                f"`request_window_splitting` requires an incremental cursor that supports window splitting on "
                f"stream {name}. Found {type(cursor).__name__ if cursor is not None else 'no cursor'}: this is "
                f"only supported today for a `DatetimeBasedCursor` with `cursor_granularity` set."
            )

        if not (
            isinstance(incremental_sync, DatetimeBasedCursorModel)
            and incremental_sync.cursor_granularity
        ):
            # `cursor_granularity` is both the smallest window the connector will ever request and what keeps
            # two child windows from overlapping at their shared edge, so `split_request_window` cannot split
            # at all without it - checked here, on the manifest model, rather than by reaching into the
            # cursor's private state from outside the class it belongs to.
            raise ValueError(
                f"`request_window_splitting` requires `cursor_granularity` on the `DatetimeBasedCursor` of "
                f"stream {name}: without it there is no smallest window to stop splitting at, and no way to "
                f"keep two child windows from overlapping at their shared edge."
            )

        if incremental_sync.is_client_side_incremental:
            # A client-side-incremental cursor filters records after they are read rather than sending the
            # window as request parameters, so every child window sends the exact same request as its parent:
            # splitting changes nothing, and the sync would keep splitting all the way to `min_split_window`
            # or the safety-net depth before failing.
            raise ValueError(
                f"`request_window_splitting` cannot be used together with `is_client_side_incremental` on "
                f"stream {name}: the window is filtered client-side rather than sent to the API, so splitting "
                f"it would not change the request and could not resolve a SPLIT_REQUEST_WINDOW response."
            )

        parsed_cursor_granularity = parse_duration(incremental_sync.cursor_granularity)
        if isinstance(
            parsed_cursor_granularity, datetime.timedelta
        ) and parsed_cursor_granularity <= datetime.timedelta(0):
            # Passes the truthy check above (the string is non-empty), but a zero-or-negative granularity can
            # never produce a child strictly smaller than the parent.
            raise ValueError(
                f"`request_window_splitting` requires a `cursor_granularity` greater than zero on stream "
                f"{name}: `{incremental_sync.cursor_granularity}` parses to a zero-length duration, which can "
                f"never produce a smaller child window."
            )

        smallest_format_unit = self._smallest_datetime_format_unit(incremental_sync.datetime_format)
        if (
            smallest_format_unit is not None
            and isinstance(parsed_cursor_granularity, datetime.timedelta)
            and parsed_cursor_granularity < smallest_format_unit
        ):
            # Two children split closer together than `datetime_format` can render would format to the same
            # boundary value instead of splitting.
            raise ValueError(
                f"`request_window_splitting` requires `cursor_granularity` to be no finer than what "
                f"`datetime_format` can represent on stream {name}: `datetime_format` "
                f"{incremental_sync.datetime_format!r} cannot represent a value finer than "
                f"{smallest_format_unit}, but `cursor_granularity` {incremental_sync.cursor_granularity!r} is "
                f"finer than that. Use a `datetime_format` precise enough to represent `cursor_granularity`, "
                f"or a coarser `cursor_granularity`."
            )

        if min_split_window:
            parsed_min_split_window = parse_duration(min_split_window)
            if not isinstance(
                parsed_min_split_window, datetime.timedelta
            ) or parsed_min_split_window <= datetime.timedelta(0):
                # A duration with years or months (e.g. `P1M`) parses to an `isodate.Duration`, which has no
                # fixed length to compare a window's span against - `split_request_window` would raise
                # mid-sync trying to. A zero-or-negative duration would never stop splitting.
                raise ValueError(
                    f"`min_split_window` must be a positive duration expressible as a fixed number of "
                    f"days/hours/minutes/seconds on stream {name}: `{min_split_window}` is not."
                )

        if query_properties:
            raise ValueError(
                f"`request_window_splitting` cannot be used together with query properties on stream {name}. "
                f"Records from the earlier property chunks may have already been emitted when a chunk asks to "
                f"split the window, so splitting and re-reading it could duplicate them."
            )

        if file_uploader:
            raise ValueError(
                f"`request_window_splitting` cannot be used together with a `file_uploader` on stream {name}. "
                f"The file uploader sends one request per record from inside the window's record generator, so "
                f"a split requested partway through could re-emit records already yielded by it."
            )

    @staticmethod
    def _smallest_datetime_format_unit(datetime_format: str) -> Optional[datetime.timedelta]:
        """
        :return: the finest duration `datetime_format` can distinguish, per
            `_DATETIME_FORMAT_DIRECTIVE_GRANULARITY`, or `None` if it contains none of those directives.
        """
        matches = [
            granularity
            for directive, granularity in _DATETIME_FORMAT_DIRECTIVE_GRANULARITY
            if directive in datetime_format
        ]
        return min(matches) if matches else None

    def _reject_split_request_window_action(self, requester: Any, description: str) -> None:
        """
        `error_handler` is defined on `HttpRequester`, which is referenced by requesters that have no window of
        their own to split, so SPLIT_REQUEST_WINDOW is schema-legal in places where nothing can honor it. Only
        the main requester of a `SimpleRetriever` reads a cursor-sliced window, so every other requester is
        rejected here rather than surfacing the exception mid-sync as a generic failure.
        """
        if requester is None:
            return
        if self._uses_split_request_window_action(getattr(requester, "error_handler", None)):
            raise ValueError(
                f"The SPLIT_REQUEST_WINDOW response action is not supported on the {description}: only the "
                f"main requester of a SimpleRetriever reads a window that can be split. Use a different "
                f"action on that error handler."
            )

    def _uses_split_request_window_action(self, error_handler: Any) -> bool:
        if isinstance(error_handler, CompositeErrorHandlerModel):
            return any(
                self._uses_split_request_window_action(nested)
                for nested in error_handler.error_handlers
            )
        if isinstance(error_handler, DefaultErrorHandlerModel):
            return any(
                response_filter.action == HttpResponseFilterActionModel.SPLIT_REQUEST_WINDOW
                for response_filter in error_handler.response_filters or []
            )
        # A CustomErrorHandler can return any action and we cannot inspect it, so we do not validate it.
        return False

    def _create_pagination_tracker_factory(
        self, model: Optional[PaginationResetModel], cursor: Cursor
    ) -> Callable[[], PaginationTracker]:
        if model is None:
            return lambda: PaginationTracker()

        # Until we figure out a way to use any cursor for PaginationTracker, we will have to have this cursor selector logic
        cursor_factory: Callable[[], Optional[ConcurrentCursor]] = lambda: None
        if model.action == PaginationResetActionModel.RESET:
            # in that case, we will let cursor_factory to return None even if the stream has a cursor
            pass
        elif model.action == PaginationResetActionModel.SPLIT_USING_CURSOR:
            if isinstance(cursor, ConcurrentCursor):
                cursor_factory = lambda: cursor.copy_without_state()  # type: ignore  # the if condition validates that it is a ConcurrentCursor
            elif isinstance(cursor, ConcurrentPerPartitionCursor):
                cursor_factory = lambda: cursor._cursor_factory.create(  # type: ignore  # if this becomes a problem, we would need to extract the cursor_factory instantiation logic and make it accessible here
                    {}, datetime.timedelta(0)
                )
            elif not isinstance(cursor, FinalStateCursor):
                LOGGER.warning(
                    "Unknown cursor for PaginationTracker. Pagination resets might not work properly"
                )
        else:
            raise ValueError(f"Unknown PaginationReset action: {model.action}")

        limit = model.limits.number_of_records if model and model.limits else None
        return lambda: PaginationTracker(cursor_factory(), limit)

    def _get_log_formatter(
        self, log_formatter: Callable[[Response], Any] | None, name: str
    ) -> Callable[[Response], Any] | None:
        if self._should_limit_slices_fetched():
            return (
                (
                    lambda response: format_http_message(
                        response,
                        f"Stream '{name}' request",
                        f"Request performed in order to extract records for stream '{name}'",
                        name,
                    )
                )
                if not log_formatter
                else log_formatter
            )
        return None

    def _should_limit_slices_fetched(self) -> bool:
        """
        Returns True if the number of slices fetched should be limited, False otherwise.
        This is used to limit the number of slices fetched during tests.
        """
        return bool(self._limit_slices_fetched or self._emit_connector_builder_messages)

    @staticmethod
    def _has_query_properties_in_request_parameters(
        requester: Union[HttpRequesterModel, CustomRequesterModel],
    ) -> bool:
        if not hasattr(requester, "request_parameters"):
            return False
        request_parameters = requester.request_parameters
        if request_parameters and isinstance(request_parameters, Mapping):
            for request_parameter in request_parameters.values():
                if isinstance(request_parameter, QueryPropertiesModel):
                    return True
        return False

    @staticmethod
    def _remove_query_properties(
        request_parameters: Mapping[str, Union[str, QueryPropertiesModel]],
    ) -> Mapping[str, str]:
        return {
            parameter_field: request_parameter
            for parameter_field, request_parameter in request_parameters.items()
            if not isinstance(request_parameter, QueryPropertiesModel)
        }

    def create_state_delegating_stream(
        self,
        model: StateDelegatingStreamModel,
        config: Config,
        **kwargs: Any,
    ) -> DefaultStream:
        if (
            model.full_refresh_stream.name != model.name
            or model.name != model.incremental_stream.name
        ):
            raise ValueError(
                f"state_delegating_stream, full_refresh_stream name and incremental_stream must have equal names. Instead has {model.name}, {model.full_refresh_stream.name} and {model.incremental_stream.name}."
            )

        # Resolve api_retention_period with config context (supports Jinja2 interpolation)
        resolved_retention_period: Optional[str] = None
        if model.api_retention_period:
            interpolated_retention = InterpolatedString.create(
                model.api_retention_period, parameters=model.parameters or {}
            )
            resolved_value = interpolated_retention.eval(config=config)
            if resolved_value:
                resolved_retention_period = str(resolved_value)

        if resolved_retention_period:
            for stream_model in (model.full_refresh_stream, model.incremental_stream):
                if isinstance(stream_model.incremental_sync, IncrementingCountCursorModel):
                    raise ValueError(
                        f"Stream '{model.name}' uses IncrementingCountCursor which is not supported "
                        f"with api_retention_period. IncrementingCountCursor does not use datetime-based "
                        f"cursors, so cursor age validation cannot be performed."
                    )
                if isinstance(stream_model.incremental_sync, SyncTokenCursorModel):
                    raise ValueError(
                        f"Stream '{model.name}' uses SyncTokenCursor which is not supported "
                        f"with api_retention_period. A sync token has no datetime cursor, so "
                        f"cursor age validation cannot be performed."
                    )

        stream_state = self._connector_state_manager.get_stream_state(model.name, None)

        if not stream_state:
            return self._create_component_from_model(  # type: ignore[no-any-return]
                model.full_refresh_stream, config=config, **kwargs
            )

        incremental_stream: DefaultStream = self._create_component_from_model(
            model.incremental_stream, config=config, **kwargs
        )  # type: ignore[assignment]

        # Only run cursor age validation for streams that are in the configured
        # catalog (or when no catalog was provided, e.g. during discover / connector
        # builder).  Streams not selected by the user but instantiated as parent-stream
        # dependencies must not go through this path because it emits state messages
        # that the destination does not know about, causing "Stream not found" crashes.
        stream_is_in_catalog = (
            not self._stream_name_to_configured_stream  # no catalog → validate by default
            or model.name in self._stream_name_to_configured_stream
        )
        if resolved_retention_period and stream_is_in_catalog:
            full_refresh_stream: DefaultStream = self._create_component_from_model(
                model.full_refresh_stream, config=config, **kwargs
            )  # type: ignore[assignment]
            if self._is_cursor_older_than_retention_period(
                stream_state,
                full_refresh_stream.cursor,
                incremental_stream.cursor,
                resolved_retention_period,
                model.name,
            ):
                # Clear state BEFORE constructing the full_refresh_stream so that
                # its cursor starts from start_date instead of the stale cursor.
                self._connector_state_manager.update_state_for_stream(model.name, None, {})
                state_message = self._connector_state_manager.create_state_message(model.name, None)
                self._message_repository.emit_message(state_message)
                return self._create_component_from_model(  # type: ignore[no-any-return]
                    model.full_refresh_stream, config=config, **kwargs
                )

        return incremental_stream

    @staticmethod
    def _is_cursor_older_than_retention_period(
        stream_state: Mapping[str, Any],
        full_refresh_cursor: Cursor,
        incremental_cursor: Cursor,
        api_retention_period: str,
        stream_name: str,
    ) -> bool:
        """Check if the cursor value in the state is older than the API's retention period.

        Checks cursors in sequence: full refresh cursor first, then incremental cursor.
        FinalStateCursor returns now() for completed full refresh state (NO_CURSOR_STATE_KEY),
        which is always within retention, so we use incremental. For other states, it returns
        None and we fall back to checking the incremental cursor.

        Returns True if the cursor is older than the retention period (should use full refresh).
        Returns False if the cursor is within the retention period (safe to use incremental).
        """
        retention_duration = parse_duration(api_retention_period)
        retention_cutoff = datetime.datetime.now(datetime.timezone.utc) - retention_duration

        # Check full refresh cursor first
        cursor_datetime = full_refresh_cursor.get_cursor_datetime_from_state(stream_state)

        # If full refresh cursor returns None, check incremental cursor
        if cursor_datetime is None:
            cursor_datetime = incremental_cursor.get_cursor_datetime_from_state(stream_state)

        if cursor_datetime is None:
            # Neither cursor could parse the state - fall back to full refresh to be safe
            return True

        if cursor_datetime < retention_cutoff:
            logging.warning(
                f"Stream '{stream_name}' has a cursor value older than "
                f"the API's retention period of {api_retention_period} "
                f"(cutoff: {retention_cutoff.isoformat()}). "
                f"Falling back to full refresh to avoid data loss."
            )
            return True

        return False

    def _get_state_delegating_stream_model(
        self,
        model: StateDelegatingStreamModel,
        parent_state: Optional[Mapping[str, Any]] = None,
    ) -> DeclarativeStreamModel:
        """Return the appropriate underlying stream model based on state."""
        return (
            model.incremental_stream
            if self._connector_state_manager.get_stream_state(model.name, None) or parent_state
            else model.full_refresh_stream
        )

    _OPTIONAL_ASYNC_STATUS_FIELDS = {"skipped"}

    def _create_async_job_status_mapping(
        self, model: AsyncJobStatusMapModel, config: Config, **kwargs: Any
    ) -> Mapping[str, AsyncJobStatus]:
        api_status_to_cdk_status = {}
        for cdk_status, api_statuses in model.dict().items():
            if cdk_status == "type":
                # This is an element of the dict because of the typing of the CDK but it is not a CDK status
                continue

            if api_statuses is None:
                if cdk_status in self._OPTIONAL_ASYNC_STATUS_FIELDS:
                    continue
                raise ValueError(
                    f"Required CDK status '{cdk_status}' has no API statuses mapped. "
                    f"Please provide at least an empty list for required status fields."
                )

            for status in api_statuses:
                if status in api_status_to_cdk_status:
                    raise ValueError(
                        f"API status {status} is already set for CDK status {cdk_status}. Please ensure API statuses are only provided once"
                    )
                api_status_to_cdk_status[status] = self._get_async_job_status(cdk_status)
        return api_status_to_cdk_status

    def _get_async_job_status(self, status: str) -> AsyncJobStatus:
        match status:
            case "running":
                return AsyncJobStatus.RUNNING
            case "completed":
                return AsyncJobStatus.COMPLETED
            case "failed":
                return AsyncJobStatus.FAILED
            case "timeout":
                return AsyncJobStatus.TIMED_OUT
            case "skipped":
                return AsyncJobStatus.SKIPPED
            case _:
                raise ValueError(f"Unsupported CDK status {status}")

    def create_async_retriever(
        self,
        model: AsyncRetrieverModel,
        config: Config,
        *,
        name: str,
        primary_key: Optional[
            Union[str, List[str], List[List[str]]]
        ],  # this seems to be needed to match create_simple_retriever
        stream_slicer: Optional[StreamSlicer],
        client_side_incremental_sync: Optional[Dict[str, Any]] = None,
        transformations: List[RecordTransformation],
        **kwargs: Any,
    ) -> AsyncRetriever:
        if model.download_target_requester and not model.download_target_extractor:
            raise ValueError(
                f"`download_target_extractor` required if using a `download_target_requester`"
            )

        for requester_field in (
            "creation_requester",
            "polling_requester",
            "download_requester",
            "download_target_requester",
            "abort_requester",
            "delete_requester",
        ):
            self._reject_reduce_page_size_action(
                getattr(model, requester_field, None),
                f"`{requester_field}` of the AsyncRetriever of stream {name}",
            )
            self._reject_split_request_window_action(
                getattr(model, requester_field, None),
                f"`{requester_field}` of the AsyncRetriever of stream {name}",
            )

        def _get_download_retriever(
            requester: Requester, extractor: RecordExtractor, _decoder: Decoder
        ) -> SimpleRetriever:
            self._count_dropped_empty_records(extractor)
            # We create a record selector for the download retriever
            # with no schema normalization and no transformations, neither record filter
            # as all this occurs in the record_selector of the AsyncRetriever
            record_selector = RecordSelector(
                extractor=extractor,
                name=name,
                record_filter=None,
                transformations=[],
                schema_normalization=TypeTransformer(TransformConfig.NoTransform),
                config=config,
                parameters={},
            )
            paginator = (
                self._create_component_from_model(
                    model=model.download_paginator,
                    decoder=_decoder,
                    config=config,
                    url_base="",
                    # Only read by the `union` rejection of `OffsetIncrement`.
                    extractor_model=(
                        model.download_extractor
                        if isinstance(model.download_extractor, CombinedExtractorModel)
                        else None
                    ),
                )
                if model.download_paginator
                else NoPagination(parameters={})
            )

            return SimpleRetriever(
                requester=requester,
                record_selector=record_selector,
                primary_key=None,
                name=name,
                paginator=paginator,
                config=config,
                parameters={},
                log_formatter=self._get_log_formatter(None, name),
            )

        def _get_job_timeout() -> datetime.timedelta:
            user_defined_timeout: Optional[int] = (
                int(
                    InterpolatedString.create(
                        str(model.polling_job_timeout),
                        parameters={},
                    ).eval(config)
                )
                if model.polling_job_timeout
                else None
            )

            # check for user defined timeout during the test read or 15 minutes
            test_read_timeout = datetime.timedelta(minutes=user_defined_timeout or 15)
            # default value for non-connector builder is 60 minutes.
            default_sync_timeout = datetime.timedelta(minutes=user_defined_timeout or 60)

            return (
                test_read_timeout if self._emit_connector_builder_messages else default_sync_timeout
            )

        decoder = (
            self._create_component_from_model(model=model.decoder, config=config)
            if model.decoder
            else JsonDecoder(parameters={})
        )
        record_selector = self._create_component_from_model(
            model=model.record_selector,
            config=config,
            decoder=decoder,
            name=name,
            transformations=transformations,
            client_side_incremental_sync=client_side_incremental_sync,
        )

        stream_slicer = stream_slicer or SinglePartitionRouter(parameters={})
        if self._should_limit_slices_fetched():
            stream_slicer = cast(
                StreamSlicer,
                StreamSlicerTestReadDecorator(
                    wrapped_slicer=stream_slicer,
                    maximum_number_of_slices=self._limit_slices_fetched or 5,
                ),
            )

        creation_requester = self._create_component_from_model(
            model=model.creation_requester,
            decoder=decoder,
            config=config,
            name=f"job creation - {name}",
        )
        polling_requester = self._create_component_from_model(
            model=model.polling_requester,
            decoder=decoder,
            config=config,
            name=f"job polling - {name}",
        )
        job_download_components_name = f"job download - {name}"
        download_decoder = (
            self._create_component_from_model(model=model.download_decoder, config=config)
            if model.download_decoder
            else JsonDecoder(parameters={})
        )
        download_extractor = (
            self._create_component_from_model(
                model=model.download_extractor,
                config=config,
                decoder=download_decoder,
                parameters=model.parameters,
            )
            if model.download_extractor
            else DpathExtractor(
                [],
                config=config,
                decoder=download_decoder,
                parameters=model.parameters or {},
            )
        )
        download_requester = self._create_component_from_model(
            model=model.download_requester,
            decoder=download_decoder,
            config=config,
            name=job_download_components_name,
        )
        download_retriever = _get_download_retriever(
            download_requester, download_extractor, download_decoder
        )
        abort_requester = (
            self._create_component_from_model(
                model=model.abort_requester,
                decoder=decoder,
                config=config,
                name=f"job abort - {name}",
            )
            if model.abort_requester
            else None
        )
        delete_requester = (
            self._create_component_from_model(
                model=model.delete_requester,
                decoder=decoder,
                config=config,
                name=f"job delete - {name}",
            )
            if model.delete_requester
            else None
        )
        download_target_requester = (
            self._create_component_from_model(
                model=model.download_target_requester,
                decoder=decoder,
                config=config,
                name=f"job extract_url - {name}",
            )
            if model.download_target_requester
            else None
        )
        status_extractor = self._create_component_from_model(
            model=model.status_extractor, decoder=decoder, config=config, name=name
        )
        download_target_extractor = (
            self._create_component_from_model(
                model=model.download_target_extractor,
                decoder=decoder,
                config=config,
                name=name,
            )
            if model.download_target_extractor
            else None
        )

        job_repository: AsyncJobRepository = AsyncHttpJobRepository(
            creation_requester=creation_requester,
            polling_requester=polling_requester,
            download_retriever=download_retriever,
            download_target_requester=download_target_requester,
            abort_requester=abort_requester,
            delete_requester=delete_requester,
            status_extractor=status_extractor,
            status_mapping=self._create_async_job_status_mapping(model.status_mapping, config),
            download_target_extractor=download_target_extractor,
            job_timeout=_get_job_timeout(),
        )

        failed_retry_wait_time_in_seconds: Optional[int] = (
            int(
                InterpolatedString.create(
                    str(model.failed_retry_wait_time_in_seconds),
                    parameters={},
                ).eval(config)
            )
            if model.failed_retry_wait_time_in_seconds
            else None
        )

        async_job_partition_router = AsyncJobPartitionRouter(
            job_orchestrator_factory=lambda stream_slices: AsyncJobOrchestrator(
                job_repository,
                stream_slices,
                self._job_tracker,
                self._message_repository,
                # FIXME work would need to be done here in order to detect if a stream as a parent stream that is bulk
                has_bulk_parent=False,
                # set the `job_max_retry` to 1 for the `Connector Builder`` use-case.
                # `None` == default retry is set to 3 attempts, under the hood.
                job_max_retry=1 if self._emit_connector_builder_messages else None,
                failed_retry_wait_time_in_seconds=failed_retry_wait_time_in_seconds,
            ),
            stream_slicer=stream_slicer,
            config=config,
            parameters=model.parameters or {},
        )

        return AsyncRetriever(
            record_selector=record_selector,
            stream_slicer=async_job_partition_router,
            config=config,
            parameters=model.parameters or {},
        )

    def create_spec(self, model: SpecModel, config: Config, **kwargs: Any) -> Spec:
        config_migrations = [
            self._create_component_from_model(migration, config)
            for migration in (
                model.config_normalization_rules.config_migrations
                if (
                    model.config_normalization_rules
                    and model.config_normalization_rules.config_migrations
                )
                else []
            )
        ]
        config_transformations = [
            self._create_component_from_model(transformation, config)
            for transformation in (
                model.config_normalization_rules.transformations
                if (
                    model.config_normalization_rules
                    and model.config_normalization_rules.transformations
                )
                else []
            )
        ]
        config_validations = [
            self._create_component_from_model(validation, config)
            for validation in (
                model.config_normalization_rules.validations
                if (
                    model.config_normalization_rules
                    and model.config_normalization_rules.validations
                )
                else []
            )
        ]

        return Spec(
            connection_specification=model.connection_specification,
            documentation_url=model.documentation_url,
            advanced_auth=model.advanced_auth,
            parameters={},
            config_migrations=config_migrations,
            config_transformations=config_transformations,
            config_validations=config_validations,
        )

    def create_substream_partition_router(
        self,
        model: SubstreamPartitionRouterModel,
        config: Config,
        *,
        stream_name: str,
        **kwargs: Any,
    ) -> SubstreamPartitionRouter:
        parent_stream_configs = []
        if model.parent_stream_configs:
            parent_stream_configs.extend(
                [
                    self.create_parent_stream_config_with_substream_wrapper(
                        model=parent_stream_config, config=config, stream_name=stream_name, **kwargs
                    )
                    for parent_stream_config in model.parent_stream_configs
                ]
            )

        return SubstreamPartitionRouter(
            parent_stream_configs=parent_stream_configs,
            parameters=model.parameters or {},
            config=config,
        )

    def create_parent_stream_config_with_substream_wrapper(
        self, model: ParentStreamConfigModel, config: Config, *, stream_name: str, **kwargs: Any
    ) -> Any:
        child_state = self._connector_state_manager.get_stream_state(stream_name, None)
        if NO_CURSOR_STATE_KEY in child_state:
            # Full refresh streams checkpoint a `{NO_CURSOR_STATE_KEY: true}` sentinel. When such a
            # stream is later converted to incremental with an incremental_dependency parent,
            # `_instantiate_parent_stream_state_manager` would treat the sentinel's boolean as a legacy
            # cursor value and re-key it under the parent's cursor field, crashing cursor initialization.
            child_state = {
                key: value for key, value in child_state.items() if key != NO_CURSOR_STATE_KEY
            }

        parent_state: Optional[Mapping[str, Any]] = (
            child_state if model.incremental_dependency and child_state else None
        )
        connector_state_manager = self._instantiate_parent_stream_state_manager(
            child_state, config, model, parent_state
        )

        substream_factory = ModelToComponentFactory(
            custom_components_trusted=self._custom_components_trusted,
            connector_state_manager=connector_state_manager,
            limit_pages_fetched_per_slice=self._limit_pages_fetched_per_slice,
            limit_slices_fetched=self._limit_slices_fetched,
            emit_connector_builder_messages=self._emit_connector_builder_messages,
            disable_retries=self._disable_retries,
            disable_cache=self._disable_cache,
            message_repository=StateFilteringMessageRepository(
                LogAppenderMessageRepositoryDecorator(
                    {
                        "airbyte_cdk": {"stream": {"is_substream": True}},
                        "http": {"is_auxiliary": True},
                    },
                    self._message_repository,
                    self._evaluate_log_level(self._emit_connector_builder_messages),
                ),
            ),
            api_budget=self._api_budget,
            # Share the authenticator registry so parent and child streams draw from the
            # same token quota counters
            rate_limited_authenticators=self._rate_limited_authenticators,
            rate_limited_credential_identities=self._rate_limited_credential_identities,
            builder_request_deadline=self._builder_request_deadline,
        )

        return substream_factory.create_parent_stream_config(
            model=model, config=config, stream_name=stream_name, **kwargs
        )

    def _instantiate_parent_stream_state_manager(
        self,
        child_state: MutableMapping[str, Any],
        config: Config,
        model: ParentStreamConfigModel,
        parent_state: Optional[Mapping[str, Any]] = None,
    ) -> ConnectorStateManager:
        """
        With DefaultStream, the state needs to be provided during __init__ of the cursor as opposed to the
        `set_initial_state` flow that existed for the declarative cursors. This state is taken from
        self._connector_state_manager.get_stream_state (`self` being a newly created ModelToComponentFactory to account
        for the MessageRepository being different). So we need to pass a ConnectorStateManager to the
        ModelToComponentFactory that has the parent states. This method populates this if there is a child state and if
        incremental_dependency is set.
        """
        if model.incremental_dependency and child_state:
            parent_stream_name = model.stream.name or ""
            extracted_parent_state = ConcurrentPerPartitionCursor.get_parent_state(
                child_state, parent_stream_name
            )

            if not extracted_parent_state:
                extracted_parent_state = ConcurrentPerPartitionCursor.get_global_state(
                    child_state, parent_stream_name
                )

                if not extracted_parent_state and not isinstance(extracted_parent_state, dict):
                    cursor_values = list(child_state.values())
                    # Only a scalar legacy cursor value can seed the parent. Sentinels such as
                    # `{"__ab_full_refresh_sync_complete": true}` or legacy per-partition `states`
                    # would crash the parent cursor initialization.
                    if (
                        len(cursor_values) == 1
                        and isinstance(cursor_values[0], (str, int, float))
                        and not isinstance(cursor_values[0], bool)
                    ):
                        incremental_sync_model: Union[
                            DatetimeBasedCursorModel,
                            IncrementingCountCursorModel,
                        ] = (
                            model.stream.incremental_sync  # type: ignore  # if we are there, it is because there is incremental_dependency and therefore there is an incremental_sync on the parent stream
                            if isinstance(model.stream, DeclarativeStreamModel)
                            else self._get_state_delegating_stream_model(
                                model.stream, parent_state=parent_state
                            ).incremental_sync
                        )
                        cursor_field = InterpolatedString.create(
                            incremental_sync_model.cursor_field,
                            parameters=incremental_sync_model.parameters or {},
                        ).eval(config)
                        extracted_parent_state = AirbyteStateMessage(
                            type=AirbyteStateType.STREAM,
                            stream=AirbyteStreamState(
                                stream_descriptor=StreamDescriptor(
                                    name=parent_stream_name, namespace=None
                                ),
                                stream_state=AirbyteStateBlob({cursor_field: cursor_values[0]}),
                            ),
                        )
            return ConnectorStateManager([extracted_parent_state] if extracted_parent_state else [])

        return ConnectorStateManager([])

    @staticmethod
    def create_wait_time_from_header(
        model: WaitTimeFromHeaderModel, config: Config, **kwargs: Any
    ) -> WaitTimeFromHeaderBackoffStrategy:
        return WaitTimeFromHeaderBackoffStrategy(
            header=model.header,
            parameters=model.parameters or {},
            config=config,
            regex=model.regex,
            max_waiting_time_in_seconds=model.max_waiting_time_in_seconds,
        )

    @staticmethod
    def create_wait_time_from_response(
        model: WaitTimeFromResponseModel, config: Config, **kwargs: Any
    ) -> WaitTimeFromResponseBackoffStrategy:
        return WaitTimeFromResponseBackoffStrategy(
            wait_time_in_seconds=model.wait_time_in_seconds,
            parameters=model.parameters or {},
            config=config,
            max_waiting_time_in_seconds=model.max_waiting_time_in_seconds,
        )

    @staticmethod
    def create_wait_until_time_from_header(
        model: WaitUntilTimeFromHeaderModel, config: Config, **kwargs: Any
    ) -> WaitUntilTimeFromHeaderBackoffStrategy:
        return WaitUntilTimeFromHeaderBackoffStrategy(
            header=model.header,
            parameters=model.parameters or {},
            config=config,
            min_wait=model.min_wait,
            regex=model.regex,
            max_waiting_time_in_seconds=model.max_waiting_time_in_seconds,
        )

    def get_message_repository(self) -> MessageRepository:
        return self._message_repository

    def _evaluate_log_level(self, emit_connector_builder_messages: bool) -> Level:
        return Level.DEBUG if emit_connector_builder_messages else Level.INFO

    @staticmethod
    def create_components_mapping_definition(
        model: ComponentMappingDefinitionModel, config: Config, **kwargs: Any
    ) -> ComponentMappingDefinition:
        interpolated_value = InterpolatedString.create(
            model.value, parameters=model.parameters or {}
        )
        field_path = [
            InterpolatedString.create(path, parameters=model.parameters or {})
            for path in model.field_path
        ]
        return ComponentMappingDefinition(
            field_path=field_path,  # type: ignore[arg-type] # field_path can be str and InterpolatedString
            value=interpolated_value,
            value_type=ModelToComponentFactory._json_schema_type_name_to_type(model.value_type),
            create_or_update=model.create_or_update,
            condition=model.condition,
            parameters=model.parameters or {},
        )

    def create_http_components_resolver(
        self, model: HttpComponentsResolverModel, config: Config, stream_name: Optional[str] = None
    ) -> Any:
        partition_router = self._build_stream_slicer_from_partition_router(model.retriever, config)
        retriever = self._create_component_from_model(
            model=model.retriever,
            config=config,
            name=f"{stream_name if stream_name else '__http_components_resolver'}",
            primary_key=None,
            stream_slicer=partition_router,
            partition_router=partition_router,
            transformations=[],
        )

        components_mapping = []
        for component_mapping_definition_model in model.components_mapping:
            if component_mapping_definition_model.condition:
                raise ValueError("`condition` is only supported for     `ConfigComponentsResolver`")
            components_mapping.append(
                self._create_component_from_model(
                    model=component_mapping_definition_model,
                    value_type=ModelToComponentFactory._json_schema_type_name_to_type(
                        component_mapping_definition_model.value_type
                    ),
                    config=config,
                )
            )

        return HttpComponentsResolver(
            retriever=retriever,
            # AsyncRetriever reads records only from the job slices its own slicer yields
            stream_slicer=retriever.stream_slicer
            if isinstance(retriever, AsyncRetriever)
            else partition_router,
            config=config,
            components_mapping=components_mapping,
            parameters=model.parameters or {},
        )

    @staticmethod
    def create_stream_config(
        model: StreamConfigModel, config: Config, **kwargs: Any
    ) -> StreamConfig:
        model_configs_pointer: List[Union[InterpolatedString, str]] = (
            [x for x in model.configs_pointer] if model.configs_pointer else []
        )

        return StreamConfig(
            configs_pointer=model_configs_pointer,
            default_values=model.default_values,
            parameters=model.parameters or {},
        )

    def create_config_components_resolver(
        self,
        model: ConfigComponentsResolverModel,
        config: Config,
    ) -> Any:
        model_stream_configs = (
            model.stream_config if isinstance(model.stream_config, list) else [model.stream_config]
        )

        stream_configs = [
            self._create_component_from_model(
                stream_config, config=config, parameters=model.parameters or {}
            )
            for stream_config in model_stream_configs
        ]

        components_mapping = [
            self._create_component_from_model(
                model=components_mapping_definition_model,
                value_type=ModelToComponentFactory._json_schema_type_name_to_type(
                    components_mapping_definition_model.value_type
                ),
                config=config,
                parameters=model.parameters,
            )
            for components_mapping_definition_model in model.components_mapping
        ]

        return ConfigComponentsResolver(
            stream_configs=stream_configs,
            config=config,
            components_mapping=components_mapping,
            parameters=model.parameters or {},
        )

    def create_parametrized_components_resolver(
        self,
        model: ParametrizedComponentsResolverModel,
        config: Config,
    ) -> ParametrizedComponentsResolver:
        stream_parameters = StreamParametersDefinition(
            list_of_parameters_for_stream=model.stream_parameters.list_of_parameters_for_stream
        )

        components_mapping = []
        for components_mapping_definition_model in model.components_mapping:
            if components_mapping_definition_model.condition:
                raise ValueError("`condition` is only supported for `ConfigComponentsResolver`")
            components_mapping.append(
                self._create_component_from_model(
                    model=components_mapping_definition_model,
                    value_type=ModelToComponentFactory._json_schema_type_name_to_type(
                        components_mapping_definition_model.value_type
                    ),
                    config=config,
                )
            )
        return ParametrizedComponentsResolver(
            stream_parameters=stream_parameters,
            config=config,
            components_mapping=components_mapping,
            parameters=model.parameters or {},
        )

    _UNSUPPORTED_DECODER_ERROR = (
        "Specified decoder of {decoder_type} is not supported for pagination."
        "Please set as `JsonDecoder`, `XmlDecoder`, or a `CompositeRawDecoder` with an inner_parser of `JsonParser` or `GzipParser` instead."
        "If using `GzipParser`, please ensure that the lowest level inner_parser is a `JsonParser`."
    )

    def _is_supported_decoder_for_pagination(self, decoder: Decoder) -> bool:
        if isinstance(decoder, (JsonDecoder, XmlDecoder)):
            return True
        elif isinstance(decoder, CompositeRawDecoder):
            return self._is_supported_parser_for_pagination(decoder.parser)
        else:
            return False

    def _is_supported_parser_for_pagination(self, parser: Parser) -> bool:
        if isinstance(parser, JsonParser):
            return True
        elif isinstance(parser, GzipParser):
            return isinstance(parser.inner_parser, JsonParser)
        else:
            return False

    def create_http_api_budget(
        self, model: HTTPAPIBudgetModel, config: Config, **kwargs: Any
    ) -> HttpAPIBudget:
        policies = [
            self._create_component_from_model(model=policy, config=config)
            for policy in model.policies
        ]

        return HttpAPIBudget(
            policies=policies,
            ratelimit_reset_header=model.ratelimit_reset_header or "ratelimit-reset",
            ratelimit_remaining_header=model.ratelimit_remaining_header or "ratelimit-remaining",
            status_codes_for_ratelimit_hit=model.status_codes_for_ratelimit_hit or [429],
        )

    def create_fixed_window_call_rate_policy(
        self, model: FixedWindowCallRatePolicyModel, config: Config, **kwargs: Any
    ) -> FixedWindowCallRatePolicy:
        matchers = [
            self._create_component_from_model(model=matcher, config=config)
            for matcher in model.matchers
        ]

        # Set the initial reset timestamp to 10 days from now.
        # This value will be updated by the first request.
        return FixedWindowCallRatePolicy(
            next_reset_ts=datetime.datetime.now() + datetime.timedelta(days=10),
            period=parse_duration(model.period),
            call_limit=model.call_limit,
            matchers=matchers,
        )

    def create_file_uploader(
        self, model: FileUploaderModel, config: Config, **kwargs: Any
    ) -> FileUploader:
        self._reject_reduce_page_size_action(model.requester, "requester of a `file_uploader`")
        self._reject_split_request_window_action(model.requester, "requester of a `file_uploader`")
        name = "File Uploader"
        requester = self._create_component_from_model(
            model=model.requester,
            config=config,
            name=name,
            **kwargs,
        )
        download_target_extractor = self._create_component_from_model(
            model=model.download_target_extractor,
            config=config,
            name=name,
            **kwargs,
        )
        emit_connector_builder_messages = self._emit_connector_builder_messages
        max_file_size_bytes = model.max_file_size_bytes or DEFAULT_MAX_FILE_SIZE_BYTES
        if emit_connector_builder_messages:
            max_file_size_bytes = min(max_file_size_bytes, BUILDER_MAX_FILE_SIZE_BYTES)
        file_uploader = DefaultFileUploader(
            requester=requester,
            download_target_extractor=download_target_extractor,
            config=config,
            file_writer=NoopFileWriter()
            if emit_connector_builder_messages
            else LocalFileSystemFileWriter(),
            parameters=model.parameters or {},
            filename_extractor=model.filename_extractor if model.filename_extractor else None,
            max_file_size_bytes=max_file_size_bytes,
            allowed_extensions=model.allowed_extensions,
            allowed_content_types=model.allowed_content_types,
        )

        return (
            ConnectorBuilderFileUploader(file_uploader)
            if emit_connector_builder_messages
            else file_uploader
        )

    def create_moving_window_call_rate_policy(
        self, model: MovingWindowCallRatePolicyModel, config: Config, **kwargs: Any
    ) -> MovingWindowCallRatePolicy:
        rates = [
            self._create_component_from_model(model=rate, config=config) for rate in model.rates
        ]
        matchers = [
            self._create_component_from_model(model=matcher, config=config)
            for matcher in model.matchers
        ]
        return MovingWindowCallRatePolicy(
            rates=rates,
            matchers=matchers,
        )

    def create_unlimited_call_rate_policy(
        self, model: UnlimitedCallRatePolicyModel, config: Config, **kwargs: Any
    ) -> UnlimitedCallRatePolicy:
        matchers = [
            self._create_component_from_model(model=matcher, config=config)
            for matcher in model.matchers
        ]

        return UnlimitedCallRatePolicy(
            matchers=matchers,
        )

    def create_rate(self, model: RateModel, config: Config, **kwargs: Any) -> Rate:
        interpolated_limit = InterpolatedString.create(str(model.limit), parameters={})
        return Rate(
            limit=int(interpolated_limit.eval(config=config)),
            interval=parse_duration(model.interval),
        )

    def create_http_request_matcher(
        self, model: HttpRequestRegexMatcherModel, config: Config, **kwargs: Any
    ) -> HttpRequestRegexMatcher:
        weight = model.weight
        if weight is not None:
            if isinstance(weight, str):
                weight = int(InterpolatedString.create(weight, parameters={}).eval(config))
            else:
                weight = int(weight)
            if weight < 1:
                raise ValueError(f"weight must be >= 1, got {weight}")
        return HttpRequestRegexMatcher(
            method=model.method,
            url_base=model.url_base,
            url_path_pattern=model.url_path_pattern,
            params=model.params,
            headers=model.headers,
            weight=weight,
        )

    def create_rate_limited_multiple_token_authenticator(
        self,
        model: RateLimitedMultipleTokenAuthenticatorModel,
        config: Config,
        **kwargs: Any,
    ) -> RateLimitedMultipleTokenAuthenticator:
        if (model.tokens is None) == (model.credentials is None):
            raise ValueError(
                "RateLimitedMultipleTokenAuthenticator requires exactly one of `tokens` or `credentials`"
            )
        credential_entries: List[Tuple[str, Config]] = []
        credentials_error: Optional[str] = None
        credentials_error_detail: Optional[str] = None
        credentials_cache_key: Optional[Dict[str, Any]] = None
        if model.credentials is not None:
            self._validate_credential_set_definition(model)
            tokens: List[str] = []
            (
                credential_entries,
                credentials_error,
                credentials_error_detail,
                credentials_cache_key,
            ) = self._resolve_credential_set(model.credentials, config)
        elif isinstance(model.tokens, str):
            tokens_value = InterpolatedString.create(model.tokens, parameters={}).eval(config)
            delimiter = model.token_delimiter or ","
            tokens = [
                token.strip() for token in str(tokens_value).split(delimiter) if token.strip()
            ]
        else:
            tokens = [
                token_value
                for token in model.tokens or []
                if (
                    token_value := str(
                        InterpolatedString.create(token, parameters={}).eval(config)
                    ).strip()
                )
            ]

        quota_specs = [
            {
                "name": quota_model.name,
                "remaining_path": quota_model.remaining_path,
                "reset_path": quota_model.reset_path,
                "limit_path": quota_model.limit_path,
                "remaining_header": quota_model.remaining_header,
                "reset_header": quota_model.reset_header,
                "limit_header": quota_model.limit_header,
                # Normalize the same way as the runtime TokenQuota below, so an omitted field
                # and an explicit `[]` key identically and keep sharing one set of counters.
                "exhaustion_status_codes": quota_model.exhaustion_status_codes or [],
                "matchers": [
                    {
                        "method": matcher_model.method,
                        "url_base": matcher_model.url_base,
                        "url_path_pattern": matcher_model.url_path_pattern,
                        "params": matcher_model.params,
                        "headers": matcher_model.headers,
                        "weight": matcher_model.weight,
                    }
                    for matcher_model in quota_model.matchers or []
                ],
            }
            for quota_model in model.quotas
        ]

        quota_status_url = str(
            InterpolatedString.create(model.quota_status_source.url, parameters={}).eval(config)
        )
        quota_status_http_method = (
            model.quota_status_source.http_method.value
            if model.quota_status_source.http_method
            else "GET"
        )
        quota_status_headers = {
            key: str(InterpolatedString.create(value, parameters={}).eval(config))
            for key, value in (model.quota_status_source.request_headers or {}).items()
        }
        # Normalize the same way as the quota specs above, so an omitted field and an explicit
        # `[]` key identically and keep sharing one set of counters. Deduplicated as well as
        # sorted, because the runtime turns this into a set: without it `[404]` and `[404, 404]`
        # would key differently and stop sharing counters while behaving identically.
        quota_status_unavailable_status_codes = sorted(
            set(model.quota_status_source.unavailable_status_codes or [])
        )
        auth_method = model.auth_method or "Bearer"
        header = model.header or "Authorization"
        max_wait_time_str = str(
            InterpolatedString.create(model.max_wait_time or "PT2H", parameters={}).eval(config)
        )
        max_wait_time = parse_duration(max_wait_time_str)
        if not isinstance(max_wait_time, datetime.timedelta):
            raise ValueError(
                f"max_wait_time must be a fixed-length ISO 8601 duration (e.g. 'PT2H'); "
                f"calendar-unit durations like '{max_wait_time_str}' are not supported"
            )
        budget_reserve_fraction = (
            model.budget_reserve_fraction if model.budget_reserve_fraction is not None else 0.1
        )
        budget_min_reserve = (
            model.budget_min_reserve if model.budget_min_reserve is not None else 50
        )

        # Reuse the same instance for identical definitions so that all streams share the
        # same token quota counters (similar to how api_budget is shared). The key is built
        # from the resolved constructor arguments rather than the raw model so that
        # stream-specific `$parameters` propagated onto the model (and its nested components)
        # cannot break instance sharing.
        cache_key_fields: Dict[str, Any] = {
            "tokens": tokens,
            "quotas": quota_specs,
            "quota_status_url": quota_status_url,
            "quota_status_http_method": quota_status_http_method,
            "quota_status_headers": quota_status_headers,
            "quota_status_unavailable_status_codes": quota_status_unavailable_status_codes,
            "auth_method": auth_method,
            "header": header,
            "max_wait_time": max_wait_time.total_seconds(),
            "budget_reserve_fraction": budget_reserve_fraction,
            "budget_min_reserve": budget_min_reserve,
        }
        if credentials_cache_key is not None:
            # Only added for `credentials`, so a `tokens` definition keys exactly as before.
            cache_key_fields["credentials"] = credentials_cache_key
        cache_key = json.dumps(cache_key_fields, sort_keys=True)
        if cache_key in self._rate_limited_authenticators:
            return self._rate_limited_authenticators[cache_key]
        if credentials_cache_key is not None:
            self._warn_if_credentials_are_split(quota_specs, credentials_cache_key)

        credentials: Optional[List[RotatingCredential]] = None
        if model.credentials is not None:
            credential_authenticator_model = model.credentials.authenticator
            credentials = [
                RotatingCredential(
                    key=key,
                    authenticator=self._create_component_from_model(
                        model=credential_authenticator_model,
                        config=credential_config,
                        name=f"{kwargs.get('name') or 'rate_limited'}_credential_{index}",
                    ),
                )
                for index, (key, credential_config) in enumerate(credential_entries)
            ]

        quotas = [
            TokenQuota(
                name=quota_model.name,
                remaining_path=quota_model.remaining_path,
                reset_path=quota_model.reset_path,
                limit_path=quota_model.limit_path,
                remaining_header=quota_model.remaining_header,
                reset_header=quota_model.reset_header,
                limit_header=quota_model.limit_header,
                exhaustion_status_codes=quota_model.exhaustion_status_codes or [],
                matchers=[
                    self.create_http_request_matcher(matcher_model, config)
                    for matcher_model in quota_model.matchers or []
                ],
            )
            for quota_model in model.quotas
        ]

        authenticator = RateLimitedMultipleTokenAuthenticator(
            tokens=tokens,
            quotas=quotas,
            quota_status_url=quota_status_url,
            quota_status_http_method=quota_status_http_method,
            quota_status_headers=quota_status_headers,
            quota_status_unavailable_status_codes=quota_status_unavailable_status_codes,
            auth_method=auth_method,
            header=header,
            max_wait_time=max_wait_time,
            budget_reserve_fraction=budget_reserve_fraction,
            budget_min_reserve=budget_min_reserve,
            credentials=credentials,
            credentials_error=credentials_error,
            credentials_error_detail=credentials_error_detail,
            deadline=self._builder_request_deadline,
        )
        self._rate_limited_authenticators[cache_key] = authenticator
        return authenticator

    # Interpolation name under which each credential's item is visible to its authenticator.
    _CREDENTIAL_CONFIG_KEY = "credential"

    @staticmethod
    def _validate_credential_set_definition(
        model: RateLimitedMultipleTokenAuthenticatorModel,
    ) -> None:
        """Reject manifest-author mistakes in a `credentials` definition, without any network call."""
        assert model.credentials is not None
        # Compared with the defaults rather than `__fields_set__`, which also lists defaults when a
        # model has been round-tripped through `.dict()`.
        defaults = {"auth_method": "Bearer", "header": "Authorization", "token_delimiter": ","}
        ignored = sorted(
            field
            for field, default in defaults.items()
            if getattr(model, field) not in (None, default)
        )
        if ignored:
            raise ValueError(
                f"RateLimitedMultipleTokenAuthenticator does not use {', '.join(ignored)} with "
                "`credentials`: each credential's authenticator decides how its token is injected"
            )
        authenticator = model.credentials.authenticator
        if not authenticator.expiration_duration:
            # Without it the session token is fetched for every request, so each request carries
            # a new header value and responses can no longer be traced back to their credential.
            raise ValueError(
                "The `CredentialSet` authenticator needs an `expiration_duration`, so that each "
                "credential keeps its session token between requests"
            )
        request_authentication = authenticator.request_authentication
        if request_authentication.type == "ApiKey":
            inject_into = request_authentication.inject_into.inject_into
            if getattr(inject_into, "value", inject_into) != "header":
                raise ValueError(
                    "The `CredentialSet` authenticator must inject its token into a request header; "
                    f"got `{getattr(inject_into, 'value', inject_into)}`"
                )

    def _resolve_credential_set(
        self, model: CredentialSetModel, config: Config
    ) -> Tuple[List[Tuple[str, Config]], Optional[str], Optional[str], Dict[str, Any]]:
        """Evaluate a `CredentialSet` into (key, per-credential config) pairs without building anything.

        Problems with the user-provided list are returned as an error message rather than raised,
        so the authenticator can report them at first use: a `SelectiveAuthenticator` builds every
        branch up front, including the ones the config does not select. An expression that could
        not be evaluated is also returned as a detail for the internal message, since it may be a
        mistake in the manifest rather than in the config.

        The returned cache-key fragment identifies the credentials by key and by a hash of each
        item, never by the item itself, which usually holds secrets.
        """
        error: Optional[str] = None
        error_detail: Optional[str] = None
        items_value: Any = model.items
        if isinstance(items_value, str):
            try:
                items_value = InterpolatedString.create(items_value, parameters={}).eval(config)
            except UndefinedError as exception:
                # `config['credentials']['accounts']` with no `credentials` object in the config.
                items_value = None
                error_detail = f"`items` {model.items!r} could not be evaluated: {exception}"

        items: List[Mapping[str, Any]] = []
        if items_value in (None, ""):
            items = []
        elif isinstance(items_value, list) and all(
            isinstance(item, Mapping) for item in items_value
        ):
            items = items_value
        else:
            error = "The credentials must be a list of objects."

        entries: List[Tuple[str, Config]] = []
        for index, item in enumerate(items):
            credential_config = {**config, self._CREDENTIAL_CONFIG_KEY: item}
            if model.key:
                # `valid_types=(str,)` keeps an id such as "1_000" or "1e3" from being read as a
                # number, which would make distinct ids collide.
                try:
                    key_value = InterpolatedString.create(model.key, parameters={}).eval(
                        credential_config, valid_types=(str,)
                    )
                except UndefinedError as exception:
                    # A nested path such as `config['credential']['meta']['id']` on an item
                    # without `meta`: reported below as a credential with no identifier.
                    key_value = None
                    if error_detail is None:
                        error_detail = (
                            f"`key` {model.key!r} could not be evaluated for the credential "
                            f"at position {index + 1}: {exception}"
                        )
                key = "" if key_value is None else str(key_value).strip()
            else:
                key = str(index)
            if not key and error is None:
                error = f"The credential at position {index + 1} has no identifier."
            entries.append((key, credential_config))

        cache_key = {
            "items": [
                {
                    "key": key,
                    "item_sha256": hashlib.sha256(
                        json.dumps(
                            credential_config[self._CREDENTIAL_CONFIG_KEY],
                            sort_keys=True,
                            default=str,
                        ).encode()
                    ).hexdigest(),
                }
                for key, credential_config in entries
            ],
            "authenticator": self._credential_authenticator_cache_key(model.authenticator),
            # The login also interpolates config outside the credential's item (`api_url`, a
            # tenant). Every stream of a source gets the same config, so this keeps sharing.
            "config_sha256": hashlib.sha256(
                json.dumps(config, sort_keys=True, default=str).encode()
            ).hexdigest(),
            "error": error,
        }
        return entries, error, error_detail, cache_key

    def _warn_if_credentials_are_split(
        self, quota_specs: Sequence[Mapping[str, Any]], credentials_cache_key: Mapping[str, Any]
    ) -> None:
        """Warn once when the same credentials get a second instance, with its own quota counters.

        That happens when the authenticator's definition differs between streams: its login
        interpolates `parameters` or contains a custom component, or a stream's `$parameters`
        fill its quota-status request. Each instance then logs in separately and spends the same
        server-side budget without seeing the others' requests. The credentials are identified by
        their keys, items, config and quota pools, whatever else differs.
        """
        if not credentials_cache_key["items"] or credentials_cache_key["error"] is not None:
            # An unusable credential list, e.g. a `SelectiveAuthenticator` branch the config does
            # not select: there is nothing to log in with, so nothing is split.
            return
        identity = json.dumps(
            {
                "quotas": quota_specs,
                "credentials": {
                    name: value
                    for name, value in credentials_cache_key.items()
                    if name != "authenticator"
                },
            },
            sort_keys=True,
        )
        warned = self._rate_limited_credential_identities.get(identity)
        if warned is None:
            self._rate_limited_credential_identities[identity] = False
            return
        if warned:
            return
        self._rate_limited_credential_identities[identity] = True
        keys = [item["key"] for item in credentials_cache_key["items"]]
        LOGGER.warning(
            "The credentials %s of a RateLimitedMultipleTokenAuthenticator are used by more than "
            "one instance, because the authenticator differs between streams: for example its "
            "login interpolates `parameters` or contains a custom component, or a stream's "
            "`$parameters` fill its quota-status request. Each instance keeps its own quota "
            "counters and logs in separately.",
            keys,
        )

    @classmethod
    def _reads_parameters(cls, value: Any) -> bool:
        """Whether a Jinja template in `value`, a key or a value at any depth, reads `parameters`.

        Asks Jinja which variables each template uses, so an expression such as
        `{{ {'a': '/a'}[parameters['name']] }}` counts too. A template that does not parse counts
        as reading them: keying it by its parameters only costs sharing.
        """
        if isinstance(value, str):
            if "{{" not in value and "{%" not in value:
                return False
            try:
                return "parameters" in JinjaInterpolation._find_undeclared_variables(value)
            except TemplateSyntaxError:
                return True
        if isinstance(value, Mapping):
            return any(
                cls._reads_parameters(k) or cls._reads_parameters(v) for k, v in value.items()
            )
        if isinstance(value, list):
            return any(cls._reads_parameters(item) for item in value)
        return False

    @classmethod
    def _credential_authenticator_cache_key(cls, model: BaseModel) -> Any:
        """The credential authenticator's definition, minus what differs per stream without effect.

        `$parameters` propagation copies each stream's `$parameters` onto every nested component
        as the component's own `$parameters`. Under `CredentialSet.authenticator` it fills no
        fields with them (`STREAM_INDEPENDENT_FIELDS`), so a stream's `url` or `primary_key` does
        not end up in the login. The key keeps only declared fields without `$parameters`, and
        streams with the same definition share one instance. Two things do depend on the
        parameters, and are keyed with them:
        - a definition that interpolates `parameters`: each set of parameters gets its own instance;
        - a custom component (`class_name`), which receives its `$parameters` and every extra its
          class accepts. It is keyed with all of them, since which ones it reads is only known
          from its class, and importing that is left to `create_custom_component`. A login with a
          custom component therefore gets an instance per stream rather than a shared one.
        """
        declared = cls._declared_fields(model, keep_parameters=False)
        if cls._reads_parameters(declared):
            return cls._declared_fields(model, keep_parameters=True)
        return declared

    @classmethod
    def _declared_fields(cls, value: Any, keep_parameters: bool) -> Any:
        """A JSON-able view of a model tree that holds only the fields its models declare.

        A custom component is the exception: it is kept whole, extras and `$parameters` included.
        """
        if isinstance(value, BaseModel):
            is_custom = "class_name" in value.__fields__
            keep_own_parameters = keep_parameters or is_custom
            fields = {}
            for field_name, field in value.__fields__.items():
                field_value = getattr(value, field_name)
                if field_value is None:
                    continue
                if field_name == "parameters" and not keep_own_parameters:
                    continue
                fields[field.alias] = cls._declared_fields(field_value, keep_own_parameters)
            if is_custom:
                for extra_name, extra_value in value.__dict__.items():
                    if extra_name in value.__fields__ or extra_name.startswith("_"):
                        continue
                    fields[extra_name] = cls._declared_fields(extra_value, keep_own_parameters)
            return fields
        if isinstance(value, Mapping):
            return {
                str(key): cls._declared_fields(item, keep_parameters) for key, item in value.items()
            }
        if isinstance(value, (list, tuple)):
            return [cls._declared_fields(item, keep_parameters) for item in value]
        if isinstance(value, Enum):
            return value.value
        return value

    def set_api_budget(self, component_definition: ComponentDefinition, config: Config) -> None:
        self._api_budget = self.create_component(
            model_type=HTTPAPIBudgetModel, component_definition=component_definition, config=config
        )

    def create_grouping_partition_router(
        self,
        model: GroupingPartitionRouterModel,
        config: Config,
        *,
        stream_name: str,
        **kwargs: Any,
    ) -> GroupingPartitionRouter:
        underlying_router = self._create_component_from_model(
            model=model.underlying_partition_router,
            config=config,
            stream_name=stream_name,
            **kwargs,
        )
        if model.group_size < 1:
            raise ValueError(f"Group size must be greater than 0, got {model.group_size}")

        # Request options in underlying partition routers are not supported for GroupingPartitionRouter
        # because they are specific to individual partitions and cannot be aggregated or handled
        # when grouping, potentially leading to incorrect API calls. Any request customization
        # should be managed at the stream level through the requester's configuration.
        if isinstance(underlying_router, SubstreamPartitionRouter):
            if any(
                parent_config.request_option
                for parent_config in underlying_router.parent_stream_configs
            ):
                raise ValueError("Request options are not supported for GroupingPartitionRouter.")

        if isinstance(underlying_router, ListPartitionRouter):
            if underlying_router.request_option:
                raise ValueError("Request options are not supported for GroupingPartitionRouter.")

        return GroupingPartitionRouter(
            group_size=model.group_size,
            underlying_partition_router=underlying_router,
            deduplicate=model.deduplicate if model.deduplicate is not None else True,
            config=config,
        )

    def create_union_partition_router(
        self,
        model: UnionPartitionRouterModel,
        config: Config,
        *,
        stream_name: str,
        **kwargs: Any,
    ) -> UnionPartitionRouter:
        # The schema enforces minItems: 2 for manifests; this guard covers construction paths
        # that bypass JSON-schema validation (the generated model carries no min_items constraint).
        if len(model.partition_routers) < 2:
            raise ValueError(
                f"UnionPartitionRouter for stream {stream_name} needs at least 2 child partition routers"
            )

        partition_routers = [
            self._create_component_from_model(
                model=child,
                config=config,
                stream_name=stream_name,
                **kwargs,
            )
            for child in model.partition_routers
        ]

        # partition_field depends only on config/parameters, so it is evaluated once at build
        # time; the runtime component always receives a plain string.
        partition_field = InterpolatedString.create(
            model.partition_field, parameters=model.parameters or {}
        ).eval(config)

        # Fail fast at build time when a built-in child router is statically known to emit a
        # partition field different from the union's. CustomPartitionRouter children are opaque
        # and can only be validated at runtime.
        for child_model in model.partition_routers:
            child_partition_fields: List[str] = []
            if isinstance(child_model, ListPartitionRouterModel):
                child_partition_fields.append(
                    InterpolatedString.create(
                        child_model.cursor_field, parameters=child_model.parameters or {}
                    ).eval(config)
                )
            elif isinstance(child_model, SubstreamPartitionRouterModel):
                for parent_stream_config in child_model.parent_stream_configs:
                    child_partition_fields.append(
                        InterpolatedString.create(
                            parent_stream_config.partition_field,
                            parameters=parent_stream_config.parameters
                            or child_model.parameters
                            or {},
                        ).eval(config)
                    )
            elif isinstance(child_model, UnionPartitionRouterModel):
                child_partition_fields.append(
                    InterpolatedString.create(
                        child_model.partition_field, parameters=child_model.parameters or {}
                    ).eval(config)
                )
            for child_partition_field in child_partition_fields:
                if child_partition_field != partition_field:
                    raise ValueError(
                        f"UnionPartitionRouter expects all child partition routers to emit the "
                        f"partition field '{partition_field}', but a "
                        f"{child_model.type} child emits '{child_partition_field}'."
                    )

        # A union slice comes from exactly one child partition router, so request options
        # declared on children cannot be applied consistently to requests built from the
        # normalized union slices. Partition values should be consumed via interpolation
        # (e.g. stream_partition) instead. Note that this validation only covers built-in
        # router types; CustomPartitionRouter children are opaque, so any request options
        # they implement internally cannot be detected or rejected here.
        for router in partition_routers:
            if isinstance(router, SubstreamPartitionRouter):
                if any(
                    parent_config.request_option for parent_config in router.parent_stream_configs
                ):
                    raise ValueError("Request options are not supported for UnionPartitionRouter.")
            if isinstance(router, ListPartitionRouter) and router.request_option:
                raise ValueError("Request options are not supported for UnionPartitionRouter.")

        return UnionPartitionRouter(
            partition_routers=partition_routers,
            partition_field=partition_field,
            parameters=model.parameters or {},
        )

    def _ensure_query_properties_to_model(
        self, requester: Union[HttpRequesterModel, CustomRequesterModel]
    ) -> None:
        """
        For some reason, it seems like CustomRequesterModel request_parameters stays as dictionaries which means that
        the other conditions relying on it being QueryPropertiesModel instead of a dict fail. Here, we migrate them to
        proper model.
        """
        if not hasattr(requester, "request_parameters"):
            return

        request_parameters = requester.request_parameters
        if request_parameters and isinstance(request_parameters, Dict):
            for request_parameter_key in request_parameters.keys():
                request_parameter = request_parameters[request_parameter_key]
                if (
                    isinstance(request_parameter, Dict)
                    and request_parameter.get("type") == "QueryProperties"
                ):
                    request_parameters[request_parameter_key] = QueryPropertiesModel.parse_obj(
                        request_parameter
                    )

    def _get_catalog_defined_cursor_field(
        self, stream_name: str, allow_catalog_defined_cursor_field: bool
    ) -> Optional[CursorField]:
        if not allow_catalog_defined_cursor_field:
            return None

        configured_stream = self._stream_name_to_configured_stream.get(stream_name)

        # Depending on the operation is being performed, there may not be a configured stream yet. In this
        # case we return None which will then use the default cursor field defined on the cursor model.
        # We also treat cursor_field: [""] (list with empty string) as no cursor field, since this can
        # occur when the platform serializes "no cursor configured" streams incorrectly.
        if (
            not configured_stream
            or not configured_stream.cursor_field
            or not configured_stream.cursor_field[0]
        ):
            return None
        elif len(configured_stream.cursor_field) > 1:
            raise ValueError(
                f"The `{stream_name}` stream does not support nested cursor_field. Please specify only a single cursor_field for the stream in the configured catalog."
            )
        else:
            return CursorField(
                cursor_field_key=configured_stream.cursor_field[0],
                supports_catalog_defined_cursor_field=allow_catalog_defined_cursor_field,
            )
