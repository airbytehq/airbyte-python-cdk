# CDK Migration Guide

### The in-process Standard Tests build sources whose constructor requires `catalog`, `config` and `state`

Previously the in-process Standard Tests (`SourceTestSuiteBase`, which `airbyte-cdk connector test` and the suite from `create_connector_test_suite()` use) called the connector class with no arguments. Python sources built on `YamlDeclarativeSource`, `FileBasedSource` or `ConcurrentSourceAdapter` require `catalog`, `config` and `state`, so every test failed with a `TypeError` before reaching the connector. `create_connector()` now passes the arguments the class or factory requires: `config` receives the scenario's config (an empty dict when the scenario has none, for example for `spec`), and `catalog` and `state` receive `None`, as the connector's `run.py` passes them when it launches without a catalog or state. A class or factory with an optional `config` also receives the scenario's config, when the scenario has one, since `run.py` passes `--config`. When the class or factory accepts `catalog`, `config` or `state`, required or optional, its `read` is done by a source built with the catalog, state and config file of the `read` command, as `run.py` builds it: a file-based source takes its stream schemas from the catalog it is built with, and a declarative Python source whose constructor takes an optional `config` evaluates that config in its components when it is built. A class that requires any other argument (a `FileBasedSource` used directly also needs `stream_reader` and `spec_class`) fails with a `TypeError` that names the argument.

No action is needed for connectors whose constructor takes no required arguments. A connector that worked around the old behaviour by overriding `create_connector()` in its own test suite can drop the override once it pins this release, unless the source needs more than `catalog`, `config` and `state`. A source whose constructor requires other arguments keeps overriding `create_connector()`, or exports a factory function under the connector class name.

A Python source built on `ConcurrentDeclarativeSource` (for example through `YamlDeclarativeSource`) reads only the state it is built with. For a suite that inherits `create_connector()`:

- `test_read_from_future_state` runs when the class or factory accepts `state`, since the source that reads is built with the read's state. When it does not, the test still fails with a message saying the source is built without the read's state.
- `test_basic_read` moves its cursor state hooks to the source that reads, so every cursor state check runs, the checkpoint check included (see "`test_basic_read` checks the cursor state of a declarative source" below).

### The manifest server rejects requests when `AB_JWT_SIGNATURE_SECRET` is unset

The manifest server's `/v1/manifest/*` routes used to accept every request when `AB_JWT_SIGNATURE_SECRET` was unset or blank. They now return `503`. Set `AB_JWT_SIGNATURE_SECRET` to the secret its callers sign tokens with, or, for local development only, set `AIRBYTE_MANIFEST_SERVER_ALLOW_UNAUTHENTICATED=true` to keep running without authentication. The secret is used exactly as set, including any surrounding whitespace.

### `test_basic_read` checks the cursor state of a declarative source

For a `ConcurrentDeclarativeSource` (manifest-only connectors and Python sources built on one), `test_basic_read` now checks the cursor state its read emits, without another read. The declarative factory builds the same cursor whatever sync mode the catalog configures, so the full-refresh read emits the state an incremental sync would. A config listed under `basic_read` fails when:

- a record emitted after a state message lies below the point a sync resumed from that state would start at, and no copy of it (same primary key, cursor value at least as high) was emitted before the state message. A sync that fails after that state message would never read the record. This happens when records carry a cursor value past the end of the slice that returned them, for example when the API filters on another field than the cursor field, or when a record dated in the future moves the state past the end of the cursor. A record whose cursor value lies before the start of the slice that returned it is not flagged when a resumed sync requests that slice again, unless the stream sets `is_client_side_incremental`, which drops records by cursor value. For a `StateDelegatingStream`, each state message is resumed with the stream it selects: a state older than `api_retention_period` reruns `full_refresh_stream` from the start, so it flags nothing. When the records of a stream cannot be matched to the slices of the read, its checkpoints are not checked, and a `CursorStateWarning` says so;
- the final state of a `ConcurrentCursor` stream has no cursor value, one the cursor cannot parse, or one behind its newest record, at the precision of the cursor's `datetime_format`;
- the final per-partition state is malformed: `use_global_cursor` is not true although the manifest sets `global_substream_cursor`, a `states` entry has no partition or no cursor value, entries of the same parent stream use different partition keys, the global `state` has no cursor value, or `lookback_window` is not a whole number of seconds between 0 and the read's duration;
- the final per-partition state has no `parent_state` for a parent read with `incremental_dependency: true`;
- a partition of a `ListPartitionRouter` has no `states` entry;
- the source cannot build its streams from its own final state (it raises, sends an HTTP request while building, or loads fewer partitions than the state holds).

Records without a cursor value the cursor can parse are reported as a `CursorStateWarning`, which does not fail the test.

To check more checkpoints, the suite lifts the per-partition state throttle during the read of a config whose cursor state it checks: it emits per-partition state at more partition closes than a sync does (all of the first 100, then fewer, at most 300 per stream), only for streams whose cursor has a `step`. A config that sets `validate_state_messages: false`, or that is not listed under `basic_read`, reads with the production throttle. `ConcurrentPerPartitionCursor` now reads the throttle interval from the class attribute `STATE_EMIT_INTERVAL_SECONDS` (600 seconds, as before).

Streams without a `ConcurrentCursor` or `ConcurrentPerPartitionCursor` (no cursor, `FinalStateCursor`, custom or file-based cursors), sources that are not a `ConcurrentDeclarativeSource`, and the Docker read (`test_docker_image_build_and_read`) are not checked. A suite whose `read` runs on another instance of the source than the one `create_connector` returns gets every check except the checkpoint check; for a `ConcurrentCursor` stream with a `step`, a `CursorStateWarning` says so. A suite that inherits `create_connector` from `ConnectorTestSuiteBase` gets every check: when its `read` builds another source for the command, the hooks move to that source. Failure messages name streams, fields, partition keys and counts, never record or state values.

Migration steps:

- A config whose read fails these checks shows a cursor that loses or re-reads data in production. Fix the manifest: align the cursor field with the field the API filters on, add a `lookback_window`, or fix the partition router or parent stream.
- To skip the checks for one config, set `validate_state_messages: false` (with a reason) in its `basic_read` entry of `acceptance-test-config.yml`. This also skips the per-stream state message check of 7.42.0.
- To make the `CursorStateWarning` problems fail the test, run with `-W error::airbyte_cdk.test.standard_tests.CursorStateWarning`.

This release adds structural lints to the spec tests (`test_spec` and `test_docker_image_build_and_spec`), ported from the spec checks of the Connector Acceptance Tests (CAT). They run on the spec that `spec` emits, need no credentials, and report every problem with the JSON pointer of the place in the spec, never a value. The release is a minor one, since only the test harness changes. The monorepo connectors whose CI runs the CDK spec tests and that failed an enforced lint were fixed before this release, with these known exceptions:

- `destination-timeplus` fails `additionalProperties is true`. It is archived and disabled in both registries, so nobody ships it. Its tests fail only when a pull request edits it.
- `source-mssql` (Java) fails `additionalProperties is true`: it emits a map property whose `additionalProperties` is a schema. It fails the `airbyte-cdk image test` step of airbyte's Dockerfile Tests workflow, which runs only when a pull request changes the Java connector Dockerfiles.
- `source-tplcentral` fails `additionalProperties is true` until its spec fix merges. Its legacy top-level `tests:` layout in `acceptance-test-config.yml` fails test collection, so the lints do not run on it until that config is converted.

### Enforced spec lints

The spec tests now fail when the emitted spec breaks one of these rules. Each failure names the lint, its rule and the pointer of every problem, and links the [connector specification reference](https://docs.airbyte.com/platform/connector-development/connector-specification-reference).

| Lint | Rule | How to fix it |
|---|---|---|
| valid JSON Schema | `connectionSpecification` is valid against the meta-schema of the draft it declares in `$schema`, draft 7 by default. | Fix the reported keyword, such as a `type` that is not a JSON Schema type or a `required` that is not a list. |
| refs resolved | The emitted spec contains no `$ref`, in `connectionSpecification` or `advanced_auth`. | Emit the spec with every reference resolved (pydantic: resolve `$defs` before emitting it). |
| additionalProperties is true | `additionalProperties` is `true` wherever it is set. With `false` or a schema, removing a property later invalidates every saved config that sets it. | Set it to `true`, or remove it. Relaxing `false` to `true` is backward compatible. |
| oneOf usage | A schema with `oneOf` is `type: object`, every variant has `properties`, and the variants share exactly one discriminator: a property that sets `const` in every variant or, failing that, a single-item `enum` with that item as `default`. A `const` discriminator may set `default` and `enum` only to its `const`, and no two variants share a discriminator value. | Add a shared `const` property, such as `auth_type`, to each variant. |
| enum usage | An `enum` does not list the same value twice. | Remove the duplicate. |
| array items | An array's `items` is one schema, of type `object`, `string`, `number` or `integer` (a single type, not a list such as `[string, null]`), or with an `enum`. | Change the item type. |
| property types | A property whose `type` is a list holds one type, or one type followed by `null`. The setup form renders the first type only. | Reorder `[null, string]` to `[string, null]`. |
| display_type | `display_type` is set only on a field with `oneOf` variants, to `dropdown` or `radio`. | Remove it or fix its value. |
| duplicate order | No two properties of one object (and one `group`) share an `order`. | Give each property a unique `order`. `order` is an annotation, so changing it is backward compatible. |
| nested group | `group` is set only on top-level properties. | Move the `group` to the top-level property. |
| OAuth config paths | `advanced_auth.predicate_key` and every `path_in_connector_config` in `oauth_config_specification` name a property of `connectionSpecification` (through `oneOf` variants; `[]` for array items). | Fix the path, or add the property. |

### Advisory spec lints

These lints are reported as a `SpecLintWarning` and do not fail the test yet; a later release will enforce them:

- **forbidden keywords**: the spec uses a keyword the setup form cannot render: `not`, `anyOf`, `allOf`, `patternProperties`, `prefixItems`, `if`, `then`, `else`, `dependentSchemas` or `dependentRequired`. Pydantic emits `allOf` for a field typed as an enum and `anyOf` for an `Optional` field (pydantic v2); inline the referenced schema. For an `Optional` field, replace `anyOf: [X, {type: null}]` with `X`'s keywords on the property and a `type` that lists `X`'s type followed by `null`, for example `type: [string, "null"]`. Keep the `null`: dropping it rejects every saved config that sets the field to `null`.
- **object not empty**: a nested `type: object` declares no `properties` and no `oneOf`, so the setup form shows nothing for it. Declare its properties, or remove it.

To make the warnings fail the test now, run `airbyte-cdk connector test --pytest-arg=-Werror::airbyte_cdk.test.standard_tests.SpecLintWarning`, or pass `-W error::airbyte_cdk.test.standard_tests.SpecLintWarning` to `pytest`.

### CAT spec checks that are not ported

- `test_date_pattern` (CAT only warned) is dropped: it asked for `MM-DD-YYYY` on `format: date` fields, which contradicts the setup form's date picker, and adding a `pattern` narrows the accepted configs.
- `test_date_format` and `test_oauth_is_default_method` are handed to the connector QA checks (`airbyte-ops local connector qa`): each has a known violator that cannot be fixed compatibly or chose its default deliberately, so it needs a per-connector exception that the standard tests do not offer.
- `test_image_labels` and `test_image_environment_variables` are dropped: `airbyte-cdk image build` sets the `io.airbyte.name` and `io.airbyte.version` labels from `metadata.yaml`, and the shared connector Dockerfiles set `AIRBYTE_ENTRYPOINT` to the entrypoint, so a connector cannot get them wrong.

### The Docker read test checks its records, and reads the streams `test_basic_read` reads

`test_docker_image_build_and_read`, the `read` inside the connector image, stays off by default: connector CI reads each connector in process, through `test_basic_read`, and the Docker read is meant for a connector whose in-process tests cannot run. Turn it on with `--read-from-streams=default`. Before this release, a Docker read that was turned on read only the connector's `suggestedStreams` when it declared them, did not check the records, and, in a Python connector image, could not write to its working directory.

When it runs, the Docker read now:

- Reads the same streams as `test_basic_read`: those of the config's `configured_catalog_path`, or every discovered stream, minus `empty_streams`. The connector's `suggestedStreams` no longer narrow the read.
- Checks the read as `test_basic_read` does, through the same `assert_read_records`. A config listed under `basic_read` must return at least one record from every stream it reads, and every record must match its stream's JSON schema; `empty_streams` (with a `bypass_reason`) and `validate_schema: false` (not allowed at `test_strictness_level: high`) are the exceptions. It also runs the 7.42.0 checks: usable primary keys (opt out with `validate_primary_keys_data_type: false`), a per-stream state message with `sourceStats` for every stream read (opt out with `validate_state_messages: false`), and the stream-status `StreamStatusWarning`. A config listed only under `full_refresh` must return some records. Previously the test only failed on a trace error or a non-zero exit.

The Docker `check`, `discover` and `read` tests now run the connector with a writable working directory outside the image, `/source` (an in-memory `tmpfs`), as the platform does: it runs a source's `read` in `/source`, and `check` and `discover` in `/config`. This applies to every connector's Docker `check` and `discover`, which run by default. They used to run in the image's `WORKDIR`, which a Python connector image's `airbyte` user cannot write, so a connector that writes a temporary file to its working directory (for example `source-shopify` and `source-salesforce`, for bulk results) failed in the test although it works in a sync.

Two options pick what is read:

| Option | Default | Other values |
|---|---|---|
| `--read-from-streams` (whether to read, and which streams of each config) | `false`: the Docker read is skipped. | `default` (also `true`, `all`, `suggested`): the streams `test_basic_read` reads. A comma-separated list of stream names narrows them. Names match exactly, case included; a name that `discover` does not report fails the test, and a config whose catalog or `empty_streams` leaves out every listed stream is skipped. `none` also skips, but CDK 7.42.0 and earlier read `none` as a stream name, so use `false`. A value that names no stream, such as an empty one, is a usage error. |
| `--read-scenarios` (which configs, once the read is on) | `default`: the configs named `config`, `valid_config` or `default`. A connector with none of those reads its first `basic_read` config instead (or its first read config, without one). If none of the named configs is listed under `basic_read`, the first `basic_read` config is read too, so the `basic_read` checks run. | `all`; a comma-separated list of config names (with or without `.json`, in any case), where a name that is not one of the connector's read configs fails the test; `none` skips the test. A value made only of separators, such as `,`, is a usage error. |

The two options only narrow, and either one set to `none` skips the test, so they cannot cancel each other silently: the `--read-scenarios` default used to skip every Docker read of a connector whose read configs had other names, and now reads one of them. `--read-scenarios=none` used to raise a `ValueError` for every config, and a `--read-scenarios` list raised one for each config it left out; both now skip. A misspelled config or stream name fails the test instead of skipping every read. The in-process `test_basic_read` ignores both options and reads every read config.

Migration steps:

- No change is needed: the Docker read stays off unless a run turns it on.
- To turn it on, pass `--read-from-streams=default` (to `airbyte-cdk connector test` as `--pytest-arg=--read-from-streams=default`), or set `PYTEST_ADDOPTS=--read-from-streams=default`, which `airbyte-cdk image test` also honours.
- A command that passed `--read-from-streams=suggested` or `=default` to read a connector's `suggestedStreams` now reads every stream of the config. Pass the stream names as a list to keep the narrower read.
- A connector whose Docker read fails gets the same fixes as a failing `test_basic_read`: refresh an expired secret, declare a stream without data in `empty_streams` with a `bypass_reason`, fix the schema or the records, or set `validate_schema: false`, `validate_primary_keys_data_type: false` or `validate_state_messages: false` (with a reason) where that is allowed.

### Incremental streams must honour a state far in the future (`incremental`)

A new test, `test_read_from_future_state` (and its Docker twin, `test_docker_image_build_and_read_from_future_state`), replaces CAT's `test_state_with_abnormally_large_values`. Every `incremental` entry of `acceptance-test-config.yml` with a `future_state.future_state_path` is now a test scenario of its own. It is not merged with the config's other entries, because its catalog and state belong to it, and one config may list several state files. It does not take the `empty_streams` of the config's `basic_read` entry: a read from a future state expects no records, so a stream without data still shows whether the connector parses its state and emits state. The test:

- Loads the state file. It must be a non-empty JSON list of `STREAM` or `GLOBAL` state messages. The legacy layout (a mapping of stream names to states) and messages without a `type` fail, naming the file and the message index.
- Reads the incremental streams of the entry: the streams of its `configured_catalog_path` (or, without one, every discovered stream) that `discover` reports as supporting incremental sync, whatever `sync_mode` the catalog gives them. The Connector Acceptance Tests read only the streams the catalog configured `incremental`. It leaves out the entry's own `empty_streams` and its `future_state.missing_streams`. Each stream is read with `sync_mode: incremental` and the cursor field of the declared catalog, or its default cursor field.
- Fails when a stream it reads has no state in the file. Without one, the stream reads from its start date, and the test could not tell whether it honours state.
- Runs `read` with the state as `--state`. The read must succeed, every stream must return no records, and every stream must emit a `STREAM` or `GLOBAL` state message.
- Fails when the output of `discover` or `read` holds an `airbyte_secret` value from the config, as `test_check` does, before any other assertion prints the connector's messages. The read's state messages are not searched: the platform stores state and never logs it, and a partition can hold a secret-marked ID that is also API data (source-twilio partitions by `account_sid`).
- For a declarative source, checks that the cursor values in the state file and in the emitted state are in the cursor's declared format: its `datetime_format`, or the ISO 8601 and epoch formats of the other datetime cursors. A value is in the format when that format alone parses it. A value that parses only with one of the cursor's `cursor_datetime_formats` fails, although the read passes: the cursor parses it and emits its state in its own format. A value the format parses but writes differently (`Z` for a `%z` offset, an integer for `%s`) passes. A stream whose cursor declares no datetime format (for example an `IncrementingCountCursor`) is not checked, and is named in a `CursorFormatWarning`.

Failure messages name the state file, streams and fields, never record or state values. The Docker test runs in `airbyte-cdk image test`. It stays off unless `--read-from-streams` turns it on, as for `test_docker_image_build_and_read`, and does not run the cursor format check. A `--read-from-streams` list narrows the streams it reads, and the state file must then cover only those. `--read-scenarios` lists pick its configs as they pick the Docker read's; its `default` reads every `incremental` entry with a future state, since each one is declared for this test.

The in-process test of a declarative connector (`DeclarativeSourceTestSuite`) now builds the source with the read's state and catalog, as `source-declarative-manifest` does on the platform. `ConcurrentDeclarativeSource` reads only the state it was built with. The cursor format check uses a source built the same way, so a `StateDelegatingStream` is checked against its incremental stream's cursor, not its full-refresh one.

`acceptance-test-config.yml` keys:

- `future_state: {future_state_path: ..., missing_streams: [...], bypass_reason: ...}` is read in an `incremental` entry. Any other key under `future_state` (for example CAT's `cursor_format`) fails collection, and so does `future_state` in an entry of any other section.
- A `future_state_path` directly in the entry (not under `future_state`) fails collection.
- `skip_comprehensive_incremental_tests` and `client_container_config` are accepted in an `incremental` entry and not read. Any other key that the standard tests do not read fails collection, as in the other sections since 7.39.0.
- A `future_state.bypass_reason`, or a `bypass_reason` on the `incremental` section, is reported as a skipped test. Neither one explains a connector with no other runnable scenario, so such a connector still fails collection.
- An `incremental` entry without a `future_state.future_state_path` runs nothing.

Manifest-only connectors get the test when this version is released, because the connector monorepo installs the `airbyte-cdk` CLI unpinned. So do Python sources whose pinned CDK predates the in-process standard tests: connector CI reads them with `airbyte-cdk image test` and `--read-from-streams=default`, which now runs the Docker test too. Other Python sources get it when they bump the CDK.

Migration steps:

- Write the state file as a list of state messages, in the shape the connector emits now, with cursor values far in the future and in the stream's declared format, for example `[{"type": "STREAM", "stream": {"stream_descriptor": {"name": "users"}, "stream_state": {"updated_at": "2999-01-01T00:00:00Z"}}}]`. A partitioned declarative stream emits `{"states": [{"partition": ..., "cursor": {...}}], "state": {...}, "use_global_cursor": ...}`. Copy the shape from a real read's final state, and set every cursor to the far-future value.
- Add a state for every incremental stream the entry reads, including the streams listed as `empty_streams` under `basic_read`. A stream that cannot honour a future state (for example, one whose API ignores the start date), or that the test config cannot read at all (for example, a report the test account has no permission for), goes under `future_state.missing_streams` with a `bypass_reason`.
- Move a flat `future_state_path` under `future_state`, and remove `cursor_format`. The format check above replaces it, and runs for every declarative stream with a datetime cursor.
- Write each cursor value of the state file in the cursor's `datetime_format`, not in one of its `cursor_datetime_formats`. A dry run of the check on the manifest-only connectors found values in another format in nine of them: amazon-seller-partner, amplitude, jira, klaviyo, linkedin-ads, mailchimp, tiktok-marketing, twilio and xero. source-okta, which pins the CDK, had one too. airbytehq/airbyte#91059 fixes their state files, and merges before this release.
- A connector that cannot run the test at all declares `future_state: {bypass_reason: ...}` in its `incremental` entry.

## Upgrading to 7.42.0

This release of the CDK adds three checks of the Connector Acceptance Tests (CAT) basic read test to the Standard Tests, and reports a fourth (stream statuses) without enforcing it. There is no change to how connectors run. The release is a minor one, since only the test harness changes, but the connector test suites of connectors that do not satisfy the new expectations start failing. Manifest-only connectors get the new checks with this release, because the connector monorepo installs the `airbyte-cdk` CLI unpinned. Python sources run the same suite in-process with the CDK they pin (airbytehq/airbyte#88945), so they get the new checks when they bump to this release.

### Every record has a usable primary key (`basic_read`)

For every config listed under `basic_read` in `acceptance-test-config.yml` (and not declared `status: failed` or `status: exception`), the in-process `test_basic_read` now checks the primary key of every record of every stream that declares a `source_defined_primary_key`, as CAT's `validate_primary_keys_data_type` check did:

- No key field may hold an object or an array. Strings, numbers and booleans are accepted, as in CAT.
- At least one key field must be present and not null. In a composite key some fields may be null, as in CAT.

The failure message names each stream, its primary key, the number of records with an invalid key, and for each distinct problem the record number and the path of the key field (for example ``record #3: key field `$.id` is an object``). Record values are never printed.

### Every stream emits state (`basic_read`)

For the same configs, `test_basic_read` now checks the state messages of the read, replacing CAT's `validate_state_messages` check:

- Every stream the read covers must be named by at least one `STREAM` state message, or by the `stream_states` of a `GLOBAL` state message. CAT only compared the number of state messages with the number of streams, so the many state messages of one stream could hide another stream that emitted none.
- No state message may use the deprecated `LEGACY` state type, or no type.
- Every state message must carry `sourceStats.recordCount`.

The CDK emits a final state message for every stream it completes, including full-refresh streams, and its entrypoint adds `sourceStats`, so a CDK connector that reads every stream to the end meets all three checks.

### A failed read reports a well-formed error trace

A new per-connector test, `SourceTestSuiteBase.test_fail_read_with_invalid_config`, runs `read` with a config that the connector's own spec rejects: a config that holds none of the spec's required top-level properties and no value from any real config, so it needs no credentials and cannot send a request with real ones. The read must fail and emit at least one `TRACE` message of type `ERROR`, and every `ERROR` trace message must be well-formed: it carries an `error` object with a non-blank `message` and a `failure_type`, and a positive `emitted_at`. The test is skipped when the spec requires no top-level property, and when any `basic_read` entry of `acceptance-test-config.yml` sets `expect_trace_message_on_failure: false`. CAT had no such test.

`test_fail_read_with_bad_catalog`, which is CAT's `test_airbyte_trace_message_on_failure` (a read with a valid config and a catalog that breaks the protocol), now checks its error trace messages the same way, instead of only requiring an error and some trace message. As in CAT, it is skipped for a config whose `basic_read` entry sets `expect_trace_message_on_failure: false`.

### Stream statuses are reported, not enforced yet (`basic_read`)

For the same configs, `test_basic_read` also checks the stream status trace messages of the read, as CAT's `validate_stream_statuses` check did: every stream the read covers, and no other stream, must report `STARTED`, then only `RUNNING`, then `COMPLETE`. CAT ran this check by default for certified connectors only. Here it does not fail the test yet: its problems are reported as a `StreamStatusWarning` (exported from `airbyte_cdk.test.standard_tests`), so the fleet can be measured before it is enforced. There is no config key for it. To make it fail, turn the warning into an error with `pytest -W error::airbyte_cdk.test.standard_tests.StreamStatusWarning`. Sources built on the CDK's `AbstractSource` or its concurrent framework emit these statuses for every stream they read.

Migration steps:

- A record with an invalid primary key: fix the stream's `primary_key` (or the record) so that every record has a scalar key. To skip the check for one config while the fix is pending, set `validate_primary_keys_data_type: false` in its `basic_read` entry, with a YAML comment giving the reason. As in CAT, this is allowed at `test_strictness_level: high`.
- A stream without state: a stream that ends early, or a source that emits only `LEGACY` state, has to be fixed. To skip the check for one config while the fix is pending, set `validate_state_messages: false` in its `basic_read` entry, with a YAML comment giving the reason.
- A failed read without a well-formed error trace: make the connector raise (or emit) an `AirbyteTracedException` for invalid configs and catalogs. To skip the check, set `expect_trace_message_on_failure: false` in a `basic_read` entry, with a YAML comment giving the reason; this skips `test_fail_read_with_bad_catalog` for that config and `test_fail_read_with_invalid_config` for the whole connector.
- `validate_state_messages: false` and `expect_trace_message_on_failure: false` in a `basic_read` entry now skip their checks. 7.39.0 through 7.41.0 accepted both keys in that section and ignored them. `validate_primary_keys_data_type`, which 7.39.0 through 7.41.0 reject as an unknown key, is read from this release on.
- A `StreamStatusWarning`: nothing to do yet. A connector that emits its own messages instead of the CDK's should emit `STARTED`, `RUNNING` and `COMPLETE` stream statuses for every stream it reads.
- `validate_schema`, `validate_primary_keys_data_type`, `validate_state_messages` and `expect_trace_message_on_failure` are read only from `basic_read` entries, as in CAT. In an entry of any other section they fail collection, naming the key, the section and the config: move the key to the config's `basic_read` entry. For the last three this is how 7.39.0 through 7.41.0 behaved. `validate_schema` is new to the rule: 7.39.0 through 7.41.0 accepted it in any section, and a `false` there turned off the schema check of the config's `basic_read` read. (CAT's `discovery` entries had their own `validate_primary_keys_data_type`, which skipped a different check.)
- A config listed under several sections keeps an opt-out that any of its entries declares, as for `validate_schema`.

Rationale: Destinations deduplicate on the primary key; a record whose key is an object, an array or entirely missing cannot be deduplicated. A stream that emits no state cannot be resumed, and the platform cannot tell whether it completed. A failed read without a well-formed error trace gives users and the platform no reason for the failure. CAT checked all three for every `basic_read` config, and the Standard Tests that replaced it did not.

## Upgrading to 7.40.0

### A connector without test scenarios fails unless it says why

This release changes how the Standard Tests (`airbyte-cdk connector test` and `airbyte-cdk image test`) read `acceptance-test-config.yml`. There is no change to how connectors run. Previously a connector whose file listed no config the tests could run, or that had no file at all, collected an empty scenario list: every test that takes a scenario (`test_check`, `test_discover`, `test_basic_read` and their Docker counterparts) was skipped as "got empty parameter set" and the run passed. Now:

| `acceptance-test-config.yml` | Before | Now |
|---|---|---|
| Lists at least one config under `spec`, `connection`, `discovery`, `basic_read` or `full_refresh` | Scenarios run | Scenarios run. Declared bypasses (below) are also reported as skipped tests. |
| Lists no runnable config, but declares a `bypass_reason` | Every scenario test skipped as an empty parameter set | One skipped test per scenario test and distinct reason, whose skip message is the declared reason, plus one line after collection. |
| Lists no runnable config and declares no `bypass_reason` | Every scenario test skipped as an empty parameter set | Collection fails, naming the file and why each section and entry produced nothing. |
| Missing (Python or manifest-only connector) | `UserWarning`, every scenario test skipped | Collection fails. |
| Missing (Java connector, `language:java` in `metadata.yaml`) | `UserWarning`, every scenario test skipped | Reported as a bypass: Java connectors are tested by their Gradle suites. |
| Legacy top-level `tests:` key instead of `acceptance_tests:` | Collection failed with "Acceptance tests config not found" and the whole parsed file | Collection fails with a message naming the file and the migration. |
| A section written as a plain list (`connection: [...]`, the legacy layout) | Silently ignored | Read as the section's `tests` list. Its entries are checked like the entries under `tests`: a key the Standard Tests do not read, or an invalid value, fails collection. |

A `bypass_reason` counts in three places:

- **Top level** (`bypass_reason: "..."` next to `acceptance_tests`): bypasses the whole connector. A file holding only this key is the opt-out for a connector without test configs. It cannot be combined with runnable configs, which fails collection.
- **On a section** (`connection: {bypass_reason: "..."}`), the layout the Connector Acceptance Tests used: bypasses that section, when it lists no runnable config. A section `bypass_reason` next to runnable configs is ignored, as before.
- **On an entry without `config_path`** (`- bypass_reason: "..."` in a section's `tests` list): bypasses that entry. An entry with a `config_path` always runs; its `bypass_reason` is ignored.

Only the sections the Standard Tests collect count. A `bypass_reason` under `incremental`, which is not collected, does not, and neither does an IAM-role config (`config_path` containing `iam_role`), which the Standard Tests do not support. `DockerConnectorTestSuite.get_scenario_bypasses()` returns the bypasses, and `ConnectorTestScenario.bypass_reason` holds the reason on the placeholder scenario of each skipped test. `get_scenarios()` still returns only the runnable scenarios, and now raises `MissingAcceptanceTestConfigError` (a `FileNotFoundError`) or `AcceptanceTestConfigError` (a `ValueError`) instead of warning or failing with a generic `ValueError`. A suite that overrides `get_scenarios()` supplies its own scenarios: its `acceptance-test-config.yml` is not read for bypasses, and a missing file is not an error.

Migration steps:

- A connector without `acceptance-test-config.yml`: list its test configs in a new file, or create the file with only a top-level `bypass_reason` that says why it has none, e.g. `bypass_reason: "No test config in GSM for this connector"`. Earlier CDK versions reject a file without `acceptance_tests`, so a file that must also load under them adds `acceptance_tests: {}`.
- A file whose sections list no `config_path`, such as one holding only a `spec_path` entry or only a `backward_compatibility_tests_config` waiver: add the configs, or declare a `bypass_reason` at the top level or on each section.
- A file with a top-level `tests:` key: rename it to `acceptance_tests:` and nest each section's entries under `tests` (`connection: {tests: [{config_path: ...}]}`).
- A section written as a plain list now runs its configs. Make sure they pass, or move the ones that cannot run out and declare a `bypass_reason` for them.
- `empty_streams` entries must be mappings (`- name: <stream>`), not plain strings.

Rationale: an empty scenario list looked like a green test run, so a connector whose configs were never collected, or whose configuration silently degraded to nothing, reported coverage it did not have. The opt-out is explicit and machine-readable so that the connectors that legitimately have no test configs say so in the test report instead of being indistinguishable from a broken configuration.

## Upgrading to 7.39.0

### `acceptance-test-config.yml` keys the Standard Tests do not read fail collection

`ConnectorTestScenario` declared `expect_records` (with `exact_order`), `timeout_seconds` and `file_types`, and no test read them: they parsed, and the check they configured in the retired Connector Acceptance Tests (CAT) never ran. They are removed. Any other key that the model did not declare was dropped without a word, so a misspelled key (`empty_stream` for `empty_streams`) was ignored as well.

An entry of a collected section (`spec`, `connection`, `discovery`, `basic_read`, `full_refresh`) that sets a key the Standard Tests do not read now fails test collection, with one line per key naming the key, the section and the config:

```
`.../source-example/acceptance-test-config.yml` is not valid for the standard tests:
- `expect_records` in the `basic_read` entry for config `secrets/config.json` is no longer read: it configured the Connector Acceptance Tests' comparison of the records read against recorded ones, which the standard tests do not run. Remove the key.
- `timeout_seconds` in the `full_refresh` entry for config `secrets/config.json` is no longer read: the standard tests have no per-config timeout. Remove the key.
```

| Key | Status |
|---|---|
| `expect_records`, `exact_order` | Removed: no comparison against recorded records. |
| `ignored_fields` | Removed: it listed fields CAT skipped when comparing records, against `expect_records` or between two consecutive full-refresh reads, and the Standard Tests run neither comparison. It was never declared on the model. |
| `fail_on_extra_columns` | Removed: CAT accepted it but never enforced it, and the Standard Tests have no such check. It was never declared on the model. |
| `timeout_seconds` | Removed: no per-config timeout. |
| `file_types` | Removed: no file-type coverage check. |
| `config_path`, `config_dict`, `configured_catalog_path`, `empty_streams` (`name`, `bypass_reason`), `status`, `validate_schema`, `bypass_reason` | Read. `bypass_reason` is reserved for the upcoming rule that a connector without test configs must say why. |
| `spec_path`, `deployment_mode` and `backward_compatibility_tests_config` in `spec`; `deployment_mode` in `connection`; `backward_compatibility_tests_config` in `discovery`; `client_container_config`, `expect_trace_message_on_failure` and `validate_state_messages` in `basic_read`; `client_container_config` in `full_refresh` | Accepted in that section only. `backward_compatibility_tests_config.disable_for_version` of a `spec` entry is read by the spec backward-compatibility test; the others are CAT keys without a Standard Test counterpart yet. |
| `sections`, `test_strictness_level` | Rejected on an entry: the Standard Tests fill them in. `sections` comes from the section that lists the entry; `test_strictness_level` is read only at the top level of the file. |
| Anything else | Rejected as unknown. |

Entries are checked even when they are not run (no `config_path`, or an `iam_role` config). The `incremental` section is not collected and is not checked. A config value that fails validation (an unknown `status`, for example) is reported the same way, without printing the value.

Migration steps:

- Remove the keys the error names from `acceptance-test-config.yml`. Keep the recorded-records files that `expect_records.path` pointed at: they stay useful as a reference for the records a connector produces. These are test-only changes and need no version bump.
- Fix the spelling of a misspelled key; the error lists the keys the section accepts.
- Python code that builds `ConnectorTestScenario` with `expect_records`, `timeout_seconds` or `file_types`, or uses `ConnectorTestScenario.AcceptanceTestExpectRecords` or `AcceptanceTestFileTypes`, must drop them.

Rationale: a key that parses and is ignored reads like a check that runs. A connector with `expect_records` looks like its records are compared against a recorded file, and they are not. Removal is loud rather than silent, and a hard error rather than a deprecation window: the cleanup that removes these keys from every Airbyte-maintained connector (the monorepo and the enterprise connectors) merges before this release, so none of them fails on it.

## Upgrading to 7.36.0

This release of the CDK adds checks to the Standard Tests (`airbyte-cdk connector test` and `airbyte-cdk image test`) and changes which commands they run for the configs listed in `acceptance-test-config.yml`. There is no change to how connectors run. The release is a minor one, since only the test harness changes, but the connector test suites of connectors that do not satisfy the new expectations start failing. The connector monorepo installs the `airbyte-cdk` CLI unpinned (`uv tool install --upgrade 'airbyte-cdk[dev]'`), so connector CI picks the new behaviour up with this release, without a per-connector CDK bump.

### Each config runs the command of the section that lists it

Previously only the `spec`, `connection` and `basic_read` sections of `acceptance-test-config.yml` were read, every config listed there ran every test (`check`, `discover` and `read`), and configs listed only under `discovery` or `full_refresh` were never tested. Now every section with a `tests` list contributes its configs, except `incremental`, and each config runs the command the Connector Acceptance Tests (CAT) ran it with:

| Section | What the config must do | Tests |
|---|---|---|
| `spec` | Validate against the connector's `connectionSpecification` (the CAT `test_config_match_spec` check). | `test_config_matches_spec`, `test_docker_image_build_and_config_matches_spec` |
| `connection` | Make `check` report the declared `status` (see below). | `test_check`, `test_docker_image_build_and_check` |
| `discovery` | Make `discover` succeed and return at least one stream. | `test_discover`, `test_docker_image_build_and_discover` |
| `basic_read`, `full_refresh` | Make a full-refresh `read` succeed and return records. The read covers the streams of the config's `configured_catalog_path`, or every discovered stream when none is declared, minus `empty_streams`. | `test_basic_read`, `test_fail_read_with_bad_catalog`, `test_docker_image_build_and_read` |

The `incremental` section is still not collected: without input state, an incremental `read` checks the same thing as a full-refresh one, so a config listed only there stays untested. A config listed under several sections runs the union of their commands, and no others: a config listed only under `spec` is no longer run through `check`, and a config listed only under `connection` is no longer read. `ConnectorTestScenario.sections` records where a config is listed and `ConnectorTestScenario.commands` the commands that run for it; a test that does not apply to a config skips with a reason naming its sections. The Docker read test keeps the `--read-scenarios` default (the `config`, `valid_config` and `default` configs), so other configs listed under the read sections are read by `airbyte-cdk connector test` (what the monorepo runs for manifest-only connectors) but not by `airbyte-cdk image test` (what it runs for Python connectors). The Docker read test also no longer fails with an `AttributeError` when the scenario declares `empty_streams`.

A config's `configured_catalog_path` is now honoured, as it was in CAT: the read covers the streams named in that catalog, each with the definition and JSON schema that `discover` reports, with every stream read in full-refresh mode whatever sync mode the catalog declares. Previously the read covered every discovered stream and ignored the catalog. A config read through several sections is read once: it keeps its catalog only when every read entry declares the same one, and otherwise (one entry declares none, or the entries declare different catalogs) every discovered stream is read. A stream named in the catalog that `discover` does not report fails the read test, as it did in CAT. The Docker read test now configures every stream in full-refresh mode too, instead of the first mode the stream supports.

### `check` must report the declared status

Previously only an exception or a non-zero exit failed the `check` tests, so a `check` that reported `status: FAILED` passed. Both test paths now assert the reported `CONNECTION_STATUS` against the `status` declared for the config under `connection`, with the same semantics as CAT:

| `status` in `acceptance-test-config.yml` | What `check` must do |
|---|---|
| `succeed` | Report a `CONNECTION_STATUS` message with status `SUCCEEDED`. |
| `failed` | Report a `CONNECTION_STATUS` message with status `FAILED` (gracefully, without raising). |
| `exception` | Raise: a `TRACE` error must be emitted and no `SUCCEEDED` status may be reported. A `CONNECTION_STATUS` message is not required. |
| not declared | Treated as `succeed`, matching the CAT default. |

The `succeed` default applies to every command a config runs, not only `check`: for a config without a `status`, `discover` and `read` errors, and a `read` without records, now fail the test (previously they were tolerated unless `status: succeed` was declared explicitly).

Migration steps:

- A config listed under `spec` must validate against the connector's spec: remove the keys the spec no longer declares, or declare them in the spec.
- A config listed under `connection` without a `status` must now pass `check`. If the config is meant to fail `check`, declare `status: failed`; if its secret has expired, refresh it; if it is no longer used, remove it.
- A `check` that raises (uncaught exception, non-zero exit) now fails the test for every config that is not declared `status: failed` or `status: exception`, on the in-process path as well as the Docker path.
- A `status: failed` config whose `check` raises instead of reporting `FAILED` must either be fixed to report its failure gracefully, or be declared as `status: exception` if raising is the intended behaviour.
- A `status: exception` config whose `check` reports a `CONNECTION_STATUS` without raising must be declared as `status: failed` (or `succeed`).
- A config listed under `discovery`, `basic_read` or `full_refresh` must make that command succeed: `discover` must return streams, and a full-refresh `read` must return records. List the streams that legitimately return nothing, or that the config's credentials cannot read, under `empty_streams` (with a `bypass_reason`); move a config whose read is expected to fail out of the read sections, as the read tests carry no failure expectation.
- A config's `configured_catalog_path` now decides which streams are read. Remove the streams that the connector no longer discovers from the catalog. To read every discovered stream instead, drop `configured_catalog_path` from the config's read entries; to skip a stream, list it under `empty_streams`.
- Configs listed only under `discovery` or `full_refresh` were never tested before, so expect new failures from expired secrets and stale configs there. Remove the configs that are no longer needed.
- Python code that inspects `ExpectedOutcome` directly: `ExpectedOutcome.from_status_str("exception")` now returns the new member `EXPECT_UNCAUGHT_ERROR` instead of `EXPECT_EXCEPTION`. `expect_exception()` still returns `True` for both members; use `expect_uncaught_error()` to distinguish them.

Rationale: A `check` that fails is reported as `status: FAILED` in a `CONNECTION_STATUS` message with exit code 0, so an exit-code or exception check cannot detect it. The Standard Tests replaced CAT as the only `check` coverage for most connectors, and without asserting the reported status a connector whose credentials expired, or whose custom components are rejected by the CDK baked into the base image, kept passing. The sections of `acceptance-test-config.yml` name the CAT test each config was written for; running every command for every config would add syncs nobody asked for, running `check` alone would test the wrong thing for most of them, and running nothing left expired secrets and stale configs undetected. Running each config with its own command, with the `succeed` default CAT applied, restores the CAT guarantees in both paths.

### Every stream returns records that match its schema (`basic_read`)

This release also adds record assertions to the in-process `read` Standard Test (`SourceTestSuiteBase.test_basic_read`, run by `airbyte-cdk connector test`). Previously the test only failed when the whole read returned no records, so one stream with records passed the test for every stream. For every config listed under `basic_read` in `acceptance-test-config.yml`, it now restores two checks of the Connector Acceptance Tests (CAT) basic read test, unless the config's `status` is `failed` or `exception`. A config read only because it is listed under `full_refresh` keeps the old "some records" check, as CAT's full refresh test did not run these checks and the config has no `basic_read` entry to declare the exceptions below.

- **Every stream returns records.** Every stream the read covers (the streams of the config's `configured_catalog_path`, or every discovered stream when it declares none) that is not declared in the config's `empty_streams` must return at least one record.
- **Records match their schema.** Every record is validated against its stream's JSON schema with the validator CAT used: Draft 7, integers must be integers (`1.0` and `true` are not), `date-time` values must look like a date and a time and parse as a datetime (a space separator and a missing offset are accepted), other `format`s use the `jsonschema` defaults, and extra columns are allowed. A record that shares no field with a schema that declares `properties` also fails.

The failure message names each stream, the number of failing records, and for each distinct schema error the record number, the path of the offending value inside the record, the failing schema keyword and the schema rule (for example ``record #3 at `$.items[0].price`: expected type 'number', got string``). Record values are never printed, for any kind of schema error: the message names the value's JSON type, and for an `anyOf`/`oneOf` the closest option's failure. A stream schema that cannot be applied (an unknown `type`, an unresolvable `$ref`, an invalid `pattern`) fails the check for that stream with the schema problem.

Only the test harness changes, but the connector test suites of connectors whose test accounts have empty streams that are not declared, or whose records do not match their declared schemas, start failing. The connector monorepo installs the `airbyte-cdk` CLI unpinned, so connector CI picks the new assertions up with this release, without a per-connector CDK bump.

Migration steps:

- A stream with no records for a `basic_read` config: add data to the test account, or list the stream under `empty_streams` for that config, with a `bypass_reason`. Declared empty streams are not read.
- A schema error: fix the stream's schema (or the records) so they agree. To skip schema validation for one config while the fix is pending, set `validate_schema: false` in its `basic_read` entry. As in CAT, this is rejected for a connector at `test_strictness_level: high`, which has to fix the schema (or lower its strictness level).

Rationale: The Standard Tests replaced CAT as the only `read` coverage for most connectors, and CAT's per-stream and schema checks were not carried over. A stream that silently stopped returning records, or a schema that drifted from the API, kept passing as long as some other stream returned a record.

### New mandatory checks in `test_discover`

`discover` must emit exactly one `CATALOG` message, and the catalog must pass these checks, or the test fails:

- The catalog contains at least one stream.
- No two streams share the same namespace and name.
- Every stream declares at least one supported sync mode.
- Stream schemas contain no unresolved `$ref`.
- Stream schemas do not use the `allOf` or `not` keywords.
- No stream schema sets `additionalProperties` to `false`.

The test reports every problem it finds in one run, grouped by check.

These checks are reported as a `DiscoveredCatalogWarning` and do not fail the test yet; a later release will enforce them:

- Stream schemas are valid JSON Schema, for the draft they declare in `$schema` (Draft 7 if none).
- The default cursor field exists in the stream schema.
- Every primary key field exists in the stream schema.
- No primary key field is typed as an object or an array.
- Stream schemas stay within the Airbyte type system (top-level object, known `airbyte_type` values on compatible types, temporal formats on strings).

To make the warnings fail the test now, run `airbyte-cdk connector test --pytest-arg=-Werror::airbyte_cdk.test.standard_tests.DiscoveredCatalogWarning`, or pass `-W error::airbyte_cdk.test.standard_tests.DiscoveredCatalogWarning` to `pytest`.

Migration steps: fix the stream schema, primary key or cursor field that the failure or warning names.

Rationale: these checks restore the `TestDiscovery` assertions of the retired Connector Acceptance Tests, so that catalog problems are caught in the connector's own tests instead of in a destination or in a customer's sync.

### `airbyte_secret` marking in the spec tests

`SourceTestSuiteBase.test_spec` and `test_docker_image_build_and_spec` now require exactly one `SPEC` message and lint its `connectionSpecification`. The test fails when:

- a property whose name denotes a credential (such as `api_key`, `client_secret`, `password` or `*_token`) can hold a string or number but is not marked `airbyte_secret: true`;
- a property is marked `airbyte_secret: true` but its type (boolean, object, array, or a `const`) cannot hold a secret;
- `airbyte_secret` is not a boolean, such as the string `"true"`;
- `airbyte_secret: true` sits under `anyOf` or `allOf`, or under a combinator at the top level of the spec, where the CDK's secret filter does not look.

Migration steps: mark the property `airbyte_secret: true`, or move the flag to the property that declares the `anyOf`. If a flagged property holds no secret, set `airbyte_secret: false` on it explicitly; the lint accepts that as a reviewed decision.

### Secret leak check in the `check` tests

`test_check` and `test_docker_image_build_and_check` now fail when an `airbyte_secret` value from the scenario's config, of at least 8 characters and containing a digit, appears in the connector's output: any non-`CONTROL` message, and stderr on the Docker path. The failure names the config path of each leaked secret and where it was found, never the secret itself.

Migration steps: stop printing the value; a `CONNECTION_STATUS` message that the connector builds itself is the usual cause. A leak in a `CONNECTION_STATUS` labeled as built by the CDK's config validation comes from an older CDK in the connector image, which did not mask secrets there; upgrade `airbyte-cdk`.

Rationale: these checks restore the `test_secret_is_properly_marked` assertion of the retired Connector Acceptance Tests, and add the leak check that `test_secret_never_in_the_output` never implemented.

### New mandatory test: `test_docker_image_spec_backward_compatibility`

`DockerConnectorTestSuite.test_docker_image_spec_backward_compatibility` fails when the connector's spec rejects configs that the published version accepted. It replaces the spec half of the `test_backward_compatibility` test of the retired Connector Acceptance Tests (CAT).

The test downloads the `latest` spec of each registry the connector is published to (OSS and Cloud) from `connectors.airbyte.com`, runs `spec` in the image with that registry's deployment mode, and compares the two. Removed properties, newly required properties, added or tightened constraints, narrowed types or enums, removed destination sync modes, moved OAuth output paths, unmarked secrets and `oneOf` branches that overlap existing configs are breaking. Annotations, defaults, relaxed constraints, new optional properties and newly secret fields are compatible.

The test is skipped, rather than failing, when:

- the connector has no published version, or its `dockerImageTag` is older than the published one;
- the registry cannot be reached after retries. The skip reason and a warning say that the spec was not compared.

The compatible changes, and any waived breaking ones, are reported as a warning in the test run's warnings summary.

Migration steps: when the test fails, do one of the following.

- Make the change backward compatible, for example by keeping the old field or value, or by making a new field optional.
- Release the change as a breaking change: bump the major version, declare it under `releases.breakingChanges` in `metadata.yaml`, and write a migration guide. The test is waived for every version after the published one, up to the declared one, so a patch on top of a major that is still rolling out is waived too.
- If a config migration rewrites existing configs into the new shape, or a finding is a false positive, add `backward_compatibility_tests_config: {disable_for_version: "<published version>"}` to an entry of the `spec` section of `acceptance-test-config.yml`. This is the key CAT honored, in the current (`spec.tests`) and the legacy list layout. The waiver applies only while the published version equals the given one, so it expires with the next release. A connector without `acceptance-test-config.yml`, such as one rebuilt on a new base image without a version bump, can add a file that holds only this entry.

Rationale: the platform validates saved configs against the new spec when a version rolls out, so a spec change that rejects them breaks existing connections at upgrade time. CAT caught this before merge; the Standard Tests did not.

## Upgrading to 7.0.0

[Version 7.0.0](https://github.com/airbytehq/airbyte-python-cdk/releases/tag/v7.0.0) of the CDK migrates the CDK to the Concurrent CDK by removing some of the Declarative CDK concepts that are better expressed in the Concurrent CDK or that are outright incompatible with it. This changes mostly impact the Python implementations although the concept of CustomIncrementalSync has been removed from the declarative language as well.

### CustomIncrementalSync

Migration steps: None available

Rationale: Our current interface for CustomIncrementalSync was assuming that the first slice would be processed before the second which would be processed before the third, etc... In a concurrent world, the multiple units of work can be done in any order. The current implementations of CustomIncrementalSync do not account for that hence are not compatible with the new version of the CDK. Also, we've rarely seen CustomIncrementalSync that were actually needed. On top of that, state management is much more complex in a concurrent world as it requires the developer to track multiple units of work and combining them to provide a simple representation of a state. For all those reason, we have decided not to support CustomIncrementalSync but if needs be, feel free to reach out to our team and we will re-evaluate the need for those.

### CustomRetriever State

Migration steps: Ensures that you don't implement `Retriever.state` or relying on the field `SimpleRetriever.cursor`. For more information, see the point above.

Rationale: As mentioned above, the state has been moved outside the realm of the stream responsibilities. Therefore, it does not make sense for the retriever (which is a stream specific concept) to hold state information. This way, a connector developer wanting to implement a CustomRetriever will not have to bother about state management anymore. 

### Inheriting from Substream Partition Routing

Migration steps: If your custom component relies on SubstreamPartitionRouter.parent_stream_configs[x].stream, make sure you migrate from the `DeclarativeStream` interface to the `AbstractStream` one.

Rationale: `DeclarativeStream` interface is not compatible with the `AbstractStream` from the Concurrent CDK. In order to avoid maintaining two different instantiation flows (one for the SubstreamPartitionRouter and one for the Concurrent CDK), we decided to migrate `SubstreamPartitionRouter` to use `AbstractStream`.

### CustomRetriever.stream_slices

Migration steps: Ensures that you don't implement `Retriever.stream_slices` or relying on the field `SimpleRetriever.stream_slicer`. You can implement your own PartitionRouter to influence how stream slices are generated.

Rationale: Generating units of work has been re-implemented as part of the Concurrent CDK as those units will be parallelized. While doing this change, there were no apparent reasons to go through the retriever in order to get the stream slices. Hence, we are deprecating this method and will remove it.

### Possible Missing Features

We have seen that some custom components were create just for the RequestOptionsProvider interface. There should always be an escape path for that which is the string interpolation. Given this is not enough, feel free to reach out to our team so that we can figure out a solution.

## Upgrading to 6.34.0

[Version 6.34.0](https://github.com/airbytehq/airbyte-python-cdk/releases/tag/v6.34.0) of the CDK removes support for `stream_state` in the Jinja interpolation context. This change is breaking for any low-code connectors that use `stream_state` in the interpolation context.

The following components are impacted by this change:

- `HttpRequester`
  - `request_parameters`
  - `request_body_json`
  - `request_body_data`
  - `request_headers`
- `RecordFilter`
- `AddField`

Where applicable, we recommend updating to use `stream_interval` instead.

### Example

```yaml
# Before
record_filter:
  type: RecordFilter
  condition: "{{ stream_state['updated_at'] }}"

# After
record_filter:
  type: RecordFilter
  condition: "{{ stream_interval['start_date'] }}"
```

## Upgrading to 6.28.0

Starting from version 6.28.0, the CDK no longer includes Pendulum as a transitive dependency. If your connector relies on Pendulum without explicitly declaring it as a dependency, you will need to add it to your connector's dependencies going forward.

More info:

- https://deptry.com/rules-violations/#transitive-dependencies-dep003

## Upgrading to 6.0.0

Version 6.x.x of the CDK introduces concurrent processing of low-code incremental streams. This is breaking because non-manifest only connectors must update their self-managed `run.py` and `source.py` files. This section is intended to clarify how to upgrade a low-code connector to use the Concurrent CDK to sync incremental streams.

> [!NOTE]
> This version introduces parallel processing of only incremental streams.
> It does not include the parallel processing of substreams that rely on a parent stream
> It also does not include processing of full-refresh streams in parallel.

Low-code incremental streams that match any of the following criteria are not supported by concurrent as of this version:

- Uses a custom implementation of the `DatetimeBasedCursor` component
- The `DatetimeBasedCursor` defines a `step` which will partition a stream's request into time intervals AND a
  `AddedField` / `HttpRequester` / `RecordFilter` that relies on interpolation of the `stream_state` value. See below
  for the complete list

In order to enable concurrency for a low-code connector, the following changes must be made:

- In the connector's `source.py`, change the method signature to accept catalog, config, and state parameters. Change the invocation of `super()` to pass in those new parameters

```python3
class SourceName(YamlDeclarativeSource):
    def __init__(self, catalog: Optional[ConfiguredAirbyteCatalog], config: Optional[Mapping[str, Any]], state: TState, **kwargs):
        super().__init__(catalog=catalog, config=config, state=state, **{"path_to_yaml": "manifest.yaml"})
```

- In the connector's `run.py`, update it to pass variables

```python3
def _get_source(args: List[str]):
    catalog_path = AirbyteEntrypoint.extract_catalog(args)
    config_path = AirbyteEntrypoint.extract_config(args)
    state_path = AirbyteEntrypoint.extract_state(args)
    try:
        return SourceName(
            SourceName.read_catalog(catalog_path) if catalog_path else None,
            SourceName.read_config(config_path) if config_path else None,
            SourceName.read_state(state_path) if state_path else None,
        )
    except Exception as error:
        print(
            orjson.dumps(
                AirbyteMessageSerializer.dump(
                    AirbyteMessage(
                        type=Type.TRACE,
                        trace=AirbyteTraceMessage(
                            type=TraceType.ERROR,
                            emitted_at=int(datetime.now().timestamp() * 1000),
                            error=AirbyteErrorTraceMessage(
                                message=f"Error starting the sync. This could be due to an invalid configuration or catalog. Please contact Support for assistance. Error: {error}",
                                stack_trace=traceback.format_exc(),
                            ),
                        ),
                    )
                )
            ).decode()
        )
        return None


def run():
    _args = sys.argv[1:]
    source = _get_source(_args)
    if source:
        launch(source, _args)
```

- Add the `ConcurrencyLevel` component to the connector's `manifest.yaml` file

```yaml
concurrency_level:
  type: ConcurrencyLevel
  default_concurrency: "{{ config['num_workers'] or 10 }}"
  max_concurrency: 20
```

### Connectors that have streams that cannot be processed concurrently

Connectors that have streams that use `stream_state` during interpolation and must be run synchronously until they are fixed or updated:

- Http Requester
  - `source-insightly`: Uses an DatetimeBasedCursor with a step interval and the HttpRequester has request_parameters relying on `stream_state`. This should be replaced by `step_interval`
  - `source-intercom`: Uses a custom `incremental_sync` component and `stream_state` used as part of the HttpRequester request_body_json. However, because this processed on a single slice, `stream_interval` can be used
- Record Filter
  - `source-chargebee`: Uses a custom `incremental_sync` component and `stream_state` in the RecordFilter condition. However, because this processed on a single slice, `stream_interval` can be used
  - `source-intercom`: Uses a custom `incremental_sync` component and `stream_state` used as part of the RecordFilter condition. However, because this processed on a single slice, `stream_interval` can be used
  - `source-railz`: Uses a custom `incremental_sync` component and `stream_state` used as part of the RecordFilter condition. This also uses multiple one month time intervals and is not currently compatible for concurrent
  - `source-tiktok-marketing`: Contains DatetimeBasedCursor with a step interval and relies on a CustomRecordFilter with a condition relying on `stream_state`. This should be replaced by `stream_interval`
- `AddFields`: No connectors use `stream_state` when performing an additive transformation for a record

To enable concurrency on these streams, `stream_state` should be removed from the interpolated value and replaced
by a thread safe interpolation context like `stream_interval` or `stream_partition`.

### Upgrading manifest-only sources to process incremental streams concurrently

All manifest-only sources are run using the `source-declarative-manifest` which serves as the base image with the common code and flows for connectors that only define a `manifest.yaml` file.

Within this package, to enable concurrent processing:

- Modify `airbyte-cdk` package in `pyproject.toml` to the current version
- In `run.py`, parse all entrypoint arguments into the respective config, catalog, and state objects
- In `run.py`, modify the flow that instantiates a `ManifestDeclarativeSource` from the `__injected_declarative_manifest` to instantiate a `ConcurrentDeclarativeSource`
- In `run.py` modify the `SourceLocalYaml` class to accept config, catalog, and state. And use that in the `YamlDeclarativeSource.__init__`. This should look similar to the migration of sources that are not manifest-only

## Upgrading to 5.0.0

Version 5.0.0 of the CDK updates the `airbyte_cdk.models` dependency to replace Pydantic v2 models with Python `dataclasses`. It also
updates the `airbyte-protocol-models` dependency to a version that uses dataclasses models.

The changes to Airbyte CDK itself are backwards-compatible, but some changes are required if the connector:

- uses the `airbyte_protocol` models directly, or `airbyte_cdk.models`, which points to `airbyte_protocol` models
- uses third-party libraries, such as `pandas`, to read data from sources, which output non-native Python objects that cannot be serialized by the [orjson](https://github.com/ijl/orjson) library.

> [!NOTE]
> All Serializers have omit_none=True parameter that is applied recursively. Thus, all None values are excluded from output.
> This is expected behaviour and does not break anything in protocol.

### Updating direct usage of Pydantic based Airbyte Protocol Models

- If the connector uses Pydantic based Airbyte Protocol Models, the code will need to be updated to reflect the changes `pydantic`.
- It is recommended to import protocol classes not directly by `import airbyte_protocol` statement, but from `airbyte_cdk.models` package.
- It is also recommended to use \*-`Serializer` from `airbyte_cdk.models` to manipulate the data or convert to/from JSON.
  These are based on the [serpyco-rs](https://pypi.org/project/serpyco-rs/) library.
- These classes have a `dump` method that converts the model to a dictionary and a `load` method that converts a dictionary to a model.
- The recommended serialization strategy is to pass the dictionary to the `orjson` library when serializing as a JSON string.

E.g.

```python3
import orjson

from airbyte_cdk.models import AirbyteMessage, AirbyteMessageSerializer

# Before (pydantic model message serialization)
AirbyteMessage().model_dump_json()

# After (dataclass model serialization)
orjson.dumps(AirbyteMessageSerializer.dump(AirbyteMessage())).decode()
```

### Updating third-party libraries

For example, if `pandas` outputs data from the source, which has date-time `pandas.Timestamp` object in
it, [Orjson supported Types](https://github.com/ijl/orjson?tab=readme-ov-file#types), these fields should be transformed to native JSON
objects.

```python3
# Before
yield from df.to_dict(orient="records")

# After - Option 1
yield orjson.loads(df.to_json(orient="records", date_format="iso", date_unit="us"))

```

## Upgrading to 4.5.0

In this release, we are no longer supporting the legacy state format in favor of the current per-stream state
format which has been running in production for over 2 years. The impacts to connectors should be minimal, but for
the small number of connectors that instantiate their own `ConnectorStateManager`, the fix to upgrade to the latest
version of the CDK is to stop passing the `stream_instance_map` parameter to the `ConnectorStateManager` constructor.

## Upgrading to 4.1.0

We are unifying the `BackoffStrategy` interface as it currently differs from the Python CDK package to the declarative one. The different is that the interface will require the attempt_count to be passed.

Main impact: This change is mostly internal but we spotted a couple of tests that expect `backoff_time` to not have the `attempt_count` parameter so these tests would fail ([example](https://github.com/airbytehq/airbyte/blob/c9f45a0b85735f58102fcd78385f6f673e731aa6/airbyte-integrations/connectors/source-github/unit_tests/test_stream.py#L99)).

This change should not impact the following classes even though they have a different interface as they accept `kwargs` and `attempt_count` is currently passed as a keyword argument within the CDK. However, once there is a CDK change where `backoff_time` is called not as a keyword argument, they will fail:

- Zendesk Support: ZendeskSupportBackoffStrategy (this one will be updated shortly after as it is used for CI to validate CDK changes)
- Klaviyo: KlaviyoBackoffStrategy (the logic has been generified so we will remove this custom component shortly after this update)
- GitHub: GithubStreamABCBackoffStrategy and ContributorActivityBackoffStrategy
- Airtable: AirtableBackoffStrategy
- Slack: SlackBackoffStrategy

This change should not impact `WaitUntilMidnightBackoffStrategy` from source-gnews as well but it is interesting to note that its interface is also wrong as it considers the first parameter as a `requests.Response` instead of a `Optional[Union[requests.Response, requests.RequestException]]`.

## Upgrading to 4.0.0

Updated the codebase to utilize new Python syntax features. As a result, support for Python 3.9 has been dropped. The minimum required Python version is now 3.10.

## Upgrading to 3.0.0

Version 3.0.0 of the CDK updates the `HTTPStream` class by reusing the `HTTPClient` under the hood.

- `backoff_time` and `should_retry` methods are removed from HttpStream
- `HttpStreamAdapterHttpStatusErrorHandler` and `HttpStreamAdapterBackoffStrategy` adapters are marked as `deprecated`
- `raise_on_http_errors`, `max_retries`, `max_time`, `retry_factor` are marked as `deprecated`

Exceptions from the `requests` library should no longer be raised when calling `read_records`.
Therefore, catching exceptions should be updated, and error messages might change.
See [Migration of Source Zendesk Support](https://github.com/airbytehq/airbyte/pull/41032/commits/4d3a247f36b9826dcea4b98d30fc19802b03d014) as an example.

### Migration of `should_retry` method

In case the connector uses custom logic for backoff based on the response from the server, a new method `get_error_handler` should be implemented.
This method should return instance of [`ErrorHandler`](https://github.com/airbytehq/airbyte/blob/master/airbyte-cdk/python/airbyte_cdk/sources/streams/http/error_handlers/error_handler.py).

### Migration of `backoff_time` method

In case the connector uses custom logic for backoff time calculation, a new method `get_backoff_strategy` should be implemented.
This method should return instance(s) of [`BackoffStrategy`](https://github.com/airbytehq/airbyte/blob/master/airbyte-cdk/python/airbyte_cdk/sources/streams/http/error_handlers/backoff_strategy.py).

## Upgrading to 2.0.0

Version 2.0.0 of the CDK updates the `pydantic` dependency to from Pydantic v1 to Pydantic v2. It also
updates the `airbyte-protocol-models` dependency to a version that uses Pydantic V2 models.

The changes to Airbyte CDK itself are backwards-compatible, but some changes are required if the connector:

- uses Pydantic directly, e.g. for its own custom models, or
- uses the `airbyte_protocol` models directly, or `airbyte_cdk.models`, which points to `airbyte_protocol` models, or
- customizes HashableStreamDescriptor, which inherits from a protocol model and has therefore been updated to use Pydantic V2 models.

Some test assertions may also need updating due to changes to default serialization of the protocol models.

### Updating direct usage of Pydantic

If the connector uses pydantic, the code will need to be updated to reflect the change `pydantic` dependency version.
The Pydantic [migration guide](https://docs.pydantic.dev/latest/migration/) is a great resource for any questions that
might arise around upgrade behavior.

#### Using Pydantic V1 models with Pydantic V2

The easiest way to update the code to be compatible without major changes is to update the import statements from
`from pydantic` to `from pydantic.v1`, as Pydantic has kept the v1 module for backwards compatibility.

Some potential gotchas:

- `ValidationError` must be imported from `pydantic.v1.error_wrappers` instead of `pydantic.v1`
- `ModelMetaclass` must be imported from `pydantic.v1.main` instead of `pydantic.v1`
- `resolve_annotations` must be imported from `pydantic.v1.typing` instead of `pydantic.v1`

#### Upgrading to Pydantic V2

To upgrade all the way to V2 proper, Pydantic also offers a [migration tool](https://docs.pydantic.dev/latest/migration/#code-transformation-tool)
to automatically update the code to be compatible with Pydantic V2.

#### Updating assertions

It's possible that a connector might make assertions against protocol models without actually
importing them - for example when testing methods which return `AirbyteStateBlob` or `AnyUrl`.

To resolve this, either compare directly to a model, or `dict()` or `str()` your model accordingly, depending
on if you care most about the serialized output or the model (for a method which returns a model, option 1 is
preferred). For example:

```python
# Before
assert stream_read.slices[1].state[0].stream.stream_state == {"a_timestamp": 123}

# After - Option 1
from airbyte_cdk.models import AirbyteStateBlob
assert stream_read.slices[1].state[0].stream.stream_state == AirbyteStateBlob(a_timestamp=123)

# After - Option 2
assert stream_read.slices[1].state[0].stream.stream_state.dict() == {"a_timestamp": 123}
```

## Upgrading to 1.0.0

Starting from 1.0.0, CDK classes and functions should be imported directly from `airbyte_cdk` (example: `from airbyte_cdk import HttpStream`). Lower-level `__init__` files are not considered stable, and will be modified without introducing a major release.

Introducing breaking changes to a class or function exported from the top level `__init__.py` will require a major version bump and a migration note to help developer upgrade.

Note that the following packages are not part of the top level init because they require extras dependencies, but are still considered stable:

- `destination.vector_db_based`
- `source.file_based`

The `test` package is not included in the top level init either. The `test` package is still evolving and isn't considered stable.

A few classes were deleted from the Airbyte CDK in version 1.0.0:

- AirbyteLogger
- AirbyteSpec
- Authenticators in the `sources.streams.http.auth` module

### Migrating off AirbyteLogger

No connectors should still be using `AirbyteLogger` directly, but the class is still used in some interfaces. The only required change is to update the type annotation from `AirbyteLogger` to `logging.Logger`. For example:

```
def check_connection(self, logger: AirbyteLogger, config: Mapping[str, Any]) -> Tuple[bool, any]:
```

to

```
def check_connection(self, logger: logging.Logger, config: Mapping[str, Any]) -> Tuple[bool, any]:
```

Don't forget to also update the imports. You can delete `from airbyte_cdk import AirbyteLogger` and replace it with `import logging`.

### Migrating off AirbyteSpec

AirbyteSpec isn't used by any connectors in the repository, and I don't expect any custom connectors to use the class either. This should be a no-op.

### Migrating off Authenticators

Replace usage of authenticators in the `airbyte_cdk.sources.streams.http.auth` module with their sister classes in the `airbyte_cdk.sources.streams.http.requests_native_auth` module.

If any of your streams reference `self.authenticator`, you'll also need to update these references to `self._session.auth` as the authenticator is embedded in the session object.

Here is a [pull request that can serve as an example](https://github.com/airbytehq/airbyte/pull/38065/files).
