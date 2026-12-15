#
# Copyright (c) 2023 Airbyte, Inc., all rights reserved.
#

import logging
from datetime import datetime, timedelta
from io import IOBase
from os import path
from typing import Any, ClassVar, Dict, Iterable, List, Mapping, Optional, Set
from unittest.mock import MagicMock

import pytest
from pydantic.v1 import AnyUrl

from airbyte_cdk.models import FailureType
from airbyte_cdk.sources.file_based.config.abstract_file_based_spec import AbstractFileBasedSpec
from airbyte_cdk.sources.file_based.exceptions import FileSizeLimitError, FileStagingPathError
from airbyte_cdk.sources.file_based.file_based_stream_reader import AbstractFileBasedStreamReader
from airbyte_cdk.sources.file_based.remote_file import RemoteFile, UploadableRemoteFile
from airbyte_cdk.sources.utils.files_directory import get_files_directory
from unit_tests.sources.file_based.helpers import make_remote_files

reader = AbstractFileBasedStreamReader
files_directory = get_files_directory()

"""
The rules are:

- All files at top-level: /*
- All files at top-level of mydir: mydir/*
- All files anywhere under mydir: mydir/**/*
- All files in any directory: **/*
- All files in any directory that end in .csv: **/*.csv
- All files in any directory that have a .csv extension: **/*.csv*
"""

FILEPATHS = [
    "a",
    "a.csv",
    "a.csv.gz",
    "a.jsonl",
    "a/b",
    "a/b.csv",
    "a/b.csv.gz",
    "a/b.jsonl",
    "a/c",
    "a/c.csv",
    "a/c.csv.gz",
    "a/c.jsonl",
    "a/b/c",
    "a/b/c.csv",
    "a/b/c.csv.gz",
    "a/b/c.jsonl",
    "a/c/c",
    "a/c/c.csv",
    "a/c/c.csv.gz",
    "a/c/c.jsonl",
    "a/b/c/d",
    "a/b/c/d.csv",
    "a/b/c/d.csv.gz",
    "a/b/c/d.jsonl",
]
FILES = make_remote_files(FILEPATHS)

DEFAULT_CONFIG = {
    "streams": [],
}


class TestStreamReaderWithDefaultUpload(AbstractFileBasedStreamReader):
    __test__: ClassVar[bool] = False  # Tell Pytest this is not a Pytest class, despite its name

    @property
    def config(self) -> Optional[AbstractFileBasedSpec]:
        return self._config

    @config.setter
    def config(self, value: AbstractFileBasedSpec) -> None:
        self._config = value

    def get_matching_files(self, globs: List[str]) -> Iterable[RemoteFile]:
        pass

    def open_file(self, file: RemoteFile) -> IOBase:
        pass

    def get_file_acl_permissions(self, file: RemoteFile, logger: logging.Logger) -> Dict[str, Any]:
        return {}

    def load_identity_groups(self, logger: logging.Logger) -> Iterable[Dict[str, Any]]:
        return [{}]

    @property
    def file_permissions_schema(self) -> Dict[str, Any]:
        return {"type": "object", "properties": {}}

    @property
    def identities_schema(self) -> Dict[str, Any]:
        return {"type": "object", "properties": {}}


class TestStreamReader(AbstractFileBasedStreamReader):
    __test__: ClassVar[bool] = False  # Tell Pytest this is not a Pytest class, despite its name

    @property
    def config(self) -> Optional[AbstractFileBasedSpec]:
        return self._config

    @config.setter
    def config(self, value: AbstractFileBasedSpec) -> None:
        self._config = value

    def get_matching_files(self, globs: List[str]) -> Iterable[RemoteFile]:
        pass

    def open_file(self, file: RemoteFile) -> IOBase:
        pass

    def file_size(self, file: RemoteFile) -> int:
        return 0

    def upload(
        self, file: RemoteFile, local_directory: str, logger: logging.Logger
    ) -> Dict[str, Any]:
        return {}

    def get_file_acl_permissions(self, file: RemoteFile, logger: logging.Logger) -> Dict[str, Any]:
        return {}

    def load_identity_groups(self, logger: logging.Logger) -> Iterable[Dict[str, Any]]:
        return [{}]

    @property
    def file_permissions_schema(self) -> Dict[str, Any]:
        return {"type": "object", "properties": {}}

    @property
    def identities_schema(self) -> Dict[str, Any]:
        return {"type": "object", "properties": {}}


class TestSpec(AbstractFileBasedSpec):
    __test__: ClassVar[bool] = (
        False  # Prevent pytest from thinking that this is a test class, despite the name
    )

    @classmethod
    def documentation_url(cls) -> AnyUrl:
        return AnyUrl(scheme="https", url="https://docs.airbyte.com/integrations/sources/test")  # type: ignore


@pytest.mark.parametrize(
    "globs,config,expected_matches,expected_path_prefixes",
    [
        pytest.param([], DEFAULT_CONFIG, set(), set(), id="no-globs"),
        pytest.param([""], DEFAULT_CONFIG, set(), set(), id="empty-string"),
        pytest.param(["**"], DEFAULT_CONFIG, set(FILEPATHS), set(), id="**"),
        pytest.param(
            ["**/*.csv"],
            DEFAULT_CONFIG,
            {"a.csv", "a/b.csv", "a/c.csv", "a/b/c.csv", "a/c/c.csv", "a/b/c/d.csv"},
            set(),
            id="**/*.csv",
        ),
        pytest.param(
            ["**/*.csv*"],
            DEFAULT_CONFIG,
            {
                "a.csv",
                "a.csv.gz",
                "a/b.csv",
                "a/b.csv.gz",
                "a/c.csv",
                "a/c.csv.gz",
                "a/b/c.csv",
                "a/b/c.csv.gz",
                "a/c/c.csv",
                "a/c/c.csv.gz",
                "a/b/c/d.csv",
                "a/b/c/d.csv.gz",
            },
            set(),
            id="**/*.csv*",
        ),
        pytest.param(["*"], DEFAULT_CONFIG, {"a", "a.csv", "a.csv.gz", "a.jsonl"}, set(), id="*"),
        pytest.param(["*.csv"], DEFAULT_CONFIG, {"a.csv"}, set(), id="*.csv"),
        pytest.param(["*.csv*"], DEFAULT_CONFIG, {"a.csv", "a.csv.gz"}, set(), id="*.csv*"),
        pytest.param(
            ["*/*"],
            DEFAULT_CONFIG,
            {
                "a/b",
                "a/b.csv",
                "a/b.csv.gz",
                "a/b.jsonl",
                "a/c",
                "a/c.csv",
                "a/c.csv.gz",
                "a/c.jsonl",
            },
            set(),
            id="*/*",
        ),
        pytest.param(["*/*.csv"], DEFAULT_CONFIG, {"a/b.csv", "a/c.csv"}, set(), id="*/*.csv"),
        pytest.param(
            ["*/*.csv*"],
            DEFAULT_CONFIG,
            {"a/b.csv", "a/b.csv.gz", "a/c.csv", "a/c.csv.gz"},
            set(),
            id="*/*.csv*",
        ),
        pytest.param(
            ["*/**"],
            DEFAULT_CONFIG,
            {
                "a/b",
                "a/b.csv",
                "a/b.csv.gz",
                "a/b.jsonl",
                "a/c",
                "a/c.csv",
                "a/c.csv.gz",
                "a/c.jsonl",
                "a/b/c",
                "a/b/c.csv",
                "a/b/c.csv.gz",
                "a/b/c.jsonl",
                "a/c/c",
                "a/c/c.csv",
                "a/c/c.csv.gz",
                "a/c/c.jsonl",
                "a/b/c/d",
                "a/b/c/d.csv",
                "a/b/c/d.csv.gz",
                "a/b/c/d.jsonl",
            },
            set(),
            id="*/**",
        ),
        pytest.param(
            ["a/*"],
            DEFAULT_CONFIG,
            {
                "a/b",
                "a/b.csv",
                "a/b.csv.gz",
                "a/b.jsonl",
                "a/c",
                "a/c.csv",
                "a/c.csv.gz",
                "a/c.jsonl",
            },
            {"a/"},
            id="a/*",
        ),
        pytest.param(["a/*.csv"], DEFAULT_CONFIG, {"a/b.csv", "a/c.csv"}, {"a/"}, id="a/*.csv"),
        pytest.param(
            ["a/*.csv*"],
            DEFAULT_CONFIG,
            {"a/b.csv", "a/b.csv.gz", "a/c.csv", "a/c.csv.gz"},
            {"a/"},
            id="a/*.csv*",
        ),
        pytest.param(
            ["a/b/*"],
            DEFAULT_CONFIG,
            {"a/b/c", "a/b/c.csv", "a/b/c.csv.gz", "a/b/c.jsonl"},
            {"a/b/"},
            id="a/b/*",
        ),
        pytest.param(["a/b/*.csv"], DEFAULT_CONFIG, {"a/b/c.csv"}, {"a/b/"}, id="a/b/*.csv"),
        pytest.param(
            ["a/b/*.csv*"], DEFAULT_CONFIG, {"a/b/c.csv", "a/b/c.csv.gz"}, {"a/b/"}, id="a/b/*.csv*"
        ),
        pytest.param(
            ["a/*/*"],
            DEFAULT_CONFIG,
            {
                "a/b/c",
                "a/b/c.csv",
                "a/b/c.csv.gz",
                "a/b/c.jsonl",
                "a/c/c",
                "a/c/c.csv",
                "a/c/c.csv.gz",
                "a/c/c.jsonl",
            },
            {"a/"},
            id="a/*/*",
        ),
        pytest.param(
            ["a/*/*.csv"], DEFAULT_CONFIG, {"a/b/c.csv", "a/c/c.csv"}, {"a/"}, id="a/*/*.csv"
        ),
        pytest.param(
            ["a/*/*.csv*"],
            DEFAULT_CONFIG,
            {"a/b/c.csv", "a/b/c.csv.gz", "a/c/c.csv", "a/c/c.csv.gz"},
            {"a/"},
            id="a/*/*.csv*",
        ),
        pytest.param(
            ["a/**/*"],
            DEFAULT_CONFIG,
            {
                "a/b",
                "a/b.csv",
                "a/b.csv.gz",
                "a/b.jsonl",
                "a/c",
                "a/c.csv",
                "a/c.csv.gz",
                "a/c.jsonl",
                "a/b/c",
                "a/b/c.csv",
                "a/b/c.csv.gz",
                "a/b/c.jsonl",
                "a/c/c",
                "a/c/c.csv",
                "a/c/c.csv.gz",
                "a/c/c.jsonl",
                "a/b/c/d",
                "a/b/c/d.csv",
                "a/b/c/d.csv.gz",
                "a/b/c/d.jsonl",
            },
            {"a/"},
            id="a/**/*",
        ),
        pytest.param(
            ["a/**/*.csv"],
            DEFAULT_CONFIG,
            {"a/b.csv", "a/c.csv", "a/b/c.csv", "a/c/c.csv", "a/b/c/d.csv"},
            {"a/"},
            id="a/**/*.csv",
        ),
        pytest.param(
            ["a/**/*.csv*"],
            DEFAULT_CONFIG,
            {
                "a/b.csv",
                "a/b.csv.gz",
                "a/c.csv",
                "a/c.csv.gz",
                "a/b/c.csv",
                "a/b/c.csv.gz",
                "a/c/c.csv",
                "a/c/c.csv.gz",
                "a/b/c/d.csv",
                "a/b/c/d.csv.gz",
            },
            {"a/"},
            id="a/**/*.csv*",
        ),
        pytest.param(
            ["**/*.csv", "**/*.gz"],
            DEFAULT_CONFIG,
            {
                "a.csv",
                "a.csv.gz",
                "a/b.csv",
                "a/b.csv.gz",
                "a/c.csv",
                "a/c.csv.gz",
                "a/b/c.csv",
                "a/b/c.csv.gz",
                "a/c/c.csv",
                "a/c/c.csv.gz",
                "a/b/c/d.csv",
                "a/b/c/d.csv.gz",
            },
            set(),
            id="**/*.csv,**/*.gz",
        ),
        pytest.param(
            ["*.csv", "*.gz"], DEFAULT_CONFIG, {"a.csv", "a.csv.gz"}, set(), id="*.csv,*.gz"
        ),
        pytest.param(
            ["a/*.csv", "a/*/*.csv"],
            DEFAULT_CONFIG,
            {"a/b.csv", "a/c.csv", "a/b/c.csv", "a/c/c.csv"},
            {"a/"},
            id="a/*.csv,a/*/*.csv",
        ),
        pytest.param(
            ["a/*.csv", "a/b/*.csv"],
            DEFAULT_CONFIG,
            {"a/b.csv", "a/c.csv", "a/b/c.csv"},
            {"a/", "a/b/"},
            id="a/*.csv,a/b/*.csv",
        ),
        pytest.param(
            ["**/*.csv"],
            {"start_date": "2023-06-01T03:54:07.000Z", "streams": []},
            {"a.csv", "a/b.csv", "a/c.csv", "a/b/c.csv", "a/c/c.csv", "a/b/c/d.csv"},
            set(),
            id="all_csvs_modified_after_start_date",
        ),
        pytest.param(
            ["**/*.csv"],
            {"start_date": "2023-06-10T03:54:07.000Z", "streams": []},
            set(),
            set(),
            id="all_csvs_modified_before_start_date",
        ),
        pytest.param(
            ["**/*.csv"],
            {"start_date": "2023-06-01T03:54:07Z", "streams": []},
            {"a.csv", "a/b.csv", "a/c.csv", "a/b/c.csv", "a/c/c.csv", "a/b/c/d.csv"},
            set(),
            id="all_csvs_start_date_without_microseconds",
        ),
        pytest.param(
            ["**/*.csv"],
            {"start_date": "2023-06-05T03:54:07.000Z", "streams": []},
            {"a.csv", "a/b.csv", "a/c.csv", "a/b/c.csv", "a/c/c.csv", "a/b/c/d.csv"},
            set(),
            id="all_csvs_modified_exactly_on_start_date",
        ),
        pytest.param(["**/"], DEFAULT_CONFIG, set(FILEPATHS), set(), id="**/"),
        pytest.param(
            ["a/b/**/"],
            DEFAULT_CONFIG,
            {
                "a/b/c",
                "a/b/c.csv",
                "a/b/c.csv.gz",
                "a/b/c.jsonl",
                "a/b/c/d",
                "a/b/c/d.csv",
                "a/b/c/d.csv.gz",
                "a/b/c/d.jsonl",
            },
            {"a/b/"},
            id="a/b/**/",
        ),
        pytest.param(["a/b/"], DEFAULT_CONFIG, set(), {"a/b/"}, id="a/b/"),
        pytest.param(["a/b**/"], DEFAULT_CONFIG, set(), {"a/b"}, id="a/b**/"),
        pytest.param(
            ["**/*.csv"],
            {"start_date": "2023-06-05", "streams": []},
            {"a.csv", "a/b.csv", "a/c.csv", "a/b/c.csv", "a/c/c.csv", "a/b/c/d.csv"},
            set(),
            id="all_csvs_modified_after_date_only_start_date",
        ),
        pytest.param(
            ["**/*.csv"],
            {"start_date": "2023-06-06", "streams": []},
            set(),
            set(),
            id="all_csvs_modified_before_date_only_start_date",
        ),
        pytest.param(
            ["**/*.csv"],
            {"start_date": "2023-06-05T05:54:07+02:00", "streams": []},
            {"a.csv", "a/b.csv", "a/c.csv", "a/b/c.csv", "a/c/c.csv", "a/b/c/d.csv"},
            set(),
            id="all_csvs_modified_exactly_on_start_date_with_timezone_offset",
        ),
        pytest.param(
            ["**/*.csv"],
            {"start_date": "2023-06-05T03:54:07", "streams": []},
            {"a.csv", "a/b.csv", "a/c.csv", "a/b/c.csv", "a/c/c.csv", "a/b/c/d.csv"},
            set(),
            id="all_csvs_modified_exactly_on_start_date_without_timezone",
        ),
    ],
)
def test_globs_and_prefixes_from_globs(
    globs: List[str],
    config: Mapping[str, Any],
    expected_matches: Set[str],
    expected_path_prefixes: Set[str],
) -> None:
    reader = TestStreamReader()
    reader.config = TestSpec(**config)
    assert (
        set([f.uri for f in reader.filter_files_by_globs_and_start_date(FILES, globs)])
        == expected_matches
    )
    assert set(reader.get_prefixes_from_globs(globs)) == expected_path_prefixes


@pytest.mark.parametrize(
    "config, source_file_path, expected_file_relative_path",
    [
        pytest.param(
            {
                "streams": [],
                "delivery_method": {
                    "delivery_type": "use_file_transfer",
                    "preserve_directory_structure": True,
                },
            },
            "mirror_paths_testing/not_duplicates/data/jan/monthly-kickoff-202402.mpeg",
            "mirror_paths_testing/not_duplicates/data/jan/monthly-kickoff-202402.mpeg",
            id="preserve_directories_present_and_true",
        ),
        pytest.param(
            {
                "streams": [],
                "delivery_method": {
                    "delivery_type": "use_file_transfer",
                    "preserve_directory_structure": False,
                },
            },
            "mirror_paths_testing/not_duplicates/data/jan/monthly-kickoff-202402.mpeg",
            "monthly-kickoff-202402.mpeg",
            id="preserve_directories_present_and_false",
        ),
        pytest.param(
            {"streams": [], "delivery_method": {"delivery_type": "use_file_transfer"}},
            "mirror_paths_testing/not_duplicates/data/jan/monthly-kickoff-202402.mpeg",
            "mirror_paths_testing/not_duplicates/data/jan/monthly-kickoff-202402.mpeg",
            id="preserve_directories_not_present_defaults_true",
        ),
        pytest.param(
            {"streams": []},
            "mirror_paths_testing/not_duplicates/data/jan/monthly-kickoff-202402.mpeg",
            "mirror_paths_testing/not_duplicates/data/jan/monthly-kickoff-202402.mpeg",
            id="file_transfer_flag_not_present_defaults_true",
        ),
    ],
)
def test_preserve_sub_directories_scenarios(
    config: Mapping[str, Any],
    source_file_path: str,
    expected_file_relative_path: str,
) -> None:
    """
    Test scenarios when preserve_directory_structure is True or False, the flag indicates whether we need to
    use a relative path to upload the file or simply place it in the root.
    """
    reader = TestStreamReader()
    reader.config = TestSpec(**config)
    file_paths = reader._get_file_transfer_paths(
        source_file_path, staging_directory=f"{files_directory}/"
    )

    assert (
        file_paths[AbstractFileBasedStreamReader.FILE_RELATIVE_PATH] == expected_file_relative_path
    )
    local_file_path = file_paths[AbstractFileBasedStreamReader.LOCAL_FILE_PATH]
    staging_subdirectory = path.relpath(local_file_path, files_directory).split(path.sep)[0]
    assert local_file_path == path.join(
        files_directory, staging_subdirectory, expected_file_relative_path
    )
    assert file_paths[AbstractFileBasedStreamReader.FILE_NAME] == path.basename(source_file_path)
    assert file_paths[AbstractFileBasedStreamReader.FILE_FOLDER] == path.dirname(source_file_path)


def _file_transfer_reader(preserve_directory_structure: bool = True) -> "TestStreamReader":
    reader = TestStreamReader()
    reader.config = TestSpec(
        streams=[],
        delivery_method={
            "delivery_type": "use_file_transfer",
            "preserve_directory_structure": preserve_directory_structure,
        },
    )
    return reader


@pytest.mark.parametrize(
    "source_file_path",
    [
        pytest.param("../file.csv", id="parent_segment_first"),
        pytest.param("folder/../../file.csv", id="parent_segments_past_the_staging_subdirectory"),
        pytest.param("/../file.csv", id="leading_slash_then_parent_segment"),
        pytest.param("//../../file.csv", id="repeated_leading_slashes_then_parent_segments"),
        pytest.param("folder/..", id="resolves_to_the_staging_subdirectory_itself"),
    ],
)
def test_staging_path_outside_the_staging_subdirectory_is_refused(
    source_file_path: str, tmp_path: Any
) -> None:
    staging_directory = tmp_path / "staging"
    staging_directory.mkdir()

    with pytest.raises(FileStagingPathError) as error:
        _file_transfer_reader()._get_file_transfer_paths(
            source_file_path, staging_directory=str(staging_directory)
        )

    assert error.value.failure_type == FailureType.config_error
    assert source_file_path not in str(error.value.message)
    assert source_file_path in str(error.value.internal_message)
    assert list(tmp_path.iterdir()) == [staging_directory]
    assert list(staging_directory.iterdir()) == []


@pytest.mark.parametrize(
    "source_file_path, expected_path_in_staging_subdirectory",
    [
        pytest.param("/folder/file.csv", "folder/file.csv", id="absolute_path"),
        pytest.param("folder//file.csv", "folder/file.csv", id="repeated_separators"),
        pytest.param("folder/../file.csv", "file.csv", id="parent_segment_that_stays_inside"),
        pytest.param("folder/..file.csv", "folder/..file.csv", id="dots_in_file_name"),
    ],
)
def test_staging_path_inside_the_staging_subdirectory_is_kept(
    source_file_path: str, expected_path_in_staging_subdirectory: str, tmp_path: Any
) -> None:
    file_paths = _file_transfer_reader()._get_file_transfer_paths(
        source_file_path, staging_directory=str(tmp_path)
    )

    local_file_path = file_paths[AbstractFileBasedStreamReader.LOCAL_FILE_PATH]
    resolved_staging_directory = path.realpath(tmp_path)
    staging_subdirectory, path_in_staging_subdirectory = path.relpath(
        path.realpath(local_file_path), resolved_staging_directory
    ).split(path.sep, 1)
    assert path_in_staging_subdirectory == expected_path_in_staging_subdirectory
    assert local_file_path == path.join(
        str(tmp_path), staging_subdirectory, source_file_path.lstrip("/")
    )


def test_staging_path_without_preserved_directories_uses_the_file_name_only(tmp_path: Any) -> None:
    file_paths = _file_transfer_reader(preserve_directory_structure=False)._get_file_transfer_paths(
        "folder/../../file.csv", staging_directory=str(tmp_path)
    )

    assert file_paths[AbstractFileBasedStreamReader.FILE_RELATIVE_PATH] == "file.csv"


def test_staging_directory_behind_a_symlink_is_accepted(tmp_path: Any) -> None:
    real_staging_directory = tmp_path / "real"
    real_staging_directory.mkdir()
    linked_staging_directory = tmp_path / "link"
    linked_staging_directory.symlink_to(real_staging_directory, target_is_directory=True)

    file_paths = _file_transfer_reader()._get_file_transfer_paths(
        "folder/file.csv", staging_directory=str(linked_staging_directory)
    )

    assert file_paths[AbstractFileBasedStreamReader.LOCAL_FILE_PATH].startswith(
        str(linked_staging_directory)
    )


def test_staging_path_that_cannot_be_compared_with_the_staging_directory_is_refused(
    tmp_path: Any, mocker: Any
) -> None:
    mocker.patch(
        "airbyte_cdk.sources.file_based.file_based_stream_reader.path.commonpath",
        side_effect=ValueError("Paths don't have the same drive"),
    )

    with pytest.raises(FileStagingPathError):
        _file_transfer_reader()._get_file_transfer_paths(
            "folder/file.csv", staging_directory=str(tmp_path)
        )

    assert list(tmp_path.iterdir()) == []


def test_upload_does_not_download_a_file_whose_staging_path_is_refused(tmp_path: Any) -> None:
    class RecordingRemoteFile(UploadableRemoteFile):
        downloads: ClassVar[List[str]] = []

        @property
        def size(self) -> int:
            return 1

        def download_to_local_directory(self, local_file_path: str) -> None:
            self.downloads.append(local_file_path)

    remote_file = RecordingRemoteFile(uri="folder/../../file.csv", last_modified=datetime.now())

    with pytest.raises(FileStagingPathError):
        TestStreamReaderWithDefaultUpload().upload(
            remote_file, str(tmp_path), logging.getLogger("airbyte")
        )

    assert RecordingRemoteFile.downloads == []


@pytest.mark.parametrize(
    "preserve_directory_structure, first_source_file_path, second_source_file_path",
    [
        pytest.param(
            True,
            "folder_a/Untitled document.docx",
            "folder_a/Untitled document.docx",
            id="same_relative_path_from_distinct_source_files",
        ),
        pytest.param(
            False,
            "folder_a/Untitled document.docx",
            "folder_b/Untitled document.docx",
            id="same_file_name_in_different_folders_without_preserved_directories",
        ),
    ],
)
def test_staging_paths_are_unique_per_file(
    preserve_directory_structure: bool,
    first_source_file_path: str,
    second_source_file_path: str,
) -> None:
    """
    Two source files that resolve to the same relative path must not share a staging file: the second
    download would overwrite the first, and the destination fails with a FileNotFoundException once it
    has consumed and deleted the first copy.
    """
    reader = TestStreamReader()
    reader.config = TestSpec(
        streams=[],
        delivery_method={
            "delivery_type": "use_file_transfer",
            "preserve_directory_structure": preserve_directory_structure,
        },
    )

    first_paths = reader._get_file_transfer_paths(
        first_source_file_path, staging_directory=f"{files_directory}/"
    )
    second_paths = reader._get_file_transfer_paths(
        second_source_file_path, staging_directory=f"{files_directory}/"
    )

    assert (
        first_paths[AbstractFileBasedStreamReader.FILE_RELATIVE_PATH]
        == second_paths[AbstractFileBasedStreamReader.FILE_RELATIVE_PATH]
    )
    assert (
        first_paths[AbstractFileBasedStreamReader.LOCAL_FILE_PATH]
        != second_paths[AbstractFileBasedStreamReader.LOCAL_FILE_PATH]
    )


@pytest.mark.parametrize(
    "start_date_str, expected",
    [
        pytest.param(
            "2025-01-01T00:00:00.000000Z",
            datetime(2025, 1, 1, 0, 0, 0),
            id="with_microseconds_zero",
        ),
        pytest.param(
            "2025-06-15T12:30:45.123456Z",
            datetime(2025, 6, 15, 12, 30, 45, 123456),
            id="with_microseconds_nonzero",
        ),
        pytest.param(
            "2025-01-01T00:00:00Z",
            datetime(2025, 1, 1, 0, 0, 0),
            id="without_microseconds",
        ),
        pytest.param(
            "2025-12-31T23:59:59Z",
            datetime(2025, 12, 31, 23, 59, 59),
            id="without_microseconds_end_of_day",
        ),
        pytest.param(
            "2025-01-01",
            datetime(2025, 1, 1, 0, 0, 0),
            id="date_only_ab_datetime_parse_fallback",
        ),
        pytest.param(
            "2025-01-01T00:00:00+05:30",
            datetime(2024, 12, 31, 18, 30, 0),
            id="with_timezone_offset_converted_to_utc",
        ),
    ],
)
def test_parse_start_date(start_date_str: str, expected: datetime) -> None:
    reader = TestStreamReader()
    assert reader._parse_start_date(start_date_str) == expected


@pytest.mark.parametrize(
    "start_date_str",
    [
        pytest.param("2025-01-01", id="date_only"),
        pytest.param("2025-01-01T00:00:00", id="without_timezone"),
        pytest.param("2025-01-01T00:00:00+05:30", id="with_timezone_offset"),
    ],
)
def test_parse_start_date_fallback_returns_a_plain_naive_datetime(start_date_str: str) -> None:
    reader = TestStreamReader()

    start_date = reader._parse_start_date(start_date_str)

    assert start_date.tzinfo is None
    # An AirbyteDateTime without a timezone is in UTC again after any arithmetic.
    assert (start_date + timedelta(0)).tzinfo is None


def test_parse_start_date_respects_overridden_date_time_format() -> None:
    """Verify that subclasses overriding DATE_TIME_FORMAT are honored by _parse_start_date."""

    class CustomFormatReader(TestStreamReader):
        DATE_TIME_FORMAT = "custom:%Y/%m/%d %H:%M:%S"

    reader = CustomFormatReader()

    assert reader._parse_start_date("custom:2025/01/01 00:00:00") == datetime(2025, 1, 1, 0, 0, 0)


def test_parse_start_date_invalid_raises() -> None:
    reader = TestStreamReader()
    with pytest.raises(ValueError):
        reader._parse_start_date("not-a-date")


def test_upload_with_file_transfer_reader():
    stream_reader = TestStreamReaderWithDefaultUpload()

    class TestUploadableRemoteFile(UploadableRemoteFile):
        blob: Any

        @property
        def size(self) -> int:
            return self.blob.size

        def download_to_local_directory(self, local_file_path: str) -> None:
            pass

    blob = MagicMock()
    blob.size = 200
    uploadable_remote_file = TestUploadableRemoteFile(
        uri="test/uri", last_modified=datetime.now(), blob=blob
    )

    logger = logging.getLogger("airbyte")

    file_record_data, file_reference = stream_reader.upload(
        uploadable_remote_file, "test_directory", logger
    )
    assert file_record_data
    assert file_reference

    blob.size = 2_500_000_000
    with pytest.raises(FileSizeLimitError):
        stream_reader.upload(uploadable_remote_file, "test_directory", logger)
    with pytest.raises(FileSizeLimitError):
        stream_reader.upload(uploadable_remote_file, "test_directory", logger)
