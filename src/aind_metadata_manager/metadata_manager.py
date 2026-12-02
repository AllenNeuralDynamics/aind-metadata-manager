"""Metadata management script for processing pipeline aggregation"""

import json
import logging
import os
import re
import shutil
from pathlib import Path
from typing import Dict, Hashable, Iterable, List, Optional

from aind_data_schema.components.identifiers import Code
from aind_data_schema.core.data_description import DataDescription
from aind_data_schema.core.processing import (
    DataProcess,
    Processing,
)
from aind_data_schema.core.quality_control import QCMetric, QualityControl
from aind_data_schema_models.modalities import Modality
from pydantic import Field, field_validator
from pydantic_settings import BaseSettings

# Set up logging
logger = logging.getLogger(__name__)


def _unique_process_name(name: str, existing: set) -> str:
    """Return a name not in ``existing`` using the same suffixing rule as
    aind-data-schema's ``Processing.__add__`` (name -> name_1, name_2, ...).
    """
    base_name = re.sub(r"_\d+$", "", name)
    new_name = name
    i = 1
    while new_name in existing:
        new_name = f"{base_name}_{i}"
        i += 1
    return new_name


class MetadataSettings(BaseSettings, cli_parse_args=True):
    """Command line arguments for the metadata management pipeline"""

    verbose: bool = Field(default=False, description="Print verbose output")

    # Input/Output directories - automatically converted to Path objects by
    # BaseSettings
    input_dir: Path = Field(
        default=Path("/data"),
        description="Input directory containing data_process.json files",
    )
    output_dir: Path = Field(
        default=Path("/results"),
        description="Output directory for processing.json and metadata",
    )

    # Required fields
    processor_full_name: str = Field(
        description=(
            "Name of person responsible for processing pipeline "
            "(defaults to input_dir/processor_full_name.txt)"
        )
    )

    # Pipeline information — sourced from env vars or CLI args.
    # Only pipeline_url is required (it maps to the schema-required Code.url);
    # pipeline_name and pipeline_version are optional (Code.name/version are
    # Optional in aind-data-schema).
    pipeline_version: str = Field(
        default=os.getenv("PIPELINE_VERSION", ""),
        description=(
            "Version of the pipeline. "
            "Falls back to PIPELINE_VERSION env var. Optional."
        ),
    )

    pipeline_url: str = Field(
        default=os.getenv("PIPELINE_URL"),
        description=(
            "URL to the pipeline code. "
            "Falls back to PIPELINE_URL env var. "
            "Required — fails if neither is provided."
        ),
    )

    pipeline_name: str = Field(
        default=os.getenv("PIPELINE_NAME", ""),
        description=(
            "Name of the pipeline (used on all data processes). "
            "Falls back to PIPELINE_NAME env var. Optional."
        ),
    )

    @field_validator("pipeline_url", mode="before")
    @classmethod
    def validate_pipeline_url(cls, v):
        """Require pipeline_url (maps to the schema-required Code.url)."""
        if v is None or (isinstance(v, str) and not v.strip()):
            raise ValueError(
                "pipeline_url is required. Provide it via --pipeline_url "
                "or set the PIPELINE_URL environment variable."
            )
        return v

    # Data description fields
    data_summary: str = Field(
        default="",
        description=("Data summary to overwrite in the \
            derived data description"),
    )
    modality: str = Field(
        default="",
        description="Modality to overwrite in the derived data description",
    )
    process_name: str = Field(
        default="processed",
        description=(
            "Process name to use when creating the derived data description"
        ),
    )

    # File management - copy ancillary files by default, with opt-out
    skip_ancillary_files: bool = Field(
        default=False,
        description=("Skip copying ancillary files \
            (procedures.json, subject.json, session.json, rig.json, \
            instrument.json, and acquisition.json)"),
    )
    # Quality control options
    aggregate_quality_control: bool = Field(
        default=True,
        description="Aggregate quality control evaluations from JSON files",
    )

    @field_validator("processor_full_name", mode="before")
    @classmethod
    def validate_processor_name(cls, v, info):
        """Validate processor_full_name is provided or can be read from file"""
        if not v:
            # Try to get input_dir from the validation info context
            input_dir_raw = (
                info.data.get("input_dir", "/data") if info.data else "/data"
            )
            # Ensure input_dir is a Path object
            input_dir = (
                Path(input_dir_raw)
                if not isinstance(input_dir_raw, Path)
                else input_dir_raw
            )
            try:
                processor_file = input_dir / "processor_full_name.txt"
                if processor_file.exists():
                    return processor_file.read_text().strip()
                else:
                    raise ValueError(
                        f"processor_full_name not provided via args and "
                        f"not found in {processor_file}"
                    )
            except Exception:
                raise ValueError(
                    f"processor_full_name is required. Provide it via "
                    f"--processor_full_name or create {input_dir}/ "
                    "processor_full_name.txt"
                )
        return v


class MetadataManager:
    """Manages processing metadata aggregation and file operations"""

    def __init__(self, settings: MetadataSettings):
        """Initialize the MetadataManager with settings."""
        self.settings = settings
        self.ancillary_files = [
            "procedures.json",
            "subject.json",
            "session.json",
            "rig.json",
            "instrument.json",
            "acquisition.json",
        ]

    def _find_matching_file(self, file_name: str) -> Path | None:
        """Search for an ancillary file at the top level of an asset.

        Only looks directly in input_dir and in its immediate
        subdirectories (i.e. the top level of each attached asset), so
        unrelated files with the same name nested deeper inside an asset
        are not picked up.
        """
        input_dir = self.settings.input_dir
        top_level = input_dir / file_name
        if top_level.is_file():
            return top_level
        matches = sorted(
            p for p in input_dir.glob(f"*/{file_name}") if p.is_file()
        )
        return matches[0] if matches else None

    def _copy_file(
        self, source_path: Path, dest_path: Path, file_name: str
    ) -> None:
        """Copy a file and log the operation if verbose."""
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(source_path, dest_path)
        if self.settings.verbose:
            logger.info(
                f"Copied {file_name} from {source_path} to {dest_path}"
            )

    def _handle_missing_file(self, file_name: str) -> None:
        """Log missing file if verbose."""
        if self.settings.verbose:
            logger.warning(
                f"{file_name} not found at top level of input_dir or "
                "its immediate subdirectories"
            )

    def _find_data_description_file(self) -> Path | None:
        """Find data_description.json in input_dir recursively, with
        logging.
        """
        input_path = self.settings.input_dir
        matching_files = list(input_path.rglob("data_description.json"))
        if not matching_files:
            message = f"data_description.json not found in {input_path}"
            if self.settings.verbose:
                logger.warning(message)
                logger.info("Skipping derived data description creation")
                logger.info(
                    "To create a derived data description, ensure "
                    "data_description.json exists somewhere in the input "
                    "directory"
                )
            else:
                logger.info(
                    f"{message} - skipping derived data description creation"
                )
            return None
        if self.settings.verbose:
            logger.info(f"Found data_description.json at {matching_files[0]}")
            if len(matching_files) > 1:
                logger.info(
                    "Multiple data_description.json files found, "
                    f"using: {matching_files[0]}"
                )
        return matching_files[0]

    def _apply_overrides(self, data_description: DataDescription):
        """Apply data_summary and modality overrides, with logging."""
        if self.settings.data_summary:
            data_description.data_summary = self.settings.data_summary
            if self.settings.verbose:
                logger.info(f"Set data_summary: {self.settings.data_summary}")
        if self.settings.modality:
            validated_modalities = self._validate_modality(
                self.settings.modality
            )
            data_description.modalities = validated_modalities
            if self.settings.verbose:
                logger.info(
                    "Set modality: "
                    f"{[m.abbreviation for m in validated_modalities]}"
                )

    def _write_derived_data_description(
        self, data_description: DataDescription
    ):
        """Create and write the derived data description, with logging."""
        derived_data_description = DataDescription.from_data_description(
            data_description, process_name=self.settings.process_name
        )
        output_dir_str = str(self.settings.output_dir)
        derived_data_description.write_standard_file(
            output_directory=output_dir_str
        )
        if self.settings.verbose:
            logger.info(
                "✓ Created derived data description at "
                f"{output_dir_str}/data_description.json"
            )

    def copy_ancillary_files(self) -> None:
        """
        Copy ancillary files from input_dir to output_dir, searching only
        input_dir and the top level of each asset folder within it

        Raises
        ------
        FileNotFoundError
            If any required ancillary file is not found
        """
        if self.settings.skip_ancillary_files:
            if self.settings.verbose:
                logger.info(
                    "Skipping ancillary files copy "
                    "(--skip_ancillary_files=True)"
                )
            return

        copied_files = []
        missing_files = []
        output_path = self.settings.output_dir

        for file_name in self.ancillary_files:
            source_path = self._find_matching_file(file_name)
            dest_path = output_path / file_name
            if source_path:
                try:
                    self._copy_file(source_path, dest_path, file_name)
                    copied_files.append(file_name)
                except Exception as e:
                    raise FileNotFoundError(
                        f"Error copying {file_name} from {source_path} to "
                        f"{dest_path}: {e}"
                    )
            else:
                missing_files.append(file_name)
                self._handle_missing_file(file_name)

        if self.settings.verbose:
            logger.info(
                f"Successfully copied {len(copied_files)} ancillary files"
            )
            if missing_files:
                logger.info(f"Missing files: {missing_files}")
            if copied_files:
                logger.info("Copied files placed in output directory root")

    def create_derived_data_description(self) -> None:
        """
        Create a derived data description with optional modality override

        Raises
        ------
        FileNotFoundError
            If data_description.json is not found
        ValueError
            If specified modality is invalid
        """
        data_description_fp = self._find_data_description_file()
        if not data_description_fp:
            return

        with open(data_description_fp, "r") as f:
            data_description_dict = json.load(f)
        data_description = DataDescription(**data_description_dict)

        try:
            self._apply_overrides(data_description)
            self._write_derived_data_description(data_description)
        except Exception as e:
            logger.error(f"Error creating derived data description: {e}")
            if self.settings.verbose:
                import traceback

                logger.error(traceback.format_exc())
            raise

    def _validate_modality(self, modality_str: str) -> List[Modality]:
        """
        Validate and return modality objects

        Parameters
        ----------
        modality_str : str
            Modality abbreviation to validate

        Returns
        -------
        List[Modality]
            List of validated modality objects

        Raises
        ------
        ValueError
            If modality is not valid
        """
        validated_modalities = []
        modality_found = False

        for modality_class in Modality.ALL:
            if modality_str in modality_class().abbreviation:
                validated_modalities.append(modality_class())
                modality_found = True
                break

        if not modality_found:
            raise ValueError(
                f"Modality '{modality_str}' is not a valid modality. "
                f"Valid modalities are: {Modality.ONE_OF}"
            )

        return validated_modalities

    def collect_data_processes(self) -> List[DataProcess]:
        """
        Collect DataProcess objects from standalone *data_process*.json files.

        Returns
        -------
        List[DataProcess]
            List of DataProcess objects found in input directory
        """
        data_process_jsons = [
            data for _, data in self._iter_json_files("data_process")
        ]

        data_processes = []
        for json_data in data_process_jsons:
            try:
                data_process = DataProcess.model_validate(json_data)
                data_processes.append(data_process)
                if self.settings.verbose:
                    logger.info(
                        "Added data process: "
                        f"{data_process.name if hasattr(data_process, 'name') else 'unnamed'}"  # noqa: E501
                    )
            except Exception as e:
                logger.warning(f"Failed to validate data_process JSON: {e}")

        return data_processes

    def collect_existing_processings(self) -> List[Processing]:
        """Collect Processing objects from pre-existing *processing.json
        files passed in by upstream sources, plus any prior processing.json
        already present in output_dir (so a re-run merges rather than
        clobbers).
        """
        processing_files = list(
            self.settings.input_dir.rglob("*processing.json")
        )
        prior_output = self.settings.output_dir / "processing.json"
        if prior_output.exists():
            processing_files.append(prior_output)

        seen: set = set()
        processings: List[Processing] = []
        for file_path in processing_files:
            try:
                key = file_path.resolve()
            except OSError:
                key = file_path
            if key in seen:
                continue
            seen.add(key)
            try:
                with open(file_path, "r") as f:
                    json_data = json.load(f)
                processings.append(Processing.model_validate(json_data))
                if self.settings.verbose:
                    logger.info(
                        f"Loaded existing processing.json: {file_path}"
                    )
            except Exception as e:
                logger.warning(
                    f"Failed to load processing.json at {file_path}: {e}"
                )

        return processings

    def _collect_pipelines(
        self, existing_processings: List[Processing]
    ) -> List[Code]:
        """Collect pipelines from existing processing.json files (carried
        forward so data processes referencing them via pipeline_name still
        validate) plus the current settings pipeline, deduped by name.
        """
        pipelines: List[Code] = []
        seen_pipeline_names: set = set()

        def _register(pipeline: Code) -> None:
            """Cache a pipeline once, keyed by name."""
            if pipeline.name in seen_pipeline_names:
                return
            seen_pipeline_names.add(pipeline.name)
            pipelines.append(pipeline)

        for processing in existing_processings:
            for pipeline in processing.pipelines or []:
                _register(pipeline)

        _register(
            Code(
                url=self.settings.pipeline_url,
                version=self.settings.pipeline_version,
                name=self.settings.pipeline_name,
            )
        )

        return pipelines

    def _claim_process_name(
        self,
        process: DataProcess,
        seen: Dict[str, DataProcess],
        reserved: set,
        source: Optional[Processing] = None,
    ) -> bool:
        """Claim a unique name for ``process``, renaming it in place if
        needed, and record it in ``seen``. Returns False if an identical
        process is already registered and this one should be skipped.
        """
        name = process.name
        if name in seen:
            if seen[name] == process:
                if self.settings.verbose:
                    logger.info(
                        f"Skipping identical duplicate DataProcess '{name}'"
                    )
                return False
            new_name = _unique_process_name(name, reserved)
            logger.warning(
                f"Duplicate DataProcess name '{name}' with differing "
                f"contents; renaming to '{new_name}'"
            )
            if source is not None and source.dependency_graph:
                # names are unique within a source that has a graph, so
                # this renames this process and its graph references
                source.rename_process(name, new_name)
            else:
                process.name = new_name
        reserved.add(process.name)
        seen[process.name] = process
        return True

    def create_processing_metadata(self) -> Processing:
        """
        Create Processing object with collected data processes.

        Aggregates standalone *data_process*.json files and any pre-existing
        *processing.json files. Dependency graphs from existing
        processing.json files are preserved; standalone data processes are
        chained linearly in discovery order.

        Name collisions are resolved as follows: a DataProcess identical to
        one already registered is skipped (e.g. the same processing.json
        reached via multiple paths); a different DataProcess reusing a name
        is renamed with a numeric suffix, matching aind-data-schema's
        ``Processing.__add__`` rule, and dependency references within its
        source are updated to match.
        """
        standalone_processes = self.collect_data_processes()
        existing_processings = self.collect_existing_processings()

        data_processes: List[DataProcess] = []
        dependency_graph: dict = {}
        seen: Dict[str, DataProcess] = {}
        pipelines = self._collect_pipelines(existing_processings)

        for processing in existing_processings:
            source = processing.model_copy(deep=True)
            # Names a rename must avoid: everything already registered plus
            # every name in this source, including ones not yet reached (e.g.
            # [A, A, A_1] renames the second A to A_2, not A_1).
            reserved = set(seen) | set(source.process_names)
            kept = [
                process
                for process in source.data_processes
                if self._claim_process_name(process, seen, reserved, source)
            ]
            # read the graph after renames so edges reflect new names
            source_graph = source.dependency_graph or {}
            for process in kept:
                data_processes.append(process)
                dependency_graph[process.name] = list(
                    source_graph.get(process.name, [])
                )

        # Same as above: registered names plus all standalone names.
        reserved = set(seen) | {p.name for p in standalone_processes}
        prev_name: Optional[str] = None
        for process in standalone_processes:
            process = process.model_copy(deep=True)
            if self._claim_process_name(process, seen, reserved):
                data_processes.append(process)
                dependency_graph[process.name] = (
                    [prev_name] if prev_name else []
                )
            prev_name = process.name

        processing = Processing(
            data_processes=data_processes,
            pipelines=pipelines,
            dependency_graph=dependency_graph,
        )

        if self.settings.verbose:
            logger.info(
                f"Created processing metadata with {len(data_processes)} "
                "data processes"
            )
            logger.info(f"Pipeline version: {self.settings.pipeline_version}")
            logger.info(f"Processor: {self.settings.processor_full_name}")

        return processing

    def collect_json_objects(self, pattern: str) -> List:
        """
        Generic function to collect and parse JSON objects from files
        matching a pattern

        Parameters
        ----------
        pattern : str
            Pattern to search for in filenames
            (e.g., "data_process", "evaluation")

        Returns
        -------
        List
            List of parsed JSON objects from matching files
        """
        json_files = list(self.settings.input_dir.rglob(f"*{pattern}*.json"))

        if self.settings.verbose:
            logger.info(
                f"Found {len(json_files)} files matching pattern "
                f"'*{pattern}*.json'"
            )

        json_objects = []
        for file_path in json_files:
            if self.settings.verbose:
                logger.info(f"Processing: {file_path}")

            try:
                with open(file_path, "r") as f:
                    json_data = json.load(f)
                    json_objects.append(json_data)
            except Exception as e:
                logger.warning(f"Failed to load JSON from {file_path}: {e}")

        return json_objects

    def _collect_standalone_metrics(self) -> List[QCMetric]:
        """Validate QCMetrics from standalone *metric*.json files."""
        metrics: List[QCMetric] = []
        for path, json_data in self._iter_json_files("metric"):
            if path.name.endswith("quality_control.json"):
                continue
            try:
                metric = QCMetric.model_validate(json_data)
                metrics.append(metric)
                if self.settings.verbose:
                    logger.info(
                        f"Added metric from {path}: "
                        f"{metric.name if hasattr(metric, 'name') else 'unnamed'}"  # noqa: E501
                    )
            except Exception as e:
                logger.warning(
                    f"Failed to validate metric JSON at {path}: {e}"
                )
        return metrics

    def _iter_qc_sources(self):
        """Yield (path, json_data) for every quality_control.json source,
        deduplicating across input_dir and a prior output_dir copy.
        """
        sources = list(self._iter_json_files("quality_control"))
        prior_output_qc = self.settings.output_dir / "quality_control.json"
        if prior_output_qc.exists():
            try:
                with open(prior_output_qc, "r") as f:
                    sources.append((prior_output_qc, json.load(f)))
            except Exception as e:
                logger.warning(
                    f"Failed to load prior quality_control.json at "
                    f"{prior_output_qc}: {e}"
                )

        seen: set = set()
        for path, json_data in sources:
            try:
                key = path.resolve()
            except OSError:
                key = path
            if key in seen:
                continue
            seen.add(key)
            yield path, json_data

    def _load_existing_qcs(self) -> List[QualityControl]:
        """Validate every pre-existing quality_control.json source (under
        input_dir and a prior copy in output_dir) into QualityControl
        objects, skipping any that fail validation.
        """
        qcs: List[QualityControl] = []
        for path, json_data in self._iter_qc_sources():
            try:
                qc = QualityControl.model_validate(json_data)
                qcs.append(qc)
                if self.settings.verbose:
                    logger.info(
                        f"Loaded {len(qc.metrics)} metrics from "
                        f"existing quality_control.json: {path}"
                    )
            except Exception as e:
                logger.warning(
                    f"Failed to load quality_control.json at {path}: {e}"
                )
        return qcs

    def collect_metrics(
        self, existing_qcs: Optional[List[QualityControl]] = None
    ) -> List[QCMetric]:
        """Collect QCMetric objects from standalone *metric*.json files,
        any pre-existing *quality_control.json files under input_dir, and
        a prior quality_control.json in output_dir (so a re-run merges
        rather than clobbers).

        Parameters
        ----------
        existing_qcs : Optional[List[QualityControl]]
            Already-loaded quality_control objects. If None, they are
            loaded from disk.
        """
        if existing_qcs is None:
            existing_qcs = self._load_existing_qcs()

        metrics = self._collect_standalone_metrics()
        for qc in existing_qcs:
            metrics.extend(qc.metrics)

        return metrics

    def _iter_json_files(self, pattern: str):
        """Yield (path, parsed_json) for each *pattern*.json in input_dir."""
        for file_path in self.settings.input_dir.rglob(f"*{pattern}*.json"):
            try:
                with open(file_path, "r") as f:
                    yield file_path, json.load(f)
            except Exception as e:
                logger.warning(f"Failed to load JSON from {file_path}: {e}")

    @staticmethod
    def _ordered_union(groups: Iterable[Iterable[Hashable]]) -> List:
        """Flatten groups into a de-duplicated list, keeping the order
        in which each item is first seen.
        """
        return list(dict.fromkeys(item for group in groups for item in group))

    def create_quality_control_metadata(self) -> QualityControl:
        """
        Create QualityControl object with collected metrics

        Returns
        -------
        QualityControl
            QualityControl object containing all metrics and notes

        Raises
        ------
        ValueError
            If no metrics are found
        """
        existing_qcs = self._load_existing_qcs()
        metrics = self.collect_metrics(existing_qcs)

        if not metrics:
            raise ValueError(
                "No metrics found. If quality control aggregation is enabled, "
                "metric files must exist in the input directory."
            )

        # Seed with existing default_grouping so a merge keeps the order
        # already chosen upstream, then append any new metric tag keys in
        # first-seen order.
        tags = self._ordered_union(
            [qc.default_grouping for qc in existing_qcs]
            + [metric.tags for metric in metrics]
        )

        # Union allow_tag_failures from every existing quality_control so
        # previously-allowed failures aren't dropped on merge.
        allow_tag_failures = self._ordered_union(
            [qc.allow_tag_failures for qc in existing_qcs]
        )

        quality_control = QualityControl(
            metrics=metrics,
            default_grouping=tags,
            allow_tag_failures=allow_tag_failures,
        )

        if self.settings.verbose:
            logger.info(
                "Created quality control metadata with "
                f"{len(metrics)} evaluations"
            )

        return quality_control


def run() -> None:
    """
    Main function to aggregate processing metadata and manage ancillary files.

    This function:
    1. Collects all DataProcess objects from input directory
    2. Creates a Processing object with pipeline metadata
    3. Copies ancillary files by default (unless skipped)
    4. Creates derived data description with optional modality override
    5. Creates quality control metadata from evaluation
       JSON files (unless skipped)
    """
    settings = MetadataSettings()

    # Configure logging based on verbose setting
    log_level = logging.INFO if settings.verbose else logging.WARNING
    logging.basicConfig(
        level=log_level,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    manager = MetadataManager(settings)

    if settings.verbose:
        logger.info("=== Metadata Management Pipeline ===")
        logger.info(f"Input directory: {settings.input_dir}")
        logger.info(f"Output directory: {settings.output_dir}")
        logger.info(f"Processor: {settings.processor_full_name}")
        logger.info(f"Pipeline version: {settings.pipeline_version}")

    # Create main processing metadata
    processing = manager.create_processing_metadata()
    # Ensure output_dir is a string for the API call
    processing.write_standard_file(str(settings.output_dir))

    manager.create_derived_data_description()

    if settings.aggregate_quality_control:
        quality_control = manager.create_quality_control_metadata()
        quality_control.write_standard_file(str(settings.output_dir))
        if settings.verbose:
            logger.info("✓ Written quality_control.json")

    if settings.verbose:
        logger.info("✓ Written processing.json")
    # Copy ancillary files (by default, unless skipped)
    if settings.skip_ancillary_files:
        pass
    else:
        manager.copy_ancillary_files()
