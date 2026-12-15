"""
Digesting data from the database
"""
# Standard library
import logging
import re

# Third-party modules
from sqlalchemy import select, or_, and_
from sqlalchemy.orm import selectinload

# Local modules
from .errors import DidNotFindError, RequestError, EnumValueError
from .utils import name_to_id
from .. import vocabulary as vb
from ..metrics import metric_level
from ..model import (
    NucleicAcidTypeEnum,
    StateEnum,
    Project,
    Specimen,
    Sample,
    SampleGroup,
    Experiment,
    Run,
    Readset,
    Operation,
    Job,
    File,
    Location
    )

logger = logging.getLogger(__name__)


def endpoint_exists(session, endpoint):
    """
    Check if a location endpoint exists in the database.
    """
    stmt = select(Location).where(Location.endpoint == endpoint)
    result = session.execute(stmt).first()
    if result is None:
        raise RequestError(message=f"'endpoint' '{endpoint}' doesn't exist in the database.")


def nucleic_acid_type_exists(nucleic_acid_type):
    """
    Check if a nucleic acid type exists in the database.
    """
    if not nucleic_acid_type:
        raise RequestError(argument="experiment_nucleic_acid_type")
    try:
        nucleic_acid_type =  NucleicAcidTypeEnum(nucleic_acid_type)
    except ValueError:
        raise EnumValueError(value=nucleic_acid_type, enum=NucleicAcidTypeEnum)
    return nucleic_acid_type


def select_samples_from_specimens(session, ret, digest_data, nucleic_acid_type, project_id):
    """
    Returning Samples Objects based on requested specimens in digest_data
    """
    specimen_filters = []

    if vb.SPECIMEN_NAME in digest_data:
        specimen_filters.append(Specimen.name.in_(digest_data[vb.SPECIMEN_NAME]))
    if vb.SPECIMEN_ID in digest_data:
        specimen_filters.append(Specimen.id.in_(digest_data[vb.SPECIMEN_ID]))

    if not specimen_filters:
        return []

    stmt = (
        select(Specimen)
        .where(
            or_(*specimen_filters),
            Specimen.project_id == project_id
        )
        .options(
            selectinload(Specimen.samples)
            .selectinload(Sample.readsets)
            .selectinload(Readset.experiment)
        )
    )

    specimens = session.execute(stmt).scalars().all()
    samples = []

    for specimen in specimens:
        for sample in specimen.samples:
            readsets = sample.readsets
            if readsets:
                first_readset = readsets[0]
                if sample.deleted:
                    ret["DB_ACTION_WARNING"].append(
                        f"'Sample' with 'name' '{sample.name}' is deleted. Skipping..."
                    )
                elif sample.deprecated:
                    ret["DB_ACTION_WARNING"].append(
                        f"'Sample' with 'name' '{sample.name}' is deprecated. Skipping..."
                    )
                elif first_readset.experiment.nucleic_acid_type != nucleic_acid_type:
                    ret["DB_ACTION_WARNING"].append(
                        f"'Sample' with 'name' '{sample.name}' only exists with 'nucleic_acid_type' '{first_readset.experiment.nucleic_acid_type.value}' on database. Skipping..."
                    )
                else:
                    samples.append(sample)
            else:
                ret["DB_ACTION_WARNING"].append(
                    f"'Sample' with 'name' '{sample.name}' has no associated readsets. Skipping..."
                )

    return samples


def select_samples_from_samples(session, ret, digest_data, nucleic_acid_type, project_id):
    """
    Returning Sample objects based on requested samples in digest_data
    """
    sample_filters = []

    if vb.SAMPLE_NAME in digest_data:
        sample_filters.append(Sample.name.in_(digest_data[vb.SAMPLE_NAME]))
    if vb.SAMPLE_ID in digest_data:
        sample_filters.append(Sample.id.in_(digest_data[vb.SAMPLE_ID]))

    if not sample_filters:
        return []

    stmt = (
        select(Sample)
        .join(Sample.specimen)
        .where(
            or_(*sample_filters),
            Specimen.project_id == project_id
        )
        .options(
            selectinload(Sample.readsets)
            .selectinload(Readset.experiment)
        )
    )

    samples = session.execute(stmt).scalars().all()
    filtered = []

    for sample in samples:
        readsets = sample.readsets
        if readsets:
            first_readset = readsets[0]
            if sample.deleted:
                ret["DB_ACTION_WARNING"].append(
                    f"'Sample' with 'name' '{sample.name}' is deleted. Skipping..."
                )
            elif sample.deprecated:
                ret["DB_ACTION_WARNING"].append(
                    f"'Sample' with 'name' '{sample.name}' is deprecated. Skipping..."
                )
            elif first_readset.experiment.nucleic_acid_type != nucleic_acid_type:
                ret["DB_ACTION_WARNING"].append(
                    f"'Sample' with 'name' '{sample.name}' only exists with 'nucleic_acid_type' '{first_readset.experiment.nucleic_acid_type.value}' on database. Skipping..."
                )
            else:
                filtered.append(sample)
        else:
            ret["DB_ACTION_WARNING"].append(
                f"'Sample' with 'name' '{sample.name}' has no associated readsets. Skipping..."
            )

    return filtered


def select_samples_from_readsets(session, ret, digest_data, nucleic_acid_type, project_id):
    """
    Returning Sample objects based on requested readsets in digest_data
    """
    readset_filters = []

    if vb.READSET_NAME in digest_data:
        readset_filters.append(Readset.name.in_(digest_data[vb.READSET_NAME]))
    if vb.READSET_ID in digest_data:
        readset_filters.append(Readset.id.in_(digest_data[vb.READSET_ID]))

    if not readset_filters:
        return []

    stmt = (
        select(Readset)
        .join(Readset.sample)
        .join(Sample.specimen)
        .where(
            or_(*readset_filters),
            Specimen.project_id == project_id
        )
        .options(
            selectinload(Readset.sample)
            .selectinload(Sample.readsets)
            .selectinload(Readset.experiment)
        )
    )

    readsets = session.execute(stmt).scalars().all()
    samples = []

    for readset in readsets:
        sample = readset.sample
        if sample:
            readsets = sample.readsets
            if readsets:
                first_readset = readsets[0]
                if sample.deleted:
                    ret["DB_ACTION_WARNING"].append(
                        f"'Sample' with 'name' '{sample.name}' is deleted. Skipping..."
                    )
                elif sample.deprecated:
                    ret["DB_ACTION_WARNING"].append(
                        f"'Sample' with 'name' '{sample.name}' is deprecated. Skipping..."
                    )
                elif first_readset.experiment.nucleic_acid_type != nucleic_acid_type:
                    ret["DB_ACTION_WARNING"].append(
                        f"'Sample' with 'name' '{sample.name}' only exists with 'nucleic_acid_type' '{first_readset.experiment.nucleic_acid_type.value}' on database. Skipping..."
                    )
                else:
                    samples.append(sample)
            else:
                ret["DB_ACTION_WARNING"].append(
                    f"'Sample' with 'name' '{sample.name}' has no associated readsets. Skipping..."
                )

    return samples


def select_readsets_from_specimens(session, ret, digest_data, nucleic_acid_type, project_id):
    """
    Returning Readset Objects based on requested specimens in digest_data
    """
    specimen_filters = []

    if vb.SPECIMEN_NAME in digest_data:
        specimen_filters.append(Specimen.name.in_(digest_data[vb.SPECIMEN_NAME]))
    if vb.SPECIMEN_ID in digest_data:
        specimen_filters.append(Specimen.id.in_(digest_data[vb.SPECIMEN_ID]))

    if not specimen_filters:
        return []

    stmt = (
        select(Specimen)
        .where(
            or_(*specimen_filters),
            Specimen.project_id == project_id
            )
        .options(
            selectinload(Specimen.samples)
            .selectinload(Sample.readsets)
            .selectinload(Readset.experiment),
            selectinload(Specimen.samples)
            .selectinload(Sample.readsets)
            .selectinload(Readset.operations)
            .selectinload(Operation.jobs)
            .selectinload(Job.files),
            selectinload(Specimen.samples)
            .selectinload(Sample.readsets)
            .selectinload(Readset.files)
            .selectinload(File.locations),
            selectinload(Specimen.samples)
            .selectinload(Sample.readsets)
            .selectinload(Readset.sample),
            selectinload(Specimen.samples)
            .selectinload(Sample.readsets)
            .selectinload(Readset.run),
        )
    )

    specimens = session.execute(stmt).scalars().all()
    readsets = []

    for specimen in specimens:
        for sample in specimen.samples:
            for readset in sample.readsets:
                if readset.deleted:
                    ret["DB_ACTION_WARNING"].append(
                        f"'Readset' '{readset.name}' is deleted. Skipping..."
                    )
                elif readset.deprecated:
                    ret["DB_ACTION_WARNING"].append(
                        f"'Readset' '{readset.name}' is deprecated. Skipping..."
                    )
                elif nucleic_acid_type is not None and readset.experiment.nucleic_acid_type != nucleic_acid_type:
                    ret["DB_ACTION_WARNING"].append(
                        f"'Readset' '{readset.name}' only exists with 'nucleic_acid_type' '{readset.experiment.nucleic_acid_type.value}'. Skipping..."
                    )
                else:
                    readsets.append(readset)

    return readsets


def select_readsets_from_samples(session, ret, digest_data, nucleic_acid_type, project_id):
    """
    Returning Readset Objects based on requested samples in digest_data
    """
    sample_filters = []

    if vb.SAMPLE_NAME in digest_data:
        sample_filters.append(Sample.name.in_(digest_data[vb.SAMPLE_NAME]))
    if vb.SAMPLE_ID in digest_data:
        sample_filters.append(Sample.id.in_(digest_data[vb.SAMPLE_ID]))

    if not sample_filters:
        return []

    stmt = (
        select(Sample)
        .join(Sample.specimen)
        .where(
            or_(*sample_filters),
            Specimen.project_id == project_id
        )
        .options(
            selectinload(Sample.readsets)
            .selectinload(Readset.experiment),
            selectinload(Sample.readsets)
            .selectinload(Readset.operations)
            .selectinload(Operation.jobs)
            .selectinload(Job.files),
            selectinload(Sample.readsets)
            .selectinload(Readset.files)
            .selectinload(File.locations),
            selectinload(Sample.readsets)
            .selectinload(Readset.sample),
            selectinload(Sample.readsets)
            .selectinload(Readset.run),
        )
    )

    samples = session.execute(stmt).scalars().all()
    readsets = []

    for sample in samples:
        for readset in sample.readsets:
            if readset.deleted:
                ret["DB_ACTION_WARNING"].append(
                    f"'Readset' '{readset.name}' is deleted. Skipping..."
                )
            elif readset.deprecated:
                ret["DB_ACTION_WARNING"].append(
                    f"'Readset' '{readset.name}' is deprecated. Skipping..."
                )
            elif nucleic_acid_type is not None and readset.experiment.nucleic_acid_type != nucleic_acid_type:
                ret["DB_ACTION_WARNING"].append(
                    f"'Readset' '{readset.name}' only exists with 'nucleic_acid_type' '{readset.experiment.nucleic_acid_type.value}'. Skipping..."
                )
            else:
                readsets.append(readset)

    return readsets


def select_readsets_from_readsets(session, ret, digest_data, nucleic_acid_type, project_id):
    """
    Returning Readset Objects based on requested readsets in digest_data
    """
    readset_filters = []

    if vb.READSET_NAME in digest_data:
        readset_filters.append(Readset.name.in_(digest_data[vb.READSET_NAME]))
    if vb.READSET_ID in digest_data:
        readset_filters.append(Readset.id.in_(digest_data[vb.READSET_ID]))

    if not readset_filters:
        return []

    stmt = (
        select(Readset)
        .join(Readset.sample)
        .join(Sample.specimen)
        .where(
            or_(*readset_filters),
            Specimen.project_id == project_id
        )
        .options(
            selectinload(Readset.experiment),
            selectinload(Readset.operations)
            .selectinload(Operation.jobs)
            .selectinload(Job.files),
            selectinload(Readset.files)
            .selectinload(File.locations),
            selectinload(Readset.sample),
            selectinload(Readset.run),
        )
    )

    readsets = session.execute(stmt).scalars().all()
    filtered = []

    for readset in readsets:
        if readset.deleted:
            ret["DB_ACTION_WARNING"].append(
                f"'Readset' '{readset.name}' is deleted. Skipping..."
            )
        elif readset.deprecated:
            ret["DB_ACTION_WARNING"].append(
                f"'Readset' '{readset.name}' is deprecated. Skipping..."
            )
        elif nucleic_acid_type is not None and readset.experiment.nucleic_acid_type != nucleic_acid_type:
            ret["DB_ACTION_WARNING"].append(
                f"'Readset' '{readset.name}' only exists with 'nucleic_acid_type' '{readset.experiment.nucleic_acid_type.value}'. Skipping..."
            )
        else:
            filtered.append(readset)

    return filtered


def extract_file_uri(file, location_endpoint):
    """
    Extract the URI of a file based on its location endpoint.
    """
    for location in file.locations:
        if location.endpoint == location_endpoint and not location.deleted:
            return location.uri.split("://")[-1]
    return None


# Readsets not to analyse: left out of the readset file with a warning
SKIPPED_READSET_STATES = (StateEnum.ON_HOLD, StateEnum.INVALID)

# Illumina run folder: YYMMDD_INSTRUMENT_RUN_ then the flowcell, after the A/B side on 2-side instruments
# (HM3NHDSX2), or MiSeq's 000000000-ABCDE
ILLUMINA_RUN_NAME = re.compile(r"^\d{6}_[^_]+_\d+_[AB]?(\d{9}-[A-Z0-9]{5}|[A-Z0-9]{9})(?:[-_]|$)")
# oncoanalyser info values are split on ';' and ':' and passed unquoted on command lines
ONCOANALYSER_INFO_VALUE = re.compile(r"^[^\s;:,]+$")


def readset_file_map(readset, location_endpoint, ret):
    """
    URIs of the R1/R2 fastq and bam files of a readset at location_endpoint, and its bed file name, from its
    run_processing files. Appends a warning to ret for each file not found at location_endpoint.
    """
    file_map = {"R1": None, "R2": None, "bam": None, "bed": None}
    readset_files = [
        file for op in readset.operations if op.name == "run_processing"
        # A deprecated file (e.g. a bad FASTQ replaced) isn't analysed, even while its location is still there
        for job in op.jobs for file in job.files if file in readset.files and not file.deleted and not file.deprecated
    ]

    for file in readset_files:
        uri = None
        if file.type in ["fastq", "fq", "fq.gz", "fastq.gz"]:
            read_type = (file.extra_metadata or {}).get("read_type")
            if read_type in ["R1", "R2"]:
                uri = extract_file_uri(file, location_endpoint)
                if uri:
                    file_map[read_type] = uri
                else:
                    ret["DB_ACTION_WARNING"].append(
                        f"Looking for {read_type} fastq 'File' for 'Sample' '{readset.sample.name}' and 'Readset' '{readset.name}' in '{location_endpoint}', file only exists on {[l.endpoint for l in file.locations if not l.deleted]}."
                    )
        elif file.type == "bam":
            uri = extract_file_uri(file, location_endpoint)
            if uri:
                file_map["bam"] = uri
            else:
                ret["DB_ACTION_WARNING"].append(
                    f"Looking for bam 'File' for 'Sample' '{readset.sample.name}' and 'Readset' '{readset.name}' in '{location_endpoint}', file only exists on {[l.endpoint for l in file.locations if not l.deleted]}."
                )
        elif file.type == "bed":
            file_map["bed"] = file.name
    return file_map


def digest_readset_file(project_id: str, digest_data, session):
    """
    Digesting readset file fields for GenPipes

    Expects:
        - experiment_nucleic_acid_type
        - Specimen/Sample/Readset identifiers
    Returns:
        - A dictionary with readset file information formatted for GenPipes
    """
    ret = {
        "DB_ACTION_WARNING": [],
        "DB_ACTION_OUTPUT": []
    }

    location_endpoint = digest_data.get(vb.LOCATION_ENDPOINT)
    nucleic_acid_type = digest_data.get(vb.EXPERIMENT_NUCLEIC_ACID_TYPE)

    # Check if the nucleic acid type is valid
    nucleic_acid_type = nucleic_acid_type_exists(nucleic_acid_type)

    readsets = (
        select_readsets_from_specimens(session, ret, digest_data, nucleic_acid_type, project_id) +
        select_readsets_from_samples(session, ret, digest_data, nucleic_acid_type, project_id) +
        select_readsets_from_readsets(session, ret, digest_data, nucleic_acid_type, project_id)
    )

    for readset in readsets:
        if readset.state in SKIPPED_READSET_STATES:
            ret["DB_ACTION_WARNING"].append(
                f"Skipping 'Readset' '{readset.name}' of 'Sample' '{readset.sample.name}': its state is '{readset.state.value}'."
            )
            continue
        file_map = readset_file_map(readset, location_endpoint, ret)

        ret["DB_ACTION_OUTPUT"].append({
            "Sample": readset.sample.name,
            "Readset": readset.name,
            "LibraryType": readset.experiment.library_kit,
            "RunType": readset.sequencing_type.value,
            "Run": readset.run.name,
            "Lane": readset.lane.value,
            "Adapter1": readset.adapter1,
            "Adapter2": readset.adapter2,
            "QualityOffset": "33",
            "BED": file_map["bed"],
            "FASTQ1": file_map["R1"],
            "FASTQ2": file_map["R2"],
            "BAM": file_map["bam"]
        })

    if not ret["DB_ACTION_WARNING"]:
        ret.pop("DB_ACTION_WARNING")

    return ret  # Let Flask jsonify this


def run_flowcell(run_name):
    """
    Flowcell of an Illumina run folder name (YYMMDD_INSTRUMENT_RUN_[A|B]FLOWCELL...), the run name when it doesn't
    follow that convention.
    """
    match = ILLUMINA_RUN_NAME.match(run_name or "")
    return match.group(1) if match else run_name


def _group_readset_loads(groups_loader):
    """
    Eager loads of the group samples' readsets with what a samplesheet row needs.
    """
    readsets = groups_loader.selectinload(SampleGroup.samples).selectinload(Sample.readsets)
    return [
        groups_loader.selectinload(SampleGroup.specimen),
        readsets.selectinload(Readset.experiment),
        readsets.selectinload(Readset.run),
        readsets.selectinload(Readset.operations).selectinload(Operation.jobs).selectinload(Job.files),
        readsets.selectinload(Readset.files).selectinload(File.locations),
    ]


def select_sample_groups(session, ret, digest_data, project_id):
    """
    Live groups of the specimens in specimen_name/specimen_id and the groups in sample_group_name, by name.
    Warns for specimens without groups, samples in no group and group names not found.
    """
    groups = {}
    specimen_filters = []
    if digest_data.get(vb.SPECIMEN_NAME):
        specimen_filters.append(Specimen.name.in_(digest_data[vb.SPECIMEN_NAME]))
    if digest_data.get(vb.SPECIMEN_ID):
        specimen_filters.append(Specimen.id.in_(digest_data[vb.SPECIMEN_ID]))
    if specimen_filters:
        stmt = (
            select(Specimen)
            .where(or_(*specimen_filters), Specimen.project_id == project_id)
            .options(selectinload(Specimen.samples).selectinload(Sample.sample_groups),
                     *_group_readset_loads(selectinload(Specimen.sample_groups)))
        )
        for specimen in session.execute(stmt).scalars().all():
            specimen_groups = [g for g in specimen.sample_groups if not g.deprecated and not g.deleted]
            if not specimen_groups:
                ret["DB_ACTION_WARNING"].append(f"'Specimen' '{specimen.name}' has no 'SampleGroup': nothing to analyse.")
                continue
            for group in specimen_groups:
                groups[group.id] = group
            for sample in specimen.samples:
                if not sample.deprecated and not sample.deleted and not sample.live_sample_groups:
                    ret["DB_ACTION_WARNING"].append(
                        f"'Sample' '{sample.name}' of 'Specimen' '{specimen.name}' is in no 'SampleGroup': left out."
                    )

    names = digest_data.get(vb.SAMPLE_GROUP_NAME) or []
    if names:
        stmt = (
            select(SampleGroup)
            .join(SampleGroup.specimen)
            .where(SampleGroup.name.in_(names), Specimen.project_id == project_id)
            .options(*_group_readset_loads(selectinload(SampleGroup.specimen).selectinload(Specimen.sample_groups)))
        )
        found = {group.name: group for group in session.execute(stmt).scalars().all()}
        for name in names:
            group = found.get(name)
            if group is None:
                ret["DB_ACTION_WARNING"].append(f"'SampleGroup' '{name}' doesn't exist in this project.")
            elif group.deleted or group.deprecated:
                ret["DB_ACTION_WARNING"].append(f"'SampleGroup' '{name}' is {'deleted' if group.deleted else 'deprecated'}. Skipping...")
            else:
                groups[group.id] = group
    return sorted(groups.values(), key=lambda group: (group.specimen.name, group.name))


def digest_oncoanalyser_samplesheet(project_id: str, digest_data, session):
    """
    Digesting samplesheet fields for nf-core/oncoanalyser: one samplesheet per sample group, one row per readset
    with its R1/R2 fastq files

    Expects:
        - specimen_name/specimen_id (every group of the specimens) and/or sample_group_name
        - location_endpoint
        - Optional: experiment_nucleic_acid_type, both DNA and RNA readsets when missing
    Returns:
        - Samplesheet rows with the group name as group_id and the specimen as subject_id. Readsets without both
          fastq files at the endpoint are left out with a warning. Raises RequestError when a group has several
          samples of the same sample_type and sequence_type, which oncoanalyser can't take.
    """
    ret = {
        "DB_ACTION_WARNING": [],
        "DB_ACTION_OUTPUT": []
    }

    if not (digest_data.get(vb.SPECIMEN_NAME) or digest_data.get(vb.SPECIMEN_ID) or digest_data.get(vb.SAMPLE_GROUP_NAME)):
        raise RequestError(message="'specimen_name', 'specimen_id' or 'sample_group_name' is required: oncoanalyser analyses the sample groups.")
    location_endpoint = digest_data.get(vb.LOCATION_ENDPOINT)
    nucleic_acid_type = digest_data.get(vb.EXPERIMENT_NUCLEIC_ACID_TYPE)
    if nucleic_acid_type:
        nucleic_acid_type = nucleic_acid_type_exists(nucleic_acid_type)
    else:
        nucleic_acid_type = None

    conflicts = []
    for group in select_sample_groups(session, ret, digest_data, project_id):
        rows = []
        for sample in group.live_samples:
            for readset in sample.readsets:
                if readset.deleted or readset.deprecated:
                    ret["DB_ACTION_WARNING"].append(
                        f"'Readset' '{readset.name}' is {'deleted' if readset.deleted else 'deprecated'}. Skipping..."
                    )
                    continue
                if nucleic_acid_type is not None and readset.experiment.nucleic_acid_type != nucleic_acid_type:
                    continue
                if readset.state in SKIPPED_READSET_STATES:
                    ret["DB_ACTION_WARNING"].append(
                        f"Skipping 'Readset' '{readset.name}' of 'Sample' '{sample.name}': its state is '{readset.state.value}'."
                    )
                    continue
                file_map = readset_file_map(readset, location_endpoint, ret)
                if not (file_map["R1"] and file_map["R2"]):
                    ret["DB_ACTION_WARNING"].append(
                        f"Skipping 'Readset' '{readset.name}' of 'Sample' '{sample.name}': no R1 and R2 fastq 'File' in '{location_endpoint}'."
                    )
                    continue
                rows.append((readset, file_map))

        # oncoanalyser takes one sample per sample_type and sequence_type in a group
        roles = {}
        for readset, _ in rows:
            roles.setdefault((readset.sample.tumour, readset.experiment.nucleic_acid_type), set()).add(readset.sample.name)
        conflicts.extend(
            f"'SampleGroup' '{group.name}' has several {'tumor' if tumour else 'normal'} {nucleic_acid.value} samples: "
            f"{', '.join(repr(name) for name in sorted(names))}. oncoanalyser takes one per group: remove the extra "
            f"samples from the group or set their readsets to 'ON_HOLD'."
            for (tumour, nucleic_acid), names in roles.items() if len(names) > 1
        )

        # Rows by DNA before RNA, tumour before normal, sample, lane and run
        rows.sort(key=lambda row: (
            row[0].experiment.nucleic_acid_type.value, not row[0].sample.tumour,
            row[0].sample.name, int(row[0].lane.value), row[0].run.name or ""
        ))
        for readset, file_map in rows:
            ret["DB_ACTION_OUTPUT"].append(samplesheet_row(group, readset, file_map, ret))

    if conflicts:
        raise RequestError(message=conflicts)

    if not ret["DB_ACTION_WARNING"]:
        ret.pop("DB_ACTION_WARNING")

    return ret  # Let Flask jsonify this


def samplesheet_row(group, readset, file_map, ret):
    """
    The oncoanalyser samplesheet row of a readset of group.
    """
    lane = f"{int(readset.lane.value):03d}"
    info = f"library_id:{readset.name};lane:{lane}"
    flowcell = run_flowcell(readset.run.name) if readset.run else None
    if flowcell:
        info += f";flowcell:{flowcell}"
    cancer_type = readset.sample.cancer_type
    if readset.sample.tumour and cancer_type:
        if ONCOANALYSER_INFO_VALUE.match(cancer_type):
            info += f";cancer_type:{cancer_type}"
        else:
            ret["DB_ACTION_WARNING"].append(
                f"'Sample' '{readset.sample.name}' 'cancer_type' '{cancer_type}' left out of 'Readset' '{readset.name}' info: "
                f"oncoanalyser takes no spaces, ';', ':' or ',' in it."
            )
    return {
        "group_id": group.name,
        "subject_id": group.specimen.name,
        "sample_id": readset.sample.name,
        "sample_type": "tumor" if readset.sample.tumour else "normal",
        "sequence_type": readset.experiment.nucleic_acid_type.value.lower(),
        "filetype": "fastq",
        "info": info,
        "filepath": f"{file_map['R1']};{file_map['R2']}"
    }


def digest_pair_file(project_id: str, digest_data, session):
    """
    Digesting pair file fields for GenPipes

    Expects:
        - experiment_nucleic_acid_type
        - Specimen/Sample/Readset identifiers
    Returns:
        - A list of specimen/sample tumor-normal pairs, one row per tumour/normal association.
          Pairs come from the sample groups: every tumour and normal of a group. A tumour in no group
          falls back to the normals of its specimen that are in no group either.
    """
    ret = {
        "DB_ACTION_WARNING": [],
        "DB_ACTION_OUTPUT": []
    }

    nucleic_acid_type = digest_data.get(vb.EXPERIMENT_NUCLEIC_ACID_TYPE)
    # Check if the nucleic acid type is valid
    nucleic_acid_type = nucleic_acid_type_exists(nucleic_acid_type)

    # Collect samples from all sources
    samples = (
        select_samples_from_specimens(session, ret, digest_data, nucleic_acid_type, project_id) +
        select_samples_from_samples(session, ret, digest_data, nucleic_acid_type, project_id) +
        select_samples_from_readsets(session, ret, digest_data, nucleic_acid_type, project_id)
    )

    # Same sample can be selected through several identifiers
    samples = list({sample.id: sample for sample in samples}.values())

    selected_ids = {sample.id for sample in samples}
    groups = {sample.id: {group.id for group in sample.live_sample_groups} for sample in samples}
    for sample in samples:
        for group in sample.live_sample_groups:
            for member in group.live_samples:
                has_type = any(r.experiment.nucleic_acid_type == nucleic_acid_type for r in member.readsets if not r.deleted and not r.deprecated)
                if member.id not in selected_ids and member.tumour != sample.tumour and has_type:
                    ret["DB_ACTION_WARNING"].append(
                        f"'Sample' '{sample.name}' is grouped with 'Sample' '{member.name}' in 'SampleGroup' '{group.name}', which is not part of the selection. Ignoring this pair."
                    )

    tumours = [sample for sample in samples if sample.tumour]
    normals = [sample for sample in samples if not sample.tumour]
    paired_normals = set()

    for tumour in tumours:
        partners = [normal for normal in normals if groups[tumour.id] & groups[normal.id]]
        if not groups[tumour.id]:
            # Fallback for a tumour in no group: pair by specimen
            partners = [
                normal for normal in normals
                if normal.specimen_id == tumour.specimen_id and not groups[normal.id]
            ]
        if not partners:
            ret["DB_ACTION_OUTPUT"].append({
                "Specimen": tumour.specimen.name,
                "Sample_N": None,
                "Sample_T": tumour.name
            })
        for normal in partners:
            paired_normals.add(normal.name)
            ret["DB_ACTION_OUTPUT"].append({
                "Specimen": tumour.specimen.name,
                "Sample_N": normal.name,
                "Sample_T": tumour.name
            })

    for normal in normals:
        if normal.name not in paired_normals:
            ret["DB_ACTION_OUTPUT"].append({
                "Specimen": normal.specimen.name,
                "Sample_N": normal.name,
                "Sample_T": None
            })

    if not ret["DB_ACTION_WARNING"]:
        ret.pop("DB_ACTION_WARNING")

    return ret  # Let Flask jsonify this


def digest_unanalyzed(project_id: str, digest_data, session):
    """
    Getting unanalyzed samples or readsets for GenPipes

    Expects:
        - One of: sample_name, sample_id, readset_name, readset_id
        - experiment_nucleic_acid_type
        - Optional: run_id or run_name
    Returns:
        - List of unanalyzed sample or readset identifiers
    """
    # if isinstance(project_id, str):
    #     project_id = [project_id]

    ret = {
        "DB_ACTION_WARNING": [],
        "DB_ACTION_OUTPUT": []
    }

    sample_name_flag = digest_data.get(vb.SAMPLE_NAME)
    sample_id_flag = digest_data.get(vb.SAMPLE_ID)
    readset_name_flag = digest_data.get(vb.READSET_NAME)
    readset_id_flag = digest_data.get(vb.READSET_ID)
    run_id = digest_data.get(vb.RUN_ID)
    run_name = digest_data.get(vb.RUN_NAME)
    experiment_nucleic_acid_type = digest_data.get(vb.EXPERIMENT_NUCLEIC_ACID_TYPE)
    location_endpoint = digest_data.get(vb.LOCATION_ENDPOINT)

    # Check if the location endpoint exists in the database
    experiment_nucleic_acid_type = nucleic_acid_type_exists(experiment_nucleic_acid_type)

    # Resolve run_name to run_id if needed
    if run_name and not run_id:
        try:
            run_id = name_to_id("Run", run_name)[0]
        except Exception:
            raise DidNotFindError(f"'Run' with 'name' '{run_name}' doesn't exist in the database")

    # Determine base query and key
    if sample_name_flag:
        stmt = (
            select(Sample.name)
            .join(Sample.readsets)
            .join(Sample.specimen)
            .join(Specimen.project)
            .where(Project.id == project_id)
        )
        key = "sample_name"
    elif sample_id_flag:
        stmt = (
            select(Sample.id)
            .join(Sample.readsets)
            .join(Sample.specimen)
            .join(Specimen.project)
            .where(Project.id == project_id)
        )
        key = "sample_id"
    elif readset_name_flag:
        stmt = (
            select(Readset.name)
            .join(Readset.sample)
            .join(Sample.specimen)
            .join(Specimen.project)
            .where(Project.id == project_id)
        )
        key = "readset_name"
    elif readset_id_flag:
        stmt = (
            select(Readset.id)
            .join(Readset.sample)
            .join(Sample.specimen)
            .join(Specimen.project)
            .where(Project.id == project_id)
        )
        key = "readset_id"
    else:
        raise RequestError(argument="sample_name, sample_id, readset_name or readset_id")

    # Base filters
    stmt = stmt.where(
        Readset.state == StateEnum("VALID"),
        Readset.deprecated.is_(False),
        Readset.deleted.is_(False),
    )

    # Unanalyzed: no live analysis operation (see ingest_analysis) linked to the readset
    stmt = stmt.where(~Readset.operations.any(and_(
        Operation.analysis.is_(True),
        Operation.deprecated.is_(False),
        Operation.deleted.is_(False),
    )))

    # Optional filters
    if run_id:
        stmt = stmt.join(Readset.run).where(Run.id == run_id)

    if experiment_nucleic_acid_type:
        stmt = stmt.join(Readset.experiment).where(Experiment.nucleic_acid_type == experiment_nucleic_acid_type)

    results = session.scalars(stmt).all()

    ret["DB_ACTION_OUTPUT"].append({
        "location_endpoint": location_endpoint,
        "experiment_nucleic_acid_type": experiment_nucleic_acid_type.to_json(),
        key: results
    })

    if not ret["DB_ACTION_WARNING"]:
        ret.pop("DB_ACTION_WARNING")

    return ret  # Let Flask jsonify this


def digest_delivery(project_id: str, digest_data, session):
    """
    Getting delivery samples or readsets for GenPipes

    Expects:
        - experiment_nucleic_acid_type
        - Specimen/Sample/Readset identifiers
        - Optional location_endpoint
    Returns:
        - Structured delivery information including files, metrics, and operations
    """
    location_endpoint = digest_data.get(vb.LOCATION_ENDPOINT)
    # Check if the location endpoint exists in the database
    endpoint_exists(session, location_endpoint)

    nucleic_acid_type = digest_data.get(vb.EXPERIMENT_NUCLEIC_ACID_TYPE)
    # Check if the nucleic acid type is valid
    nucleic_acid_type = nucleic_acid_type_exists(nucleic_acid_type)

    ret = {
        "DB_ACTION_WARNING": [],
        "DB_ACTION_OUTPUT": []
    }

    readsets = (
        select_readsets_from_specimens(session, ret, digest_data, nucleic_acid_type, project_id) +
        select_readsets_from_samples(session, ret, digest_data, nucleic_acid_type, project_id) +
        select_readsets_from_readsets(session, ret, digest_data, nucleic_acid_type, project_id)
    )

    operation_config_ids = set()

    operations = []
    specimens = []
    sample_metric_ids = {}

    for readset in readsets:
        readset_files = []
        readset_metrics = []

        # Collect operations
        for operation in readset.operations:
            op_config = operation.operation_config
            if op_config and op_config.id not in operation_config_ids:
                if operation.cmd_line and op_config.data:
                    operations.append({
                        "cmd_line": operation.cmd_line,
                        "config_data": op_config.data.decode("utf-8")
                    })
                operation_config_ids.add(op_config.id)

        # Collect deliverable files
        for file in readset.files:
            if file.deliverable and not file.deleted:
                file_uri = None
                if location_endpoint:
                    for location in file.locations:
                        if location.endpoint == location_endpoint and not location.deleted:
                            file_uri = location.uri.split("://")[-1]
                            break
                if file_uri:
                    readset_files.append({
                        "name": file.name,
                        "location": file_uri
                    })
                else:
                    ret["DB_ACTION_WARNING"].append(
                        f"Looking for 'File' '{file.name}' for 'Sample' '{readset.sample.name}' and 'Readset' '{readset.name}' in '{location_endpoint}', file only exists on {[l.endpoint for l in file.locations]}."
                    )

        # Collect deliverable metrics: a sample's (or several samples') metric goes once on the sample, below
        sample_metrics = []
        for metric in readset.metrics:
            if metric.deliverable and not metric.deprecated and not metric.deleted:
                metric_json = {
                    "name": metric.name,
                    "value": metric.value,
                    "aggregate": metric.aggregate.to_json() if metric.aggregate else None,
                    "flag": metric.flag.to_json() if metric.flag else None
                }
                level = metric_level(metric.job.operation.name, metric.name)
                if level in ("SAMPLE", "SAMPLE_GROUP"):
                    if level == "SAMPLE_GROUP":
                        metric_json["sample"] = sorted({r.sample.name for r in metric.readsets})
                    sample_metrics.append((metric.id, metric_json))
                else:
                    readset_metrics.append(metric_json)

        # Build nested structure
        sample_name = readset.sample.name
        specimen_name = readset.sample.specimen.name

        # Find or create specimen entry
        specimen_entry = next((s for s in specimens if s["name"] == specimen_name), None)
        if not specimen_entry:
            specimen_entry = {
                "name": specimen_name,
                "cohort": readset.sample.specimen.cohort,
                "institution": readset.sample.specimen.institution,
                "sample": []
            }
            specimens.append(specimen_entry)

        # Find or create sample entry
        sample_entry = next((s for s in specimen_entry["sample"] if s["name"] == sample_name), None)
        if not sample_entry:
            sample_entry = {
                "name": sample_name,
                "tumour": readset.sample.tumour,
                "metric": [],
                "readset": []
            }
            specimen_entry["sample"].append(sample_entry)
            sample_metric_ids[sample_name] = set()
        for metric_id, metric_json in sample_metrics:
            if metric_id not in sample_metric_ids[sample_name]:
                sample_metric_ids[sample_name].add(metric_id)
                sample_entry["metric"].append(metric_json)

        if not readset_files:
            ret["DB_ACTION_WARNING"].append(
                f"No deliverable files found for 'Sample' '{sample_name}' and 'Readset' '{readset.name}' on 'LocationEndpoint' '{location_endpoint}'."
            )
        # Append readset info
        sample_entry["readset"].append({
            "name": readset.name,
            "file": readset_files,
            "metric": readset_metrics
        })

    ret["DB_ACTION_OUTPUT"].append(
        {
            "location_endpoint": location_endpoint,
            "experiment_nucleic_acid_type": nucleic_acid_type.value,
            "operation": operations,
            "specimen": specimens
        }
    )

    if not ret["DB_ACTION_WARNING"]:
        ret.pop("DB_ACTION_WARNING")

    return ret  # Let Flask jsonify this
