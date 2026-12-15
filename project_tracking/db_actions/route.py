"""
This module contains functions to interact with the database for project tracking via route.
"""
# Standard library
import logging

# Third-party
from sqlalchemy import select, and_
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import selectinload

# Local modules
from .errors import Error, error_reference
from .utils import find_project_by_name, to_enum
from ..model import (
    Project,
    Specimen,
    Sample,
    Readset,
    Experiment,
    Operation,
    Job,
    Metric,
    File,
    Location,
    StateEnum,
    readset_file,
    readset_job,
    readset_metric,
    readset_operation,
    )

logger = logging.getLogger(__name__)

# Listing routes return at most PAGE_SIZE rows a request unless asked for another 'limit', at most MAX_PAGE_SIZE
PAGE_SIZE, MAX_PAGE_SIZE = 50000, 100000


def page(session, stmt, model, limit=None, after_id=None):
    """
    Rows of stmt with an id above after_id, by id, at most limit (PAGE_SIZE by default), and next_after_id: the
    last row's id when more rows remain, else None. stmt must not repeat a row (no join to a list).
    """
    size = limit or PAGE_SIZE
    if after_id is not None:
        stmt = stmt.where(model.id > after_id)
    rows = session.execute(stmt.order_by(model.id).limit(size + 1)).scalars().all()
    if len(rows) > size:
        return rows[:size], rows[size - 1].id
    return rows, None


def linked_to_project(item_column, readset_column, project_id, readset_filter=None, after_id=None):
    """
    Subquery of item_column (e.g. readset_file.c.file_id) for the items linked to a readset of project_id, and
    matching readset_filter if given. A subquery rather than joins: no DISTINCT over a whole table. after_id, when
    item_column is the id being paged: without it each page's subquery reads the link table from its first id.
    """
    stmt = (
        select(item_column)
        .join(Readset, Readset.id == readset_column)
        .join(Readset.sample)
        .join(Sample.specimen)
        .where(Specimen.project_id.in_(project_id))
    )
    if after_id is not None:
        stmt = stmt.where(item_column > after_id)
    return stmt if readset_filter is None else stmt.where(readset_filter)


def readset_scope(readset_column, specimen_id=None, sample_id=None, readset_id=None):
    """The filter on the linked readsets for the first of specimen_id, sample_id, readset_id given, or None."""
    if specimen_id:
        return Specimen.id.in_([specimen_id] if isinstance(specimen_id, int) else specimen_id)
    if sample_id:
        return Sample.id.in_([sample_id] if isinstance(sample_id, int) else sample_id)
    if readset_id:
        return readset_column.in_([readset_id] if isinstance(readset_id, int) else readset_id)
    return None


def projects(project_id, session, deprecated=False, deleted=False):
    """
    Fetching all projects in the database.
    If project_id is provided, fetch only that project.
    Returns a list of Project objects.
    """
    ret = {
        "DB_ACTION_WARNING": [],
        "DB_ACTION_OUTPUT": []
    }

    if isinstance(project_id, str):
        project_id = [project_id]

    stmt = (
        select(Project)
        .where(Project.deprecated.is_(deprecated), Project.deleted.is_(deleted))
        .group_by(Project.id)
    ).distinct()

    if project_id:
        if isinstance(project_id, int):
            project_id = [project_id]
        stmt = stmt.where(Project.id.in_(project_id))

    result = session.execute(stmt.order_by(Project.id)).scalars().all()

    if not result:
        ret["DB_ACTION_WARNING"].append(
            f"No projects found with the following criteria: "
            f"project_id={project_id}, "
            f"deprecated={deprecated}, "
            f"deleted={deleted}"
        )
    else:
        ret["DB_ACTION_OUTPUT"].extend(result)
    if not ret["DB_ACTION_WARNING"]:
        ret.pop("DB_ACTION_WARNING")

    return ret

def metrics(project_id, session, deliverable=None, specimen_id=None, sample_id=None, readset_id=None, metric_id=None,
            deprecated=False, deleted=False, load_relationships=True, limit=None, after_id=None):
    """
    Fetching all metrics that are part of the project or specimen or sample or readset. load_relationships loads
    each metric's readsets, samples and specimens (for readset_ids, sample_ids, specimen_ids).
    """
    ret = {
        "DB_ACTION_WARNING": [],
        "DB_ACTION_OUTPUT": []
    }

    if isinstance(project_id, str):
        project_id = [project_id]

    stmt = select(Metric).where(
        Metric.deprecated.is_(deprecated),
        Metric.deleted.is_(deleted),
    )
    if metric_id:
        if isinstance(metric_id, int):
            metric_id = [metric_id]
        stmt = stmt.where(Metric.id.in_(metric_id))
        readset_filter = None
    else:
        readset_filter = readset_scope(readset_metric.c.readset_id, specimen_id, sample_id, readset_id)
    stmt = stmt.where(Metric.id.in_(
        linked_to_project(readset_metric.c.metric_id, readset_metric.c.readset_id, project_id, readset_filter, after_id)
    ))
    if load_relationships:
        stmt = stmt.options(selectinload(Metric.readsets).selectinload(Readset.sample).selectinload(Sample.specimen))
    if deliverable is not None:
        # Filter metrics based on deliverable status
        stmt = stmt.where(Metric.deliverable.is_(deliverable))

    result, ret["next_after_id"] = page(session, stmt, Metric, limit, after_id)

    if not result:
        ret["DB_ACTION_WARNING"].append(
            f"No metrics found with the following criteria: "
            f"project_id={project_id}, "
            f"deliverable={deliverable}, "
            f"specimen_id={specimen_id}, "
            f"sample_id={sample_id}, "
            f"readset_id={readset_id}, "
            f"metric_id={metric_id}, "
            f"deprecated={deprecated}, "
            f"deleted={deleted}"
        )
    else:
        ret["DB_ACTION_OUTPUT"].extend(result)
    if not ret["DB_ACTION_WARNING"]:
        ret.pop("DB_ACTION_WARNING")

    return ret


def files(project_id, session, deliverable=None, specimen_id=None, sample_id=None, readset_id=None, file_id=None,
          state=None, deprecated=False, deleted=False, load_relationships=True, limit=None, after_id=None):
    """
    Fetching all files that are linked to readset. load_relationships loads each file's readsets, samples and
    specimens (for readset_ids, sample_ids, specimen_ids).
    """
    ret = {
        "DB_ACTION_WARNING": [],
        "DB_ACTION_OUTPUT": []
    }

    if isinstance(project_id, str):
        project_id = [project_id]

    stmt = select(File).where(
        File.deprecated.is_(deprecated),
        File.deleted.is_(deleted),
    )
    if file_id:
        if isinstance(file_id, int):
            file_id = [file_id]
        stmt = stmt.where(File.id.in_(file_id))
        readset_filter = None
    else:
        readset_filter = readset_scope(readset_file.c.readset_id, specimen_id, sample_id, readset_id)
    stmt = stmt.where(File.id.in_(
        linked_to_project(readset_file.c.file_id, readset_file.c.readset_id, project_id, readset_filter, after_id)
    ))
    if load_relationships:
        stmt = stmt.options(selectinload(File.readsets).selectinload(Readset.sample).selectinload(Sample.specimen))
    if deliverable is not None:
        # Filter files based on deliverable status
        stmt = stmt.where(File.deliverable.is_(deliverable))
    if state is not None:
        # Filter files based on state
        stmt = stmt.where(File.state == to_enum(StateEnum, state))

    result, ret["next_after_id"] = page(session, stmt, File, limit, after_id)

    if not result:
        ret["DB_ACTION_WARNING"].append(
            f"No files found with the following criteria: "
            f"project_id={project_id}, "
            f"state={state}, "
            f"deliverable={deliverable}, "
            f"specimen_id={specimen_id}, "
            f"sample_id={sample_id}, "
            f"readset_id={readset_id}, "
            f"file_id={file_id}, "
            f"deprecated={deprecated}, "
            f"deleted={deleted}"
        )
    else:
        ret["DB_ACTION_OUTPUT"].extend(result)
    if not ret["DB_ACTION_WARNING"]:
        ret.pop("DB_ACTION_WARNING")

    return ret

def locations(project_id, session, file_id=None, location_id=None, deprecated=False, deleted=False,
              load_relationships=True, limit=None, after_id=None, uri_condition=None):
    """
    Fetching all locations that are linked to file. load_relationships loads each location's file, readsets,
    samples and specimens (for readset_ids, sample_ids, specimen_ids); without it only the locations are loaded,
    which keeps a whole-project listing fast and small.
    """
    ret = {
        "DB_ACTION_WARNING": [],
        "DB_ACTION_OUTPUT": []
    }

    if isinstance(project_id, str):
        project_id = [project_id]

    stmt = select(Location).where(
        Location.deprecated.is_(deprecated),
        Location.deleted.is_(deleted),
        Location.file_id.in_(linked_to_project(readset_file.c.file_id, readset_file.c.readset_id, project_id)),
    )
    if load_relationships:
        stmt = stmt.options(
            selectinload(Location.file)
            .selectinload(File.readsets)
            .selectinload(Readset.sample)
            .selectinload(Sample.specimen)
        )

    if file_id:
        if isinstance(file_id, int):
            file_id = [file_id]
        stmt = stmt.where(Location.file_id.in_(file_id))

    if location_id:
        if isinstance(location_id, int):
            location_id = [location_id]
        stmt = stmt.where(Location.id.in_(location_id))
    if uri_condition is not None:
        # In the paged query itself: a broad regex never builds a list of millions of ids
        stmt = stmt.where(uri_condition)

    result, ret["next_after_id"] = page(session, stmt, Location, limit, after_id)

    if not result:
        ret["DB_ACTION_WARNING"].append(
            f"No file locations found with the following criteria: "
            f"project_id={project_id}, "
            f"file_id={file_id}, "
            f"location_id={location_id}, "
            f"deprecated={deprecated}, "
            f"deleted={deleted}"
        )
    else:
        ret["DB_ACTION_OUTPUT"].extend(result)
    if not ret["DB_ACTION_WARNING"]:
        ret.pop("DB_ACTION_WARNING")

    return ret


def operations(project_id, session, operation_id=None, readset_id=None, deprecated=False, deleted=False,
               load_relationships=True, limit=None, after_id=None):
    """
    Fetching all operations that are linked to readset. load_relationships loads each operation's readsets
    (for readset_ids).
    """
    ret = {
        "DB_ACTION_WARNING": [],
        "DB_ACTION_OUTPUT": []
    }

    if isinstance(project_id, str):
        project_id = [project_id]

    stmt = select(Operation).where(
        Operation.deprecated.is_(deprecated),
        Operation.deleted.is_(deleted),
        Operation.project_id.in_(project_id)
    )

    if operation_id:
        if isinstance(operation_id, int):
            operation_id = [operation_id]
        stmt = stmt.where(Operation.id.in_(operation_id))
    elif readset_id:
        if isinstance(readset_id, int):
            readset_id = [readset_id]
        stmt = stmt.where(Operation.id.in_(
            select(readset_operation.c.operation_id).where(readset_operation.c.readset_id.in_(readset_id))
        ))
    if load_relationships:
        stmt = stmt.options(selectinload(Operation.readsets))

    result, ret["next_after_id"] = page(session, stmt, Operation, limit, after_id)

    if not result:
        ret["DB_ACTION_WARNING"].append(
            f"No operations found with the following criteria: "
            f"project_id={project_id}, "
            f"operation_id={operation_id}, "
            f"readset_id={readset_id}, "
            f"deprecated={deprecated}, "
            f"deleted={deleted}"
        )
    else:
        ret["DB_ACTION_OUTPUT"].extend(result)
    if not ret["DB_ACTION_WARNING"]:
        ret.pop("DB_ACTION_WARNING")

    return ret


def jobs(project_id, session, job_id=None, readset_id=None, deprecated=False, deleted=False, load_relationships=True,
         limit=None, after_id=None):
    """
    Fetching all jobs that are linked to readset. load_relationships loads each job's readsets (for readset_ids).
    """
    ret = {
        "DB_ACTION_WARNING": [],
        "DB_ACTION_OUTPUT": []
    }

    if isinstance(project_id, str):
        project_id = [project_id]

    stmt = select(Job).where(
        Job.deprecated.is_(deprecated),
        Job.deleted.is_(deleted),
        Job.operation_id.in_(select(Operation.id).where(Operation.project_id.in_(project_id)))
    )

    if job_id:
        if isinstance(job_id, int):
            job_id = [job_id]
        stmt = stmt.where(Job.id.in_(job_id))
    elif readset_id:
        if isinstance(readset_id, int):
            readset_id = [readset_id]
        stmt = stmt.where(Job.id.in_(select(readset_job.c.job_id).where(readset_job.c.readset_id.in_(readset_id))))
    if load_relationships:
        stmt = stmt.options(selectinload(Job.readsets))

    result, ret["next_after_id"] = page(session, stmt, Job, limit, after_id)

    if not result:
        ret["DB_ACTION_WARNING"].append(
            f"No jobs found with the following criteria: "
            f"project_id={project_id}, "
            f"job_id={job_id}, "
            f"readset_id={readset_id}, "
            f"deprecated={deprecated}, "
            f"deleted={deleted}"
        )
    else:
        ret["DB_ACTION_OUTPUT"].extend(result)
    if not ret["DB_ACTION_WARNING"]:
        ret.pop("DB_ACTION_WARNING")

    return ret


def readsets(project_id, session, specimen_id=None, sample_id=None, readset_id=None, deprecated=False, deleted=False,
             load_relationships=True, limit=None, after_id=None):
    """
    Fetching all readsets that are part of a given project and linked to a specimen, sample, or readset.
    load_relationships loads each readset's sample, specimen and experiment (for specimen_id, nucleic_acid_type).
    """
    ret = {
        "DB_ACTION_WARNING": [],
        "DB_ACTION_OUTPUT": []
    }

    if isinstance(project_id, str):
        project_id = [project_id]

    # One sample and one specimen per readset: the joins don't repeat a readset, no DISTINCT needed
    stmt = (
        select(Readset)
        .join(Readset.sample)
        .join(Sample.specimen)
        .where(
            Readset.deprecated.is_(deprecated),
            Readset.deleted.is_(deleted),
            Specimen.project_id.in_(project_id)
        )
    )
    if load_relationships:
        stmt = stmt.options(
            selectinload(Readset.sample).selectinload(Sample.specimen),
            selectinload(Readset.experiment)
        )

    if specimen_id:
        if isinstance(specimen_id, int):
            specimen_id = [specimen_id]
        # Fetch readsets by specimen_id
        stmt = stmt.where(Specimen.id.in_(specimen_id))
    elif sample_id:
        if isinstance(sample_id, int):
            sample_id = [sample_id]
        # Fetch readsets by sample_id
        stmt = stmt.where(Sample.id.in_(sample_id))
    elif readset_id:
        if isinstance(readset_id, int):
            readset_id = [readset_id]
        # Fetch readsets by readset_id
        stmt = stmt.where(Readset.id.in_(readset_id))

    result, ret["next_after_id"] = page(session, stmt, Readset, limit, after_id)

    if not result:
        ret["DB_ACTION_WARNING"].append(
            f"No readsets found with the following criteria: "
            f"project_id={project_id}, "
            f"specimen_id={specimen_id}, "
            f"sample_id={sample_id}, "
            f"readset_id={readset_id}, "
            f"deprecated={deprecated}, "
            f"deleted={deleted}"
        )
    else:
        ret["DB_ACTION_OUTPUT"].extend(result)
    if not ret["DB_ACTION_WARNING"]:
        ret.pop("DB_ACTION_WARNING")

    return ret


def specimens(project_id, session, specimen_id=None, sample_id=None, readset_id=None, deprecated=False, deleted=False):
    """
    Fetching all specimens in the database that are part of a given project and linked to a specimen, sample, or readset.
    """
    ret = {
        "DB_ACTION_WARNING": [],
        "DB_ACTION_OUTPUT": []
    }

    if isinstance(project_id, str):
        project_id = [project_id]

    stmt = (
        select(Specimen)
        .where(Specimen.deprecated.is_(deprecated), Specimen.deleted.is_(deleted))
        .join(Specimen.project)
        .where(Project.id.in_(project_id))
        .group_by(Specimen.id)
    ).distinct()

    if specimen_id:
        if isinstance(specimen_id, int):
            specimen_id = [specimen_id]
        # Fetch specimens by specimen_id
        stmt = stmt.where(Specimen.id.in_(specimen_id))
    elif sample_id:
        if isinstance(sample_id, int):
            sample_id = [sample_id]
        # Fetch specimens by sample_id
        stmt = stmt.join(Specimen.samples).where(Sample.id.in_(sample_id))
    elif readset_id:
        if isinstance(readset_id, int):
            readset_id = [readset_id]
        # Fetch specimens by readset_id
        stmt = stmt.join(Specimen.samples).join(Sample.readsets).where(Readset.id.in_(readset_id))

    result = session.execute(stmt.order_by(Specimen.id)).scalars().all()

    if not result:
        ret["DB_ACTION_WARNING"].append(
            f"No specimens found with the following criteria: "
            f"project_id={project_id}, "
            f"specimen_id={specimen_id}, "
            f"sample_id={sample_id}, "
            f"readset_id={readset_id}, "
            f"deprecated={deprecated}, "
            f"deleted={deleted}"
        )
    else:
        ret["DB_ACTION_OUTPUT"].extend(result)
    if not ret["DB_ACTION_WARNING"]:
        ret.pop("DB_ACTION_WARNING")

    return ret


def samples(project_id, session, specimen_id=None, sample_id=None, readset_id=None, tumour=None, deprecated=False, deleted=False):
    """
    Fetching all projects in database still need to check if sample are part of project when both are provided
    """
    ret = {
        "DB_ACTION_WARNING": [],
        "DB_ACTION_OUTPUT": []
    }

    if isinstance(project_id, str):
        project_id = [project_id]

    stmt = (
        select(Sample)
        .where(Sample.deprecated.is_(deprecated), Sample.deleted.is_(deleted))
        .join(Sample.specimen)
        .join(Specimen.project)
        .where(Project.id.in_(project_id))
        .group_by(Sample.id)
    ).distinct()

    if tumour is not None:
        # Filter samples based on tumour status
        stmt = stmt.where(Sample.tumour.is_(tumour))

    if specimen_id:
        if isinstance(specimen_id, int):
            specimen_id = [specimen_id]
        # Fetch samples by specimen_id
        stmt = stmt.where(Specimen.id.in_(specimen_id))
    elif sample_id:
        if isinstance(sample_id, int):
            sample_id = [sample_id]
        # Fetch samples by sample_id
        stmt = stmt.where(Sample.id.in_(sample_id))
    elif readset_id:
        if isinstance(readset_id, int):
            readset_id = [readset_id]
        # Fetch samples by readset_id
        stmt = stmt.join(Sample.readsets).where(Readset.id.in_(readset_id))

    result = session.execute(stmt.order_by(Sample.id)).scalars().all()

    if not result:
        ret["DB_ACTION_WARNING"].append(
            f"No samples found with the following criteria: "
            f"project_id={project_id}, "
            f"specimen_id={specimen_id}, "
            f"sample_id={sample_id}, "
            f"readset_id={readset_id}, "
            f"tumour={tumour}, "
            f"deprecated={deprecated}, "
            f"deleted={deleted}"
        )
    else:
        ret["DB_ACTION_OUTPUT"].extend(result)
    if not ret["DB_ACTION_WARNING"]:
        ret.pop("DB_ACTION_WARNING")

    return ret


def samples_pair(project_id, session, pair: bool, specimen_id=None, deprecated=False, deleted=False):
    """
    Fetching samples that are part of a pair based on specimen ID.
    If pair is True, returns samples where experiment.nucleic_acid_type is 'DNA' and specimen_id is provided.
    If pair is False, returns samples that do not have a pair.
    """
    ret = {
        "DB_ACTION_WARNING": [],
        "DB_ACTION_OUTPUT": []
    }

    if isinstance(project_id, str):
        project_id = [project_id]

    stmt = (
        select(Sample)
        .where(Sample.deprecated.is_(deprecated), Sample.deleted.is_(deleted))
        .join(Sample.readsets)
        .join(Readset.experiment)
        .where(Experiment.nucleic_acid_type == 'DNA')
        .join(Sample.specimen)
        .join(Specimen.project)
        .where(Project.id.in_(project_id))
        .group_by(Sample.id)
    ).distinct()

    if specimen_id:
        if isinstance(specimen_id, int):
            specimen_id = [specimen_id]
        stmt = stmt.where(Specimen.id.in_(specimen_id))

    result = session.execute(stmt.order_by(Sample.id)).scalars().all()

    if not result:
        ret["DB_ACTION_WARNING"].append(
            f"No samples found with the following criteria: "
            f"project_id={project_id}, "
            f"pair={pair}, "
            f"specimen_id={specimen_id}, "
            f"deprecated={deprecated}, "
            f"deleted={deleted}"
        )
    else:
        ret["DB_ACTION_OUTPUT"].extend(result)
        if not ret["DB_ACTION_WARNING"]:
            ret.pop("DB_ACTION_WARNING")
        if pair and len(result) == 2:
            return ret
        if not pair and len(result) != 2:
            return ret

    return ret


def create_project(project_name, session, ext_id=None, ext_src=None):
    """
    Creating new project
    Returns project even if it already exist, also when the name only differs by case (project names are
    matched ignoring case, like the database routing)
    """

    ret = {
        "DB_ACTION_WARNING": [],
        "DB_ACTION_OUTPUT": []
    }

    # Check if the project already exists
    stmt = select(Project).filter_by(name=project_name)
    result = find_project_by_name(session, project_name)
    if result is not None and result.name != project_name:
        ret["DB_ACTION_WARNING"].append(f"'Project' '{result.name}' already exists: '{project_name}' not created.")

    if not result:
        # Create a new project if it doesn't exist
        project = Project(name=project_name, ext_id=ext_id, ext_src=ext_src)
        session.add(project)

        try:
            session.commit()
        except SQLAlchemyError as error:
            session.rollback()
            reference = error_reference()
            logger.error("Could not commit project %s (reference %s): %s", project_name, reference, error)
            raise Error(message=f"'Project' '{project_name}' not created: the database refused it "
                                f"(reference {reference}).", status_code=500) from error

        # Re-query to get the project newly created
        result = session.scalars(stmt).first()

    ret["DB_ACTION_OUTPUT"].append(result)

    if not ret["DB_ACTION_WARNING"]:
        ret.pop("DB_ACTION_WARNING")

    return ret
