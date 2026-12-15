"""
How analysis ingest decides a file already exists (issue #82): the path (location uri) is the file's identity, as
on disk, and a job reported again from a cache (e.g. Nextflow -resume) is the same job.
"""
import copy

import pytest
from sqlalchemy import select

from project_tracking import db_actions, model, vocabulary as vb
from project_tracking.db_actions.errors import RequestError

T1, T2, T3, T4 = "2026-12-01 10:00:00", "2026-12-01 11:00:00", "2026-12-01 12:00:00", "2026-12-01 13:00:00"
A, B, C = "a" * 32, "b" * 32, "c" * 32
ROOT = "beluga:///project/MAIN/G1/results/"


@pytest.fixture
def project(not_app_db, run_processing_json):
    name = run_processing_json[vb.PROJECT_NAME]
    db_actions.create_project(name, session=not_app_db)
    project_id = db_actions.name_to_id("Project", name, session=not_app_db)[0]
    db_actions.ingest_run_processing(project_id, copy.deepcopy(run_processing_json), not_app_db)
    return project_id


def launch(genpipes_json, cmd_line, jobs):
    """
    genpipes_json as one launch: cmd_line, and jobs [(name, start, stop, readset indexes, [(path, md5sum), ...])]
    listed under each of their readsets (the sample of genpipes_json has 3).
    """
    data = copy.deepcopy(genpipes_json)
    data[vb.OPERATION_CMD_LINE] = cmd_line
    sample = data[vb.SAMPLE][0]
    for index, readset in enumerate(sample[vb.READSET]):
        readset[vb.JOB] = [
            {vb.JOB_NAME: name, vb.JOB_STATUS: "COMPLETED", vb.JOB_START: start, vb.JOB_STOP: stop,
             vb.FILE: [{vb.FILE_NAME: path.rsplit("/", 1)[-1], vb.LOCATION_URI: ROOT + path, vb.FILE_MD5SUM: md5sum}
                       for path, md5sum in files]}
            for name, start, stop, readsets, files in jobs if index in readsets
        ]
    return data


def send(session, project, genpipes_json, cmd_line, jobs):
    return db_actions.ingest_analysis(project, launch(genpipes_json, cmd_line, jobs), session)


def files_at(session, path):
    """(md5sum, deprecated, uris) of every file named like path, oldest first."""
    name = path.rsplit("/", 1)[-1]
    files = session.execute(select(model.File).where(model.File.name == name).order_by(model.File.id)).scalars()
    return [(f.md5sum, f.deprecated, sorted(loc.uri for loc in f.locations if not loc.deleted)) for f in files]


def jobs_named(session, name):
    return session.execute(select(model.Job).where(model.Job.name == name)).scalars().all()


def test_relaunch_from_cache_keeps_one_file_and_one_job(not_app_db, genpipes_json, project):
    """A relaunch re-listing a cached task and its output: same job, same file, nothing duplicated."""
    task = ("amber", T1, T2, [0], [("amber/amber.version", A)])
    send(not_app_db, project, genpipes_json, "run 1", [task])

    result = send(not_app_db, project, genpipes_json, "run 2", [task])

    assert files_at(not_app_db, "amber/amber.version") == [(A, False, [ROOT + "amber/amber.version"])]
    assert len(jobs_named(not_app_db, "amber")) == 1
    assert any("1 job(s) are the same tasks" in w for w in result["DB_ACTION_WARNING"])


def test_a_file_made_from_several_readsets_is_one_file(not_app_db, genpipes_json, project):
    send(not_app_db, project, genpipes_json, "run 1", [("purple", T1, T2, [0, 1, 2], [("purple/S.purple.qc", A)])])

    file = not_app_db.execute(select(model.File).where(model.File.name == "S.purple.qc")).scalar_one()
    assert len(file.readsets) == 3


def test_path_written_again_supersedes_the_old_file(not_app_db, genpipes_json, project):
    send(not_app_db, project, genpipes_json, "run 1", [("star", T1, T2, [0], [("star/S.bam", A)])])

    result = send(not_app_db, project, genpipes_json, "run 2", [("star", T3, T4, [0], [("star/S.bam", B)])])

    assert files_at(not_app_db, "star/S.bam") == [(A, True, []), (B, False, [ROOT + "star/S.bam"])]
    old, new = not_app_db.execute(select(model.File).where(model.File.name == "S.bam").order_by(model.File.id)).scalars()
    assert old.extra_metadata["superseded_by"] == new.id
    assert any("superseded_by" in w for w in result["DB_ACTION_WARNING"])


def test_overwritten_file_with_another_live_location_stays_live(not_app_db, genpipes_json, project):
    """Its bytes are still elsewhere (e.g. delivered): the old file keeps that location and stays live."""
    send(not_app_db, project, genpipes_json, "run 1", [("star", T1, T2, [0], [("star/S.bam", A)])])
    old = not_app_db.execute(select(model.File).where(model.File.name == "S.bam")).scalar_one()
    not_app_db.add(model.Location(uri="bucket:///MOH/S.bam", endpoint="bucket", file=old))
    not_app_db.commit()

    send(not_app_db, project, genpipes_json, "run 2", [("star", T3, T4, [0], [("star/S.bam", B)])])

    assert files_at(not_app_db, "star/S.bam") == [(A, False, ["bucket:///MOH/S.bam"]), (B, False, [ROOT + "star/S.bam"])]


def test_older_payload_does_not_replace_newer_bytes(not_app_db, genpipes_json, project):
    send(not_app_db, project, genpipes_json, "run 2", [("star", T3, T4, [0], [("star/S.bam", B)])])

    result = send(not_app_db, project, genpipes_json, "run 1", [("star", T1, T2, [0], [("star/S.bam", A)])])

    assert files_at(not_app_db, "star/S.bam") == [(B, False, [ROOT + "star/S.bam"])]
    assert any("it is older: the file is left as is" in w for w in result["DB_ACTION_WARNING"])


def test_unknown_stored_md5sum_is_another_content(not_app_db, genpipes_json, project):
    """A file stored without md5sum (before they were required) can't be proven the same: the path was written again."""
    first = launch(genpipes_json, "run 1", [("star", T1, T2, [0], [("star/S.bam", None)])])
    first[vb.ALLOW_MISSING_MD5SUM] = True
    db_actions.ingest_analysis(project, first, not_app_db)

    send(not_app_db, project, genpipes_json, "run 2", [("star", T3, T4, [0], [("star/S.bam", B)])])

    assert files_at(not_app_db, "star/S.bam") == [(None, True, []), (B, False, [ROOT + "star/S.bam"])]


def test_dead_file_reported_again_identical_is_restored(not_app_db, genpipes_json, project):
    data = launch(genpipes_json, "run 1", [("star", T1, T2, [0], [("star/S.bam", A)])])
    db_actions.ingest_analysis(project, copy.deepcopy(data), not_app_db)
    file = not_app_db.execute(select(model.File).where(model.File.name == "S.bam")).scalar_one()
    file.deprecated, file.extra_metadata = True, {"superseded_by": 999}
    file.locations[0].deleted = True
    not_app_db.commit()

    result = db_actions.ingest_analysis(project, data, not_app_db)

    assert files_at(not_app_db, "star/S.bam") == [(A, False, [ROOT + "star/S.bam"])]
    assert file.extra_metadata == {}
    assert any("reported again with the same content: restored" in w for w in result["DB_ACTION_WARNING"])


def test_dead_file_reported_with_other_readsets_is_a_new_file(not_app_db, genpipes_json, project):
    send(not_app_db, project, genpipes_json, "run 1", [("star", T1, T2, [0], [("star/S.bam", A)])])
    not_app_db.execute(select(model.File).where(model.File.name == "S.bam")).scalar_one().deprecated = True
    not_app_db.commit()

    send(not_app_db, project, genpipes_json, "run 2", [("star", T3, T4, [0, 1], [("star/S.bam", A)])])

    assert files_at(not_app_db, "star/S.bam") == [(A, True, []), (A, False, [ROOT + "star/S.bam"])]


@pytest.mark.parametrize("second_md5sum", [A, B])
def test_same_name_in_two_folders_is_two_files(not_app_db, genpipes_json, project, second_md5sum):
    """GenPipes reuses vague names (e.g. each readset's STAR alignment): two paths are two files, even with one md5sum."""
    send(not_app_db, project, genpipes_json, "run 1", [
        ("star_align.R0", T1, T2, [0], [("alignment/R0/Aligned.sortedByCoord.out.bam", A)]),
        ("star_align.R1", T1, T2, [1], [("alignment/R1/Aligned.sortedByCoord.out.bam", second_md5sum)]),
    ])

    files = files_at(not_app_db, "Aligned.sortedByCoord.out.bam")
    assert [(deprecated, len(uris)) for _, deprecated, uris in files] == [(False, 1), (False, 1)]


def test_one_path_with_two_md5sums_is_refused(not_app_db, genpipes_json, project):
    data = launch(genpipes_json, "run 1", [("purple", T1, T2, [0, 1], [("purple/S.purple.qc", A)])])
    data[vb.SAMPLE][0][vb.READSET][1][vb.JOB][0][vb.FILE][0][vb.FILE_MD5SUM] = B

    with pytest.raises(RequestError) as error:
        db_actions.ingest_analysis(project, data, not_app_db)

    assert any("has several md5sums" in m for m in error.value.message)
    not_app_db.rollback()
    assert files_at(not_app_db, "purple/S.purple.qc") == []


def _star_files(session):
    return session.execute(select(model.File).where(model.File.name.in_(["S.bam", "S_report.pdf"]))
                           .order_by(model.File.id)).scalars().all()


def _renamed(genpipes_json, cmd_line, start, stop, md5sum):
    """A payload sending star/S.bam again under another file name."""
    data = launch(genpipes_json, cmd_line, [("star", start, stop, [0], [("star/S.bam", md5sum)])])
    data[vb.SAMPLE][0][vb.READSET][0][vb.JOB][0][vb.FILE][0][vb.FILE_NAME] = "S_report.pdf"
    return data


def test_same_content_under_another_name_renames_the_file(not_app_db, genpipes_json, project):
    """A name fixed in the payload (dev, djerba 2026-12-02): same path and md5sum, so the same file, renamed."""
    send(not_app_db, project, genpipes_json, "run 1", [("star", T1, T2, [0], [("star/S.bam", A)])])

    result = db_actions.ingest_analysis(project, _renamed(genpipes_json, "run 1", T1, T2, A), not_app_db)

    [file] = _star_files(not_app_db)
    assert (file.name, file.type, file.deprecated, [loc.uri for loc in file.locations]) == (
        "S_report.pdf", "pdf", False, [ROOT + "star/S.bam"])
    assert any("renamed 'S.bam' to 'S_report.pdf'" in w for w in result["DB_ACTION_WARNING"])


def test_older_payload_does_not_rename_the_file(not_app_db, genpipes_json, project):
    send(not_app_db, project, genpipes_json, "run 2", [("star", T3, T4, [0], [("star/S.bam", A)])])

    db_actions.ingest_analysis(project, _renamed(genpipes_json, "run 1", T1, T2, A), not_app_db)

    assert [f.name for f in _star_files(not_app_db)] == ["S.bam"]


def test_another_content_under_another_name_is_a_new_file(not_app_db, genpipes_json, project):
    send(not_app_db, project, genpipes_json, "run 1", [("star", T1, T2, [0], [("star/S.bam", A)])])

    db_actions.ingest_analysis(project, _renamed(genpipes_json, "run 2", T3, T4, B), not_app_db)

    assert [(f.name, f.deprecated) for f in _star_files(not_app_db)] == [("S.bam", True), ("S_report.pdf", False)]


def test_cached_job_needs_known_times(not_app_db, genpipes_json, project):
    """Jobs without start or stop are never taken for the same task."""
    task = ("report", None, T2, [0], [("report/S.html", A)])
    send(not_app_db, project, genpipes_json, "run 1", [task])
    send(not_app_db, project, genpipes_json, "run 2", [task])

    assert len(jobs_named(not_app_db, "report")) == 2


def test_dev_sequence_replayed(not_app_db, genpipes_json, project):
    """
    What the oncoanalyser automation did on dev: a launch, a relaunch with -resume re-making the RNA alignment (a
    silent STAR failure), another relaunch from the cache (a config fix), then the bulk re-send of all three, oldest
    first. One live file per path, one job per task that ran.
    """
    amber = ("amber", T1, T2, [0, 1], [("amber/amber.version", A)])
    launches = [
        launch(genpipes_json, "run 2026-11-30", [amber, ("star", T1, T2, [2], [("star/RT.bam", B)])]),
        launch(genpipes_json, "run 2026-12-01", [amber, ("star", T3, T4, [2], [("star/RT.bam", C)])]),
        launch(genpipes_json, "run 2026-12-02", [amber, ("star", T3, T4, [2], [("star/RT.bam", C)])]),
    ]
    for data in launches + launches:
        db_actions.ingest_analysis(project, copy.deepcopy(data), not_app_db)

    assert files_at(not_app_db, "amber/amber.version") == [(A, False, [ROOT + "amber/amber.version"])]
    assert files_at(not_app_db, "star/RT.bam") == [(B, True, []), (C, False, [ROOT + "star/RT.bam"])]
    assert len(jobs_named(not_app_db, "amber")) == 1
    assert sorted(j.start.hour for j in jobs_named(not_app_db, "star")) == [10, 12]


def test_a_job_of_another_pipeline_is_never_reused(not_app_db, genpipes_json, project):
    """Same job name, times and readset, but another pipeline: a separate job, its files and metrics stay its own."""
    task = ("amber", T1, T2, [0], [("amber/amber.version", A)])
    send(not_app_db, project, genpipes_json, "run 1", [task])
    other = launch(genpipes_json, "run 2", [("amber", T1, T2, [0], [("other/amber.version", B)])])
    other[vb.OPERATION_PIPELINE] = "DnaSeq"
    other[vb.OPERATION_PROTOCOL] = "germline_snv"
    db_actions.ingest_analysis(project, other, not_app_db)

    assert len(jobs_named(not_app_db, "amber")) == 2


def test_an_older_pending_payload_keeps_a_finished_operation_completed(not_app_db, genpipes_json, project):
    """A PENDING payload of a job that has finished since, sent again: the job and its operation stay COMPLETED."""
    send(not_app_db, project, genpipes_json, "run 1", [("amber", T1, T2, [0], [("amber/amber.version", A)])])
    pending = launch(genpipes_json, "run 1", [("amber", None, None, [0], [])])
    for readset in pending[vb.SAMPLE][0][vb.READSET]:
        for job in readset[vb.JOB]:
            job[vb.JOB_STATUS] = "PENDING"
    db_actions.ingest_analysis(project, pending, not_app_db)

    [job] = jobs_named(not_app_db, "amber")
    assert (job.status.value, job.operation.status.value) == ("COMPLETED", "COMPLETED")


def test_a_later_copy_doesnt_make_a_newer_output_look_older(not_app_db, genpipes_json, project):
    """Made at T2, copied elsewhere at T4, then the path is written again at T3: the new content wins (made later)."""
    from datetime import datetime
    send(not_app_db, project, genpipes_json, "run 1", [("star", T1, T2, [0], [("star/S.bam", A)])])
    [old] = [f for f in not_app_db.execute(select(model.File).where(model.File.name == "S.bam")).scalars()]
    transfer = model.Operation(name="transfer", platform="beluga", project_id=project)
    old.jobs.append(model.Job(name="transfer", operation=transfer, status=model.StatusEnum.COMPLETED,
                              start=datetime.fromisoformat(T3), stop=datetime.fromisoformat(T4)))
    not_app_db.flush()

    send(not_app_db, project, genpipes_json, "run 2", [("star", T1, T3, [0], [("star/S.bam", B)])])

    assert [(md5sum, deprecated) for md5sum, deprecated, _ in files_at(not_app_db, "star/S.bam")] == [(A, True), (B, False)]


def test_a_file_reported_again_takes_the_deliverable_flag_and_metadata_sent(not_app_db, genpipes_json, project):
    """Same path and content, now sent deliverable with metadata: the file is updated (a warning says so); not sent: kept."""
    task = ("amber", T1, T2, [0], [("amber/amber.version", A)])
    send(not_app_db, project, genpipes_json, "run 1", [task])
    again = launch(genpipes_json, "run 1", [task])
    for readset in again[vb.SAMPLE][0][vb.READSET]:
        for job in readset[vb.JOB]:
            for file_json in job[vb.FILE]:
                file_json[vb.FILE_DELIVERABLE] = True
                file_json[vb.FILE_EXTRA_METADATA] = {"panel": "v2"}
    result = db_actions.ingest_analysis(project, again, not_app_db)

    [file] = not_app_db.execute(select(model.File).where(model.File.name == "amber.version")).scalars()
    assert (file.deliverable, file.extra_metadata) == (True, {"panel": "v2"})
    assert any("deliverable changed from False to True" in w for w in result["DB_ACTION_WARNING"])
    # A payload that doesn't send them leaves them as they are
    send(not_app_db, project, genpipes_json, "run 1", [task])
    assert (file.deliverable, file.extra_metadata) == (True, {"panel": "v2"})
