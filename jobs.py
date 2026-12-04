"""Long jobs whose progress lives in the database (2026-12-04).

The web workers (gunicorn -w 2) do not share memory and a request must
answer within 120 s, so a bulk receipt import or a receipt binder runs in
a background thread and writes its progress to a `background_job` row
(models.BackgroundJob, Alembic 0035 + essential pass). The page polls the
row; it is safe to leave and come back.

  start(kind, project_id, params, user_id)   → the job row (thread started)
  ensure_running(job)   a job whose heartbeat went stale (its worker was
                        recycled) is claimed and resumed by whichever
                        worker is asked about it — handlers are resumable
  beat(job, progress=None, result=None)   heartbeat + progress; raises
                        Cancelled when a person stopped the job
  cancel(job)

A handler is `fn(job)`; it reads job.params / job.progress / job.result
(dicts) and must pick up where a previous run stopped. Register with
@handler('kind'). Handlers run inside an app context, never a request.
"""
import json
import logging
import threading
from datetime import datetime, timedelta

import sqlalchemy as sa

from models import db, BackgroundJob

log = logging.getLogger(__name__)

STALE_SECONDS = 150
HANDLERS = {}
_LOCAL = set()          # job ids running in THIS process


class Cancelled(Exception):
    pass


def handler(kind):
    def deco(fn):
        HANDLERS[kind] = fn
        return fn
    return deco


def _loads(s, default):
    try:
        v = json.loads(s) if s else default
        return v if isinstance(v, type(default)) else default
    except Exception:
        return default


def params(job):
    return _loads(job.params_json, {})


def progress(job):
    return _loads(job.progress_json, {})


def result(job):
    return _loads(job.result_json, {})


def beat(job, progress=None, result=None):
    """Heartbeat (+ progress / result). Commits. Raises Cancelled when the
    job was stopped by a person."""
    status = db.session.execute(sa.text("SELECT status FROM background_job WHERE id = :i"),
                                {'i': job.id}).scalar()
    if status == 'cancelled':
        raise Cancelled()
    job.heartbeat_at = datetime.utcnow()
    if progress is not None:
        job.progress_json = json.dumps(progress)
    if result is not None:
        job.result_json = json.dumps(result)
    db.session.commit()


def _run(flask_app, job_id):
    with flask_app.app_context():
        try:
            job = db.session.get(BackgroundJob, job_id)
            if job is None or job.status not in ('queued', 'running'):
                return
            fn = HANDLERS.get(job.kind)
            if fn is None:
                raise RuntimeError(f"no handler for job kind {job.kind!r}")
            job.status = 'running'
            job.heartbeat_at = datetime.utcnow()
            db.session.commit()
            fn(job)
            job = db.session.get(BackgroundJob, job_id)
            if job.status == 'running':
                job.status = 'done'
                job.finished_at = datetime.utcnow()
                db.session.commit()
        except Cancelled:
            db.session.rollback()
            log.info("[jobs] job %s cancelled", job_id)
        except Exception as e:
            db.session.rollback()
            log.exception("[jobs] job %s failed", job_id)
            try:
                job = db.session.get(BackgroundJob, job_id)
                if job is not None:
                    job.status = 'failed'
                    job.error = f"{type(e).__name__}: {e}"[:2000]
                    job.finished_at = datetime.utcnow()
                    db.session.commit()
            except Exception:
                db.session.rollback()
        finally:
            _LOCAL.discard(job_id)
            try:
                db.session.remove()
            except Exception:
                pass


def _spawn(job_id, sync=False):
    from flask import current_app
    flask_app = current_app._get_current_object()
    _LOCAL.add(job_id)
    if sync or flask_app.config.get('JOBS_SYNC'):
        # Tests: run inline, on the caller's session.
        try:
            job = db.session.get(BackgroundJob, job_id)
            job.status = 'running'
            job.heartbeat_at = datetime.utcnow()
            db.session.commit()
            try:
                HANDLERS[job.kind](job)
                job = db.session.get(BackgroundJob, job_id)
                if job.status == 'running':
                    job.status, job.finished_at = 'done', datetime.utcnow()
                    db.session.commit()
            except Cancelled:
                db.session.rollback()
            except Exception as e:
                db.session.rollback()
                log.exception("[jobs] job %s failed", job_id)
                job = db.session.get(BackgroundJob, job_id)
                job.status, job.error, job.finished_at = 'failed', f"{type(e).__name__}: {e}"[:2000], datetime.utcnow()
                db.session.commit()
        finally:
            _LOCAL.discard(job_id)
        return
    threading.Thread(target=_run, args=(flask_app, job_id), daemon=True,
                     name=f"job-{job_id}").start()


def start(kind, project_id, params=None, user_id=None, sync=False):
    if kind not in HANDLERS:
        raise ValueError(f"unknown job kind {kind!r}")
    job = BackgroundJob(kind=kind, project_id=project_id, status='queued',
                        params_json=json.dumps(params or {}), progress_json='{}',
                        result_json='{}', created_by=user_id, created_at=datetime.utcnow(),
                        heartbeat_at=datetime.utcnow())
    db.session.add(job)
    db.session.commit()
    _spawn(job.id, sync=sync)
    return job


def active(kind, project_id):
    """The newest queued / running job of this kind for the project."""
    return (BackgroundJob.query.filter(BackgroundJob.kind == kind,
                                       BackgroundJob.project_id == project_id,
                                       BackgroundJob.status.in_(('queued', 'running')))
            .order_by(BackgroundJob.id.desc()).first())


def latest(kind, project_id):
    return (BackgroundJob.query.filter(BackgroundJob.kind == kind,
                                       BackgroundJob.project_id == project_id)
            .order_by(BackgroundJob.id.desc()).first())


def ensure_running(job):
    """Resume a job whose worker went away: claim it atomically (only one
    worker wins) when its heartbeat is stale and it is not running here."""
    if job is None or job.status not in ('queued', 'running') or job.id in _LOCAL:
        return False
    stale = datetime.utcnow() - timedelta(seconds=STALE_SECONDS)
    res = db.session.execute(sa.text(
        "UPDATE background_job SET heartbeat_at = :now "
        "WHERE id = :i AND status IN ('queued', 'running') "
        "AND (heartbeat_at IS NULL OR heartbeat_at < :stale)"),
        {'now': datetime.utcnow(), 'i': job.id, 'stale': stale})
    db.session.commit()
    if not res.rowcount:
        return False
    log.info("[jobs] resuming job %s (%s)", job.id, job.kind)
    _spawn(job.id)
    return True


def cancel(job):
    if job is not None and job.status in ('queued', 'running'):
        job.status = 'cancelled'
        job.finished_at = datetime.utcnow()
        db.session.commit()
    return job


def job_json(job):
    return {"id": job.id, "kind": job.kind, "project_id": job.project_id, "status": job.status,
            "error": job.error, "progress": progress(job),
            "created_at": job.created_at.isoformat() if job.created_at else None,
            "finished_at": job.finished_at.isoformat() if job.finished_at else None}
