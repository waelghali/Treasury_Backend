"""
Persistence helpers for System Owner scheduler overrides (custom triggers & paused jobs).

Overrides are stored in PostgreSQL (`scheduler_job_overrides`) so rescheduled jobs
survive backend restarts and deployments, matching `scheduler_paused_jobs`.
"""

import json
import logging
from datetime import datetime
from typing import Any, Dict, Optional

from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.date import DateTrigger
from apscheduler.triggers.interval import IntervalTrigger
from sqlalchemy import text
from sqlalchemy.orm import Session

logger = logging.getLogger(__name__)


def build_apscheduler_trigger(trigger_type: str, trigger_config: Dict[str, Any]):
    """Build an APScheduler trigger instance from persisted/request config without mutating input."""
    cfg = dict(trigger_config or {})
    if trigger_type == "cron":
        return CronTrigger(**cfg)
    if trigger_type == "interval":
        return IntervalTrigger(**cfg)
    if trigger_type == "date":
        run_date_raw = cfg.pop("run_date", None)
        if not run_date_raw:
            raise ValueError("Missing 'run_date' for date trigger.")
        run_date_dt = (
            run_date_raw
            if isinstance(run_date_raw, datetime)
            else datetime.fromisoformat(str(run_date_raw))
        )
        return DateTrigger(run_date=run_date_dt, **cfg)
    raise ValueError(
        f"Invalid trigger type: {trigger_type}. Must be 'cron', 'interval', or 'date'."
    )


def save_scheduler_job_override(
    db: Session,
    job_id: str,
    trigger_type: str,
    trigger_config: Dict[str, Any],
    user_id: Optional[int] = None,
) -> None:
    """Persist a rescheduled job's trigger configuration to `scheduler_job_overrides`."""
    db.execute(
        text(
            "INSERT INTO scheduler_job_overrides "
            "(job_id, trigger_type, trigger_config_json, updated_at, updated_by_user_id) "
            "VALUES (:job_id, :trigger_type, CAST(:cfg AS JSONB), CURRENT_TIMESTAMP, :uid) "
            "ON CONFLICT (job_id) DO UPDATE SET "
            "trigger_type = EXCLUDED.trigger_type, "
            "trigger_config_json = EXCLUDED.trigger_config_json, "
            "updated_at = CURRENT_TIMESTAMP, "
            "updated_by_user_id = EXCLUDED.updated_by_user_id"
        ),
        {
            "job_id": job_id,
            "trigger_type": trigger_type,
            "cfg": json.dumps(trigger_config or {}),
            "uid": user_id,
        },
    )
    db.commit()


def restore_scheduler_overrides_and_pauses(scheduler: Any, db: Session) -> None:
    """Re-apply persisted custom schedules first, then persisted paused states, on startup."""
    try:
        override_rows = db.execute(
            text("SELECT job_id, trigger_type, trigger_config_json FROM scheduler_job_overrides")
        ).fetchall()
        restored_overrides = 0
        for override_job_id, trigger_type, raw_cfg in override_rows:
            if not scheduler.get_job(override_job_id):
                continue
            try:
                cfg = json.loads(raw_cfg) if isinstance(raw_cfg, str) else dict(raw_cfg or {})
                new_trigger = build_apscheduler_trigger(trigger_type, cfg)
                scheduler.reschedule_job(override_job_id, trigger=new_trigger)
                restored_overrides += 1
            except Exception as row_err:
                logger.warning(
                    f"Skipping invalid scheduler override for job '{override_job_id}': {row_err}"
                )
        if restored_overrides:
            logger.info(
                f"Restored custom schedule override(s) for {restored_overrides} scheduled job(s)."
            )
    except Exception as override_err:
        logger.warning(f"Startup restore of scheduler overrides skipped: {override_err}")

    try:
        paused_rows = db.execute(
            text("SELECT job_id FROM scheduler_paused_jobs")
        ).fetchall()
        restored_paused = 0
        for (paused_job_id,) in paused_rows:
            if scheduler.get_job(paused_job_id):
                scheduler.pause_job(paused_job_id)
                restored_paused += 1
        if restored_paused:
            logger.info(f"Restored paused state for {restored_paused} scheduled job(s).")
    except Exception as pause_err:
        logger.warning(f"Startup restore of paused scheduler jobs skipped: {pause_err}")
