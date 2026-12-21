import logging
import sys

# Configure logging before the local imports: importing config reads the
# environment and can fail, and that error should be logged in this format too.
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)
logging.captureWarnings(True)

logger = logging.getLogger(__name__)


def _log_uncaught(exc_type, exc, tb):
    if issubclass(exc_type, KeyboardInterrupt):
        sys.__excepthook__(exc_type, exc, tb)
        return
    logger.critical("Uncaught exception", exc_info=(exc_type, exc, tb))


sys.excepthook = _log_uncaught

from .config import Config  # noqa: E402
from .job_store import JobStore  # noqa: E402
from .job_workspace import JobWorkspace  # noqa: E402
from .slurm_monitor import SlurmMonitor  # noqa: E402
from .slurm_submitter import SlurmSubmitter  # noqa: E402
from .task_poller import TaskPoller  # noqa: E402


def main():
    logger.info(
        "Connecting to %s with schema %s", Config.emx2_server, Config.emx2_schema
    )
    logger.info("Polling every %s seconds", Config.poll_interval)

    submitter = None
    if Config.hpc_script_dir:
        submitter = SlurmSubmitter(
            script_dir=Config.hpc_script_dir,
            script=Config.hpc_job_script,
            job_name=Config.hpc_job_name,
        )
        logger.info("Submitting jobs with %s", submitter.script)
    else:
        logger.warning(
            "HPC_SCRIPT_DIR not set: claimed jobs are not submitted to Slurm"
        )

    poller = TaskPoller(
        server=Config.emx2_server,
        schema=Config.emx2_schema,
        token=Config.emx2_poller_jwt_token,
        poll_interval=Config.poll_interval,
        job_store=JobStore(Config.db_path),
        slurm_monitor=SlurmMonitor(job_name=Config.hpc_job_name, user=Config.hpc_user),
        workspace=JobWorkspace(Config.jobs_dir),
        submitter=submitter,
    )
    poller.run()


if __name__ == "__main__":
    main()
