from typing import TYPE_CHECKING, Any, Optional

from job_hive.utils import import_attribute

if TYPE_CHECKING:
    from job_hive import Job


class Pipeline:
    """
    Represents a pipeline of jobs that execute sequentially.
    Each job's output becomes the next job's input.
    """

    def __init__(self, *args: 'Job') -> None:
        self._jobs = list(args)
        self._locked = False
        self._initial_args: Optional[tuple] = None
        self._initial_kwargs: Optional[dict] = None

    def add_task(self, delay_job: 'Job'):
        """
        Adds a job to the pipeline.
        """
        self._jobs.append(delay_job)

    @property
    def jobs(self):
        return self._jobs

    @property
    def lock(self):
        return self._locked

    def set_initial_args(self, *args, **kwargs):
        """
        Set the initial arguments for the first job in the pipeline.
        """
        self._initial_args = args
        self._initial_kwargs = kwargs or {}

    @staticmethod
    def _execute_job(job: 'Job', *args, **kwargs):
        """
        Execute a job with the given arguments.
        """
        func = import_attribute(job.func)
        if hasattr(func, '__wrapped__'):
            func = func.__wrapped__
        return func(*args, **kwargs)

    def execute(self) -> Any:
        """
        Execute all jobs in the pipeline sequentially.
        The output of each job becomes the input of the next job.
        Returns the result of the last job.
        """
        if not self._jobs:
            return None

        result = None
        for i, job in enumerate(self._jobs):
            if i == 0:
                # First job uses initial args
                args = self._initial_args or ()
                kwargs = self._initial_kwargs or {}
                result = self._execute_job(job, *args, **kwargs)
            else:
                # Subsequent jobs use previous result as input
                if isinstance(result, tuple):
                    result = self._execute_job(job, *result)
                else:
                    result = self._execute_job(job, result)
        return result

    def __enter__(self):
        if self._locked:
            raise RuntimeError("Pipeline cannot reuse commit")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type is not None:
            raise RuntimeError("Pipeline commit failed") from exc_val
        self._locked = True

    def __len__(self):
        return len(self._jobs)

    def __repr__(self):
        return f"Pipeline(jobs={self._jobs})"
