from typing import TYPE_CHECKING, List, Dict, Any

if TYPE_CHECKING:
    from job_hive import Job


def _pipeline_executor(job_func_paths: List[str], job_args_list: List[tuple], job_kwargs_list: List[Dict]):
    """
    Executor function that runs jobs in sequence.
    This function is designed to be serializable.
    """
    from job_hive.utils import import_attribute
    
    result = None
    for i, func_path in enumerate(job_func_paths):
        func = import_attribute(func_path)
        if hasattr(func, '__wrapped__'):
            func = func.__wrapped__
        
        job_args = job_args_list[i]
        job_kwargs = job_kwargs_list[i]
        
        if i == 0:
            result = func(*job_args, **job_kwargs)
        else:
            if job_args and job_kwargs:
                result = func(result, *job_args, **job_kwargs)
            elif job_args:
                result = func(result, *job_args)
            elif job_kwargs:
                result = func(result, **job_kwargs)
            else:
                result = func(result)
    return result


class Pipeline:
    """
    Represents a pipeline of jobs in the job hive.
    Jobs are executed in sequence, with each job's output becoming the next job's input.
    """

    def __init__(self, *args: 'Job') -> None:
        self._jobs = list(args)
        self._locked = False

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

    def create_pipeline_job(self) -> 'Job':
        """
        Creates a wrapper job that executes all jobs in sequence.
        """
        from job_hive.job import Job
        
        jobs = self._jobs
        job_func_paths = [job.func for job in jobs]
        job_args_list = [job._args for job in jobs]
        job_kwargs_list = [job._kwargs for job in jobs]
        
        return Job(_pipeline_executor, job_func_paths, job_args_list, job_kwargs_list)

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
