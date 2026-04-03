from job_hive import HiveWork, Pipeline
from job_hive.queue import RedisQueue


def add_one(x):
    return x + 1


def multiply_by_two(x):
    return x * 2


def add_three(x):
    return x + 3


def main():
    queue = RedisQueue(name="test_pipeline_queue")
    work = HiveWork(queue)
    
    # 使用装饰器创建任务
    @work.delay_task()
    def task1(x):
        return x + 1
    
    @work.delay_task()
    def task2(x):
        return x * 2
    
    @work.delay_task()
    def task3(x):
        return x + 3
    
    # 创建 pipeline
    pipeline = Pipeline(
        task1(2),  # 2 + 1 = 3
        task2(),   # 3 * 2 = 6
        task3()    # 6 + 3 = 9
    )
    
    # 提交 pipeline
    pipeline_job = work.pipeline_commit(pipeline)
    print(f"Pipeline job submitted with id: {pipeline_job.job_id}")
    print(f"Expected result: 9")
    
    # 等待任务完成（注意：这只是测试，实际运行需要 worker 进程）
    print("\nTo run the pipeline, you need to start a worker with:")
    print("python -c \"from job_hive import HiveWork; from job_hive.queue import RedisQueue; work = HiveWork(RedisQueue('test_pipeline_queue')); work.work()\"")


if __name__ == "__main__":
    main()
