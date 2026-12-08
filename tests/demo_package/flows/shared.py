from prefect import task


@task
def double(n: int) -> int:
    return n * 2
