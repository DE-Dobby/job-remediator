"""Airflow 3 DAG helper. Import in a DAG and call inside its context."""


def recovery_sensor(registration, *, task_id="recover_partitions", timeout=7200, poke_interval=60):
    """registration() returns trusted (journal, steps, jobs, files) for this run."""
    from airflow.exceptions import AirflowFailException
    from airflow.sdk import task

    @task.sensor(task_id=task_id, poke_interval=poke_interval, mode="reschedule", timeout=timeout, retries=0)
    def recover():
        from remediator.dependency_recovery import tick

        results = tick(*registration())
        for key, result in results.items():
            print(key, result.state, result.reason)
        if any(r.state == "waiting" for r in results.values()):
            return False
        if not results or any(r.state != "done" for r in results.values()):
            raise AirflowFailException("Inspect dependency alerts and the local recovery journal")
        return True

    return recover()
