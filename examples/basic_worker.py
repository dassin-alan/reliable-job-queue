from jobqueue import JobQueue, Worker

queue = JobQueue(":memory:")
try:
    key = queue.enqueue({"message": "hello"}, idempotency_key="welcome")
    assert queue.enqueue({"message": "hello"}, idempotency_key="welcome") == key
    worker = Worker(queue, "printer", lambda job: print(job.payload["message"]))
    assert worker.run_once()
    assert queue.get(key).status == "succeeded"
finally:
    queue.close()
