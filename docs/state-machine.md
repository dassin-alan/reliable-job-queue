# State machine

A due pending job becomes running when claimed. Its owner can acknowledge it as succeeded or fail it while the lease is valid. At the deadline the lease is expired. Call requeue_expired to recover it. Failure or recovery increments attempts once and either returns the job to pending with a delay of min(60, 2 ** (attempts - 1)) seconds or marks it dead at max_attempts. Dead and succeeded jobs are terminal.
