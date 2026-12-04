# Boundary fixes

Evaluate recorded that `rabbitmq.publish.max.batch.size=0` can make the non-empty `put()` batching loop run forever. The rewritten ConfigDef now requires a value of at least 1.

The ConfigDef intentionally permits `rabbitmq.publish.max.retries=0`, but the recovered Task always called `RetryPolicy.Builder.when()`. The recovered private retry utility rejects `when()` when only one total attempt is configured. The Task now installs the retry condition only for a positive retry count, so zero means one publish attempt and no retry.

`RabbitMQSinkConnectorConfigTest` covers zero batch rejection, zero retries making exactly one attempt, and one configured retry making two attempts for a matching `IOException`. Both the targeted test command and the final reactor test command ran 3 tests with no failures, errors, or skips; see `evidence/tests/targeted-boundary-tests.log` and `evidence/tests/unit-tests-final.log`.
