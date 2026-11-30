using System.Collections.Concurrent;
using System.Diagnostics;
using DistributedJobScheduler.Application;
using DistributedJobScheduler.Domain;

namespace DistributedJobScheduler.Worker;

public sealed class WorkerService(IJobRepository repository, IJobQueue queue, WorkerRegistry registry, ILogger<WorkerService> logger)
{
    public async Task RunAsync(CancellationToken cancellationToken)
    {
        var workerId = registry.Register();
        var concurrency = GetPositiveInt("WORKER_CONCURRENCY", 4);
        var drainTimeout = TimeSpan.FromSeconds(GetPositiveInt("WORKER_SHUTDOWN_DRAIN_SECONDS", 20));
        var queueLeaseDuration = TimeSpan.FromSeconds(GetPositiveInt("WORKER_QUEUE_LEASE_SECONDS", 30));
        using var semaphore = new SemaphoreSlim(concurrency, concurrency);
        using var executionCancellation = new CancellationTokenSource();
        var activeTasks = new ConcurrentDictionary<long, Task>();
        long taskSequence = 0;
        var heartbeat = HeartbeatAsync(workerId, cancellationToken);

        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                await semaphore.WaitAsync(cancellationToken);
                var message = await queue.TryDequeueAsync(workerId, DateTimeOffset.UtcNow, queueLeaseDuration, cancellationToken);
                if (message is null)
                {
                    semaphore.Release();
                    await Task.Delay(250, cancellationToken);
                    continue;
                }

                var taskId = Interlocked.Increment(ref taskSequence);
                var task = ExecuteTrackedAsync(message, workerId, semaphore, executionCancellation.Token);
                activeTasks[taskId] = task;
                _ = task.ContinueWith(
                    completed => activeTasks.TryRemove(taskId, out var removed),
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
        finally
        {
            try
            {
                await heartbeat;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }

            var draining = Task.WhenAll(activeTasks.Values.ToArray());
            try
            {
                await draining.WaitAsync(drainTimeout);
            }
            catch (TimeoutException)
            {
                logger.LogWarning("Worker {WorkerId} exceeded the {DrainTimeout} shutdown drain window; cancelling in-flight executions.", workerId, drainTimeout);
                executionCancellation.Cancel();
                await draining;
            }
        }
    }

    private async Task ExecuteTrackedAsync(QueueMessage message, string workerId, SemaphoreSlim semaphore, CancellationToken cancellationToken)
    {
        try
        {
            await ExecuteAsync(message, workerId, semaphore, cancellationToken, queueLeaseDuration);
        }
        catch (Exception exception)
        {
            logger.LogError(exception, "Worker {WorkerId} failed while processing queue message {MessageId}.", workerId, message.Id);
            try
            {
                await queue.RequeueAsync(message.Id, workerId, DateTimeOffset.UtcNow, CancellationToken.None);
            }
            catch (Exception requeueException)
            {
                logger.LogError(requeueException, "Worker {WorkerId} could not requeue message {MessageId}.", workerId, message.Id);
            }
        }
    }

    private async Task ExecuteAsync(QueueMessage message, string workerId, SemaphoreSlim semaphore, CancellationToken cancellationToken, TimeSpan queueLeaseDuration)
    {
        var startedAt = Stopwatch.GetTimestamp();
        using var queueLeaseCancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var queueLeaseLost = 0;
        var queueLeaseRenewalTask = RenewQueueMessageLeaseAsync(message.Id, workerId, queueLeaseDuration, queueLeaseCancellation, () => { Interlocked.Exchange(ref queueLeaseLost, 1); queueLeaseCancellation.Cancel(); });
        var processingToken = queueLeaseCancellation.Token;
        using var activity = JobSchedulerTelemetry.StartActivity("worker.execute");
        activity?.SetTag("worker.id", workerId);
        activity?.SetTag("execution.id", message.ExecutionId);
        try
        {
            var execution = await repository.GetExecutionAsync(message.ExecutionId, processingToken);
            if (execution is null)
            {
                await queue.AcknowledgeAsync(message.Id, workerId, processingToken);
                return;
            }

            if (execution.Status is JobExecutionStatus.Succeeded or JobExecutionStatus.Cancelled)
            {
                await queue.AcknowledgeAsync(message.Id, workerId, processingToken);
                return;
            }

            if (execution.Status == JobExecutionStatus.DeadLettered)
            {
                execution = execution with
                {
                    Status = JobExecutionStatus.Pending,
                    Attempt = 0,
                    StartedAt = null,
                    CompletedAt = null,
                    FailureReason = null
                };
                await repository.UpdateExecutionAsync(execution, processingToken);
                logger.LogInformation("Execution {ExecutionId} replayed from the DLQ.", execution.Id);
            }

            var job = await repository.GetAsync(message.JobId, processingToken);
            if (job is null)
            {
                await queue.AcknowledgeAsync(message.Id, workerId, processingToken);
                return;
            }

            if (job.Status == JobStatus.Cancelled)
            {
                var cancelled = execution with
                {
                    Status = JobExecutionStatus.Cancelled,
                    CompletedAt = DateTimeOffset.UtcNow,
                    FailureReason = "Job was cancelled before execution."
                };
                await repository.UpdateExecutionAsync(cancelled, processingToken);
                await queue.AcknowledgeAsync(message.Id, workerId, processingToken);
                return;
            }

            if (job.Status != JobStatus.Active)
            {
                await queue.RequeueAsync(message.Id, workerId, DateTimeOffset.UtcNow.AddSeconds(1), processingToken);
                return;
            }

            if (!await repository.AreDependenciesSatisfiedAsync(job.Id, processingToken))
            {
                if (await repository.HasFailedDependencyAsync(job.Id, processingToken))
                {
                    var blocked = execution with
                    {
                        Status = JobExecutionStatus.Failed,
                        CompletedAt = DateTimeOffset.UtcNow,
                        FailureReason = "A required dependency failed without a successful completion."
                    };
                    await repository.UpdateExecutionAsync(blocked, processingToken);
                    await queue.AcknowledgeAsync(message.Id, workerId, processingToken);
                    return;
                }

                await queue.RequeueAsync(message.Id, workerId, DateTimeOffset.UtcNow.AddSeconds(1), processingToken);
                return;
            }

            var now = DateTimeOffset.UtcNow;
            var executionLease = TimeSpan.FromSeconds(GetPositiveInt("WORKER_EXECUTION_LEASE_SECONDS", 30));
            if (!await repository.TryAcquireExecutionLeaseAsync(
                    message.ExecutionId,
                    workerId,
                    now,
                    executionLease,
                    job.MaxConcurrentExecutions,
                    job.TenantId,
                    job.ConcurrencyGroup,
                    processingToken))
            {
                await queue.RequeueAsync(message.Id, workerId, DateTimeOffset.UtcNow.AddSeconds(1), processingToken);
                return;
            }

            var running = execution with
            {
                Status = JobExecutionStatus.Running,
                Attempt = execution.Attempt + 1,
                StartedAt = DateTimeOffset.UtcNow,
                CompletedAt = null,
                FailureReason = null,
                LeaseOwner = workerId,
                LeaseUntil = now.Add(executionLease)
            };

            if (!await repository.TryUpdateExecutionAsync(running, workerId, DateTimeOffset.UtcNow, processingToken))
            {
                await queue.RequeueAsync(message.Id, workerId, DateTimeOffset.UtcNow.AddSeconds(1), processingToken);
                await repository.ReleaseExecutionLeaseAsync(message.ExecutionId, workerId, processingToken);
                return;
            }

            logger.LogInformation(
                "Worker {WorkerId} executing job {JobId}, execution {ExecutionId}, attempt {Attempt}.",
                workerId,
                running.JobId,
                running.Id,
                running.Attempt);

            using var executionCancellation = CancellationTokenSource.CreateLinkedTokenSource(processingToken);
            var leaseLost = false;
            var renewalTask = RenewExecutionLeaseAsync(
                message.ExecutionId,
                workerId,
                executionLease,
                executionCancellation,
                () =>
                {
                    leaseLost = true;
                    executionCancellation.Cancel();
                });

            try
            {
                var workSeconds = GetPositiveDouble("WORKER_EXECUTION_SECONDS", 0.01);
                var timeoutSeconds = GetPositiveDouble("WORKER_EXECUTION_TIMEOUT_SECONDS", 30);
                await Task.Delay(TimeSpan.FromSeconds(workSeconds), executionCancellation.Token)
                    .WaitAsync(TimeSpan.FromSeconds(timeoutSeconds), executionCancellation.Token);

                if (leaseLost)
                {
                    logger.LogWarning("Execution {ExecutionId} lost its lease before completion.", running.Id);
                    return;
                }

                var completed = running with
                {
                    Status = JobExecutionStatus.Succeeded,
                    CompletedAt = DateTimeOffset.UtcNow
                };
                JobSchedulerTelemetry.ExecutionDuration.Record(Stopwatch.GetElapsedTime(startedAt).TotalSeconds);

                if (!await repository.TryUpdateExecutionAsync(completed, workerId, DateTimeOffset.UtcNow, processingToken))
                {
                    logger.LogWarning("Execution {ExecutionId} could not commit completion because its lease was lost.", completed.Id);
                    return;
                }

                await queue.AcknowledgeAsync(message.Id, workerId, processingToken);
                return;
            }
            catch (OperationCanceledException) when (!processingToken.IsCancellationRequested && leaseLost)
            {
                logger.LogWarning("Execution {ExecutionId} stopped because its lease was reclaimed.", running.Id);
            }
            catch (OperationCanceledException) when (Volatile.Read(ref queueLeaseLost) == 1)
            {
                logger.LogWarning("Execution {ExecutionId} stopped after queue lease loss.", running.Id);
            }
            catch (TimeoutException)
            {
                await HandleFailureAsync(message, workerId, new TimeoutException("Worker execution exceeded the configured timeout."), processingToken);
            }
            catch (Exception exception)
            {
                await HandleFailureAsync(message, workerId, exception, processingToken);
            }
            finally
            {
                executionCancellation.Cancel();
                try
                {
                    await renewalTask;
                }
                catch (OperationCanceledException)
                {
                }
            }
        }
        catch (OperationCanceledException) when (Volatile.Read(ref queueLeaseLost) == 1)
        {
            logger.LogWarning("Worker {WorkerId} abandoned message {MessageId} after queue lease loss.", workerId, message.Id);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            await queue.RequeueAsync(message.Id, workerId, DateTimeOffset.UtcNow, CancellationToken.None);
        }
        finally
        {
            queueLeaseCancellation.Cancel();
            await queueLeaseRenewalTask;
            semaphore.Release();
        }
    }

    private async Task HandleFailureAsync(QueueMessage message, string workerId, Exception exception, CancellationToken cancellationToken)
    {
        var execution = await repository.GetExecutionAsync(message.ExecutionId, cancellationToken);
        var job = await repository.GetAsync(message.JobId, cancellationToken);

        if (execution is null || job is null)
        {
            await queue.RequeueAsync(message.Id, workerId, DateTimeOffset.UtcNow, cancellationToken);
            return;
        }

        var failed = execution with
        {
            Status = JobExecutionStatus.Failed,
            FailureReason = exception.Message,
            CompletedAt = null
        };

        if (!await repository.TryUpdateExecutionAsync(failed, workerId, DateTimeOffset.UtcNow, cancellationToken))
        {
            await queue.RequeueAsync(message.Id, workerId, DateTimeOffset.UtcNow, cancellationToken);
            return;
        }

        JobSchedulerTelemetry.ExecutionFailures.Add(1);
        if (ReliabilityPolicy.ShouldDeadLetter(failed.Attempt, job.RetryPolicy))
        {
            var deadLettered = failed with { Status = JobExecutionStatus.DeadLettered };
            if (await repository.TryUpdateExecutionAsync(deadLettered, workerId, DateTimeOffset.UtcNow, cancellationToken))
            {
                await queue.DeadLetterAsync(message.Id, workerId, deadLettered, exception.Message, cancellationToken);
                await repository.ReleaseExecutionLeaseAsync(message.ExecutionId, workerId, cancellationToken);
                JobSchedulerTelemetry.DeadLetteredExecutions.Add(1);
                logger.LogWarning("Execution {ExecutionId} moved to DLQ after {Attempt} attempts.", failed.Id, failed.Attempt);
            }
            return;
        }

        var delay = ReliabilityPolicy.GetBackoff(failed.Attempt, job.RetryPolicy);
        JobSchedulerTelemetry.ExecutionRetries.Add(1);
        await queue.RequeueAsync(message.Id, workerId, DateTimeOffset.UtcNow.Add(delay), cancellationToken);
        await repository.ReleaseExecutionLeaseAsync(message.ExecutionId, workerId, cancellationToken);
        logger.LogWarning("Execution {ExecutionId} failed on attempt {Attempt}; retrying after {Delay}.", failed.Id, failed.Attempt, delay);
    }

    private async Task RenewQueueMessageLeaseAsync(Guid messageId, string workerId, TimeSpan leaseDuration, CancellationTokenSource cancellation, Action leaseLost)
    {
        var interval = TimeSpan.FromMilliseconds(Math.Max(100, leaseDuration.TotalMilliseconds / 3));
        try
        {
            while (!cancellation.IsCancellationRequested)
            {
                await Task.Delay(interval, cancellation.Token);
                if (!await queue.RenewVisibilityLeaseAsync(messageId, workerId, DateTimeOffset.UtcNow, leaseDuration, cancellation.Token))
                {
                    logger.LogWarning("Worker {WorkerId} could not renew queue message {MessageId}; ownership has expired or changed.", workerId, messageId);
                    leaseLost();
                    return;
                }
            }
        }
        catch (OperationCanceledException) when (cancellation.IsCancellationRequested) { }
        catch (Exception exception)
        {
            logger.LogError(exception, "Queue lease renewal failed for message {MessageId}; stopping processing.", messageId);
            leaseLost();
        }
    }

    private async Task RenewExecutionLeaseAsync(
        Guid executionId,
        string workerId,
        TimeSpan leaseDuration,
        CancellationTokenSource cancellation,
        Action leaseLost)
    {
        var interval = TimeSpan.FromMilliseconds(Math.Max(250, leaseDuration.TotalMilliseconds / 3));

        try
        {
            while (!cancellation.IsCancellationRequested)
            {
                await Task.Delay(interval, cancellation.Token);
                if (!await repository.RenewExecutionLeaseAsync(executionId, workerId, DateTimeOffset.UtcNow, leaseDuration, cancellation.Token))
                {
                    leaseLost();
                    return;
                }
            }
        }
        catch (OperationCanceledException) when (cancellation.IsCancellationRequested)
        {
        }
    }

    private async Task HeartbeatAsync(string workerId, CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            registry.Heartbeat(workerId);
            await Task.Delay(5000, cancellationToken);
        }
    }

    private static int GetPositiveInt(string name, int fallback) =>
        int.TryParse(Environment.GetEnvironmentVariable(name), out var value) && value > 0 ? value : fallback;

    private static double GetPositiveDouble(string name, double fallback) =>
        double.TryParse(Environment.GetEnvironmentVariable(name), out var value) && value > 0 ? value : fallback;
}
