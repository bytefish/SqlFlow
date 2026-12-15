package de.bytefish.sqlflow.core;

import com.fasterxml.jackson.databind.ObjectMapper;
import de.bytefish.sqlflow.core.infrastructure.Job;
import de.bytefish.sqlflow.core.infrastructure.JobFactory;
import de.bytefish.sqlflow.core.infrastructure.TaskHandler;
import de.bytefish.sqlflow.core.models.*;

import java.time.OffsetDateTime;
import java.util.List;

public interface ISqlFlow {

    void createQueue(String tenantId, String queueName);

    void dropQueue(String tenantId, String queueName);

    List<String> listQueues(String tenantId);

    /**
     * Registers a functional task handler with the SqlFlow client.
     */
    void registerTask(TaskRegistrationOptions options, TaskHandler handler);

    <TRequest> SpawnResult spawn(SpawnOptions options, String taskName, TRequest request);

    void emitEvent(EmitEventOptions options, String eventName, Object payload);

    void cancelTask(CancelTaskOptions options, String taskId);

    List<ClaimedTask> claimTasks(String tenantId, String queue, String workerId, int claimTimeout, int batchSize);

    /**
     * Releases all task claims held by the given worker so the runs become available for other
     * workers immediately, instead of waiting for the claim lease to expire. Called on graceful
     * worker shutdown.
     */
    void releaseWorkerClaims(String tenantId, String queue, String workerId);

    void workBatch(String tenantId, String queue, String workerId, int claimTimeout, int batchSize);

    void executeTask(ClaimedTask task, String tenantId, String queue, int claimTimeout, boolean fatalOnLeaseTimeout);

    OffsetDateTime getNextAvailableAt(String tenantId, String queue);

    /**
     * Provides an elegant default method to bridge the core functional SDK with strongly-typed Job interfaces and Dependency Injection.
     *
     * @param provider           The JobFactory (equivalent to IServiceProvider in .NET) for DI resolution.
     * @param mapper             Jackson ObjectMapper for deserialization.
     * @param tenantId           The Tenant ID the task belongs to.
     * @param taskName           The logical name of the task to register.
     * @param defaultMaxAttempts The default max attempts for retries.
     * @param jobClass           The Class definition of the Job.
     * @param paramsClass        The Class definition of the Parameters expected by the Job.
     */
    default <TParams, TResult> void useJob(
            JobFactory provider,
            ObjectMapper mapper,
            String tenantId,
            String taskName,
            int defaultMaxAttempts,
            Class<? extends Job<TParams, TResult>> jobClass,
            Class<TParams> paramsClass) {

        TaskRegistrationOptions options = new TaskRegistrationOptions(tenantId, taskName, defaultMaxAttempts);

        this.registerTask(options, (ctx, jsonParams) -> {
            Job<TParams, TResult> job = provider.getJob(ctx.getTenantId(), jobClass);

            TParams typedParams = null;

            if (jsonParams != null && !jsonParams.isNull()) {
                typedParams = mapper.convertValue(jsonParams, paramsClass);
            }

            return job.execute(ctx, typedParams);
        });
    }
}