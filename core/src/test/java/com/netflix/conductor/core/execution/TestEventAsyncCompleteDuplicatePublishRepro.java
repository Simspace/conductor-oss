/*
 * Copyright 2026 Conductor Authors.
 * <p>
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
 * an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 */
package com.netflix.conductor.core.execution;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.Before;
import org.junit.Test;

import com.netflix.conductor.common.metadata.tasks.TaskDef;
import com.netflix.conductor.common.metadata.tasks.TaskType;
import com.netflix.conductor.common.metadata.workflow.RerunWorkflowRequest;
import com.netflix.conductor.common.metadata.workflow.WorkflowDef;
import com.netflix.conductor.common.metadata.workflow.WorkflowTask;
import com.netflix.conductor.core.config.ConductorProperties;
import com.netflix.conductor.core.dal.ExecutionDAOFacade;
import com.netflix.conductor.core.events.EventQueueProvider;
import com.netflix.conductor.core.events.EventQueues;
import com.netflix.conductor.core.events.queue.Message;
import com.netflix.conductor.core.events.queue.ObservableQueue;
import com.netflix.conductor.core.execution.mapper.DoWhileTaskMapper;
import com.netflix.conductor.core.execution.mapper.EventTaskMapper;
import com.netflix.conductor.core.execution.mapper.TaskMapper;
import com.netflix.conductor.core.execution.tasks.DoWhile;
import com.netflix.conductor.core.execution.tasks.Event;
import com.netflix.conductor.core.execution.tasks.SystemTaskRegistry;
import com.netflix.conductor.core.listener.TaskStatusListener;
import com.netflix.conductor.core.listener.WorkflowStatusListener;
import com.netflix.conductor.core.metadata.MetadataMapperService;
import com.netflix.conductor.core.utils.IDGenerator;
import com.netflix.conductor.core.utils.ParametersUtils;
import com.netflix.conductor.dao.MetadataDAO;
import com.netflix.conductor.dao.QueueDAO;
import com.netflix.conductor.model.TaskModel;
import com.netflix.conductor.model.WorkflowModel;
import com.netflix.conductor.service.ExecutionLockService;

import com.fasterxml.jackson.databind.ObjectMapper;

import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * SP-33204 deterministic reproduction test for duplicate AMQP publishes on asyncComplete=true EVENT
 * tasks.
 *
 * <p>Uses the real DeciderService, real Event system task, and real WorkflowExecutorOps.decide()
 * loop (no production code changes) to demonstrate:
 *
 * <ol>
 *   <li>A single initial WorkflowExecutorOps.decide() call publishes the same EVENT message TWICE
 *       back-to-back because scheduleTask() sets stateChanged=true, looping into a second decide()
 *       iteration where DeciderService re-adds the IN_PROGRESS system task to
 *       outcome.tasksToBeScheduled and Event.execute() publishes unconditionally.
 *   <li>Every subsequent WorkflowSweeper decide() pass (every 30s in prod/dev) re-publishes the
 *       exact same EVENT message again while the task remains IN_PROGRESS.
 * </ol>
 */
public class TestEventAsyncCompleteDuplicatePublishRepro {

    private WorkflowExecutorOps workflowExecutor;
    private ExecutionDAOFacade executionDAOFacade;
    private ObservableQueue recordingQueue;
    private List<Message> publishedMessages;

    @Before
    public void setUp() {
        ObjectMapper objectMapper = new ObjectMapper();
        ParametersUtils parametersUtils = new ParametersUtils(objectMapper);
        publishedMessages = new CopyOnWriteArrayList<>();

        recordingQueue = mock(ObservableQueue.class);
        when(recordingQueue.getType()).thenReturn("amqp_exchange");
        when(recordingQueue.getName()).thenReturn("aue.agent.action");
        org.mockito.Mockito.doAnswer(
                        inv -> {
                            List<Message> batch = inv.getArgument(0);
                            publishedMessages.addAll(batch);
                            return null;
                        })
                .when(recordingQueue)
                .publish(any());

        EventQueueProvider amqpProvider =
                new EventQueueProvider() {
                    @Override
                    public String getQueueType() {
                        return "amqp_exchange";
                    }

                    @Override
                    public ObservableQueue getQueue(String queueURI) {
                        return recordingQueue;
                    }
                };

        Map<String, EventQueueProvider> providers = new HashMap<>();
        providers.put("amqp_exchange", amqpProvider);
        EventQueues eventQueues = new EventQueues(providers, parametersUtils);

        executionDAOFacade = mock(ExecutionDAOFacade.class);
        Event eventSystemTask = new Event(eventQueues, parametersUtils, objectMapper);
        DoWhile doWhileSystemTask = new DoWhile(parametersUtils, executionDAOFacade);
        SystemTaskRegistry systemTaskRegistry =
                new SystemTaskRegistry(Set.of(eventSystemTask, doWhileSystemTask));

        MetadataDAO metadataDAO = mock(MetadataDAO.class);
        Map<String, TaskMapper> taskMappers = new HashMap<>();
        taskMappers.put(TaskType.EVENT.name(), new EventTaskMapper(parametersUtils));
        taskMappers.put(
                TaskType.DO_WHILE.name(), new DoWhileTaskMapper(metadataDAO, parametersUtils));

        DeciderService deciderService =
                new DeciderService(
                        new IDGenerator(),
                        parametersUtils,
                        metadataDAO,
                        null,
                        systemTaskRegistry,
                        taskMappers,
                        Map.of(),
                        Duration.ofMinutes(1));

        QueueDAO queueDAO = mock(QueueDAO.class);
        ConductorProperties properties = mock(ConductorProperties.class);
        ExecutionLockService executionLockService = mock(ExecutionLockService.class);

        when(properties.getActiveWorkerLastPollTimeout()).thenReturn(Duration.ofSeconds(100));
        when(properties.getTaskExecutionPostponeDuration()).thenReturn(Duration.ofSeconds(60));
        when(properties.getWorkflowOffsetTimeout()).thenReturn(Duration.ofSeconds(30));
        when(properties.getLockLeaseTime()).thenReturn(Duration.ofSeconds(30));
        when(executionLockService.acquireLock(anyString())).thenReturn(true);

        workflowExecutor =
                new WorkflowExecutorOps(
                        deciderService,
                        metadataDAO,
                        queueDAO,
                        mock(MetadataMapperService.class),
                        mock(WorkflowStatusListener.class),
                        mock(TaskStatusListener.class),
                        executionDAOFacade,
                        properties,
                        executionLockService,
                        systemTaskRegistry,
                        parametersUtils,
                        new IDGenerator());
    }

    @Test
    public void reproducesDoublePublishOnStartAndSweeperRepublishesForAsyncCompleteEventTask() {
        WorkflowTask eventTaskDef = new WorkflowTask();
        eventTaskDef.setName("generic_type_string");
        eventTaskDef.setTaskReferenceName("type_string_ref1");
        eventTaskDef.setType(TaskType.EVENT.name());
        eventTaskDef.setSink(
                "amqp_exchange:aue.agent.action?routingKey=aue.agent.action.agent-1.range-1");
        eventTaskDef.setAsyncComplete(true);
        Map<String, Object> inputParams = new HashMap<>();
        inputParams.put("asyncComplete", true);
        inputParams.put(
                "sink",
                "amqp_exchange:aue.agent.action?routingKey=aue.agent.action.agent-1.range-1");
        eventTaskDef.setInputParameters(inputParams);

        WorkflowDef wfDef = new WorkflowDef();
        wfDef.setName("ue_simspace_word_document_creation_repro");
        wfDef.setVersion(1);
        wfDef.setTasks(List.of(eventTaskDef));

        WorkflowModel workflow = new WorkflowModel();
        workflow.setWorkflowId("wf-repro-1");
        workflow.setWorkflowDefinition(wfDef);
        workflow.setStatus(WorkflowModel.Status.RUNNING);
        workflow.setTasks(new ArrayList<>());

        when(executionDAOFacade.getWorkflowModel(workflow.getWorkflowId(), true))
                .thenReturn(workflow);

        // 1) Initial decide() on workflow start — must publish EXACTLY ONCE (no double publish)
        //    and must NOT call updateTasks for the asyncComplete EVENT task after publish
        // (race-free)
        workflowExecutor.decide(workflow.getWorkflowId());

        assertEquals(1, workflow.getTasks().size());
        TaskModel scheduledEventTask = workflow.getTasks().get(0);
        assertEquals(TaskModel.Status.IN_PROGRESS, scheduledEventTask.getStatus());
        assertEquals(
                "Single initial decide() must publish the asyncComplete EVENT task exactly once",
                1,
                publishedMessages.size());
        org.mockito.Mockito.verify(executionDAOFacade, org.mockito.Mockito.never())
                .updateTasks(
                        org.mockito.ArgumentMatchers.argThat(
                                tasks ->
                                        tasks != null
                                                && tasks.stream()
                                                        .anyMatch(
                                                                t ->
                                                                        t.getTaskId()
                                                                                .equals(
                                                                                        scheduledEventTask
                                                                                                .getTaskId()))));

        // 2) Simulate 3 WorkflowSweeper passes (90s of a long task) — must publish 0 duplicates
        for (int sweep = 0; sweep < 3; sweep++) {
            workflowExecutor.decide(workflow.getWorkflowId());
        }

        assertEquals(
                "3 sweeper decide() passes must not re-publish an already-published EVENT task",
                1,
                publishedMessages.size());
        assertEquals(scheduledEventTask.getTaskId(), publishedMessages.get(0).getId());

        // 3) Genuine retry: mark attempt 1 FAILED and let DeciderService schedule the retry attempt
        com.netflix.conductor.common.metadata.tasks.TaskDef retryableDef =
                new com.netflix.conductor.common.metadata.tasks.TaskDef("generic_type_string");
        retryableDef.setRetryCount(1);
        retryableDef.setRetryDelaySeconds(0);
        eventTaskDef.setTaskDefinition(retryableDef);
        scheduledEventTask.setStatus(TaskModel.Status.FAILED);

        workflowExecutor.decide(workflow.getWorkflowId());
        assertEquals(2, workflow.getTasks().size());
        TaskModel retryTask = workflow.getTasks().get(1);
        assertEquals(TaskModel.Status.IN_PROGRESS, retryTask.getStatus());
        assertEquals(
                "Retry attempt scheduled by DeciderService must publish once (2 total across 2 attempts)",
                2,
                publishedMessages.size());
        assertEquals(retryTask.getTaskId(), publishedMessages.get(1).getId());
    }

    @Test
    public void doWhileScheduleNextIterationPublishesAsyncCompleteEventOnceAndSkipsSweeps() {
        WorkflowTask eventTaskDef = buildAsyncCompleteEventTaskDef("loop_event_ref");

        WorkflowTask doWhileTaskDef = new WorkflowTask();
        doWhileTaskDef.setName("loop_task");
        doWhileTaskDef.setTaskReferenceName("loop_task_ref");
        doWhileTaskDef.setType(TaskType.DO_WHILE.name());
        doWhileTaskDef.setLoopCondition(
                "if ($.loop_task_ref['iteration'] < 2) { true; } else { false; }");
        doWhileTaskDef.setLoopOver(List.of(eventTaskDef));

        WorkflowDef wfDef = new WorkflowDef();
        wfDef.setName("do_while_async_event_repro");
        wfDef.setVersion(1);
        wfDef.setTasks(List.of(doWhileTaskDef));

        WorkflowModel workflow = new WorkflowModel();
        workflow.setWorkflowId("wf-dowhile-1");
        workflow.setWorkflowDefinition(wfDef);
        workflow.setStatus(WorkflowModel.Status.RUNNING);
        workflow.setTasks(new ArrayList<>());

        when(executionDAOFacade.getWorkflowModel(workflow.getWorkflowId(), true))
                .thenReturn(workflow);

        // Iteration 1 scheduled via DoWhile -> scheduleNextIteration() -> scheduleTask()
        workflowExecutor.decide(workflow.getWorkflowId());
        assertEquals(
                "DO_WHILE iteration 1 must publish asyncComplete EVENT exactly once",
                1,
                publishedMessages.size());

        TaskModel iter1Event =
                workflow.getTasks().stream()
                        .filter(t -> TaskType.TASK_TYPE_EVENT.equals(t.getTaskType()))
                        .findFirst()
                        .orElseThrow();
        assertEquals(TaskModel.Status.IN_PROGRESS, iter1Event.getStatus());
        assertEquals(iter1Event.getTaskId(), publishedMessages.get(0).getId());

        // Subsequent sweeper passes must not re-publish
        for (int sweep = 0; sweep < 3; sweep++) {
            workflowExecutor.decide(workflow.getWorkflowId());
        }
        assertEquals(
                "Sweeper passes during DO_WHILE iteration 1 must not re-publish",
                1,
                publishedMessages.size());

        // Complete iteration 1 -> iteration 2 scheduled via scheduleNextIteration()
        iter1Event.setStatus(TaskModel.Status.COMPLETED);
        workflowExecutor.decide(workflow.getWorkflowId());
        assertEquals(
                "DO_WHILE iteration 2 must publish asyncComplete EVENT exactly once (2 total)",
                2,
                publishedMessages.size());

        for (int sweep = 0; sweep < 3; sweep++) {
            workflowExecutor.decide(workflow.getWorkflowId());
        }
        assertEquals(
                "Sweeper passes during DO_WHILE iteration 2 must not re-publish",
                2,
                publishedMessages.size());
    }

    @Test
    public void manualRetryPublishesReplacementAsyncCompleteEventOnceAndSkipsSweeps() {
        WorkflowTask eventTaskDef = buildAsyncCompleteEventTaskDef("manual_retry_event_ref");

        WorkflowDef wfDef = new WorkflowDef();
        wfDef.setName("manual_retry_async_event_repro");
        wfDef.setVersion(1);
        wfDef.setTasks(List.of(eventTaskDef));

        WorkflowModel workflow = new WorkflowModel();
        workflow.setWorkflowId("wf-manual-retry-1");
        workflow.setWorkflowDefinition(wfDef);
        workflow.setStatus(WorkflowModel.Status.RUNNING);
        workflow.setTasks(new ArrayList<>());

        when(executionDAOFacade.getWorkflowModel(workflow.getWorkflowId(), true))
                .thenReturn(workflow);

        // Initial run
        workflowExecutor.decide(workflow.getWorkflowId());
        assertEquals(1, publishedMessages.size());
        TaskModel firstAttempt = workflow.getTasks().get(0);

        // Fail the task and workflow (no auto-retries configured)
        firstAttempt.setStatus(TaskModel.Status.FAILED);
        workflowExecutor.decide(workflow.getWorkflowId());
        assertEquals(WorkflowModel.Status.FAILED, workflow.getStatus());

        // Manual retry schedules replacement directly via scheduleTask()
        workflowExecutor.retry(workflow.getWorkflowId(), false);
        assertEquals(
                "Manual retry must publish replacement asyncComplete EVENT exactly once (2 total)",
                2,
                publishedMessages.size());
        TaskModel replacement = workflow.getTasks().get(1);
        assertEquals(TaskModel.Status.IN_PROGRESS, replacement.getStatus());
        assertEquals(replacement.getTaskId(), publishedMessages.get(1).getId());

        // Subsequent sweeper passes must not re-publish
        for (int sweep = 0; sweep < 3; sweep++) {
            workflowExecutor.decide(workflow.getWorkflowId());
        }
        assertEquals(
                "Sweeper passes after manual retry must not re-publish",
                2,
                publishedMessages.size());
    }

    @Test
    public void rerunFromTaskPublishesRestartedAsyncCompleteEventOnceAndSkipsSweeps() {
        WorkflowTask eventTaskDef = buildAsyncCompleteEventTaskDef("rerun_event_ref");

        WorkflowDef wfDef = new WorkflowDef();
        wfDef.setName("rerun_async_event_repro");
        wfDef.setVersion(1);
        wfDef.setTasks(List.of(eventTaskDef));

        WorkflowModel workflow = new WorkflowModel();
        workflow.setWorkflowId("wf-rerun-1");
        workflow.setWorkflowDefinition(wfDef);
        workflow.setStatus(WorkflowModel.Status.RUNNING);
        workflow.setCreateTime(System.currentTimeMillis());
        workflow.setTasks(new ArrayList<>());

        when(executionDAOFacade.getWorkflowModel(workflow.getWorkflowId(), true))
                .thenReturn(workflow);

        // Initial run and complete workflow
        workflowExecutor.decide(workflow.getWorkflowId());
        assertEquals(1, publishedMessages.size());
        TaskModel eventTask = workflow.getTasks().get(0);
        eventTask.setStatus(TaskModel.Status.COMPLETED);
        workflowExecutor.decide(workflow.getWorkflowId());
        assertEquals(WorkflowModel.Status.COMPLETED, workflow.getStatus());

        // Rerun from the existing EVENT task
        RerunWorkflowRequest rerunRequest = new RerunWorkflowRequest();
        rerunRequest.setReRunFromWorkflowId(workflow.getWorkflowId());
        rerunRequest.setReRunFromTaskId(eventTask.getTaskId());
        workflowExecutor.rerun(rerunRequest);

        assertEquals(TaskModel.Status.IN_PROGRESS, eventTask.getStatus());
        assertEquals(
                "Rerun from task must publish restarted asyncComplete EVENT exactly once (2 total)",
                2,
                publishedMessages.size());
        assertEquals(eventTask.getTaskId(), publishedMessages.get(1).getId());

        // Subsequent sweeper passes must not re-publish
        for (int sweep = 0; sweep < 3; sweep++) {
            workflowExecutor.decide(workflow.getWorkflowId());
        }
        assertEquals(
                "Sweeper passes after rerun-from-task must not re-publish",
                2,
                publishedMessages.size());
    }

    @Test
    public void publishFailurePersistsFailedStatusAndAllowsConfiguredRetryToRun() {
        // Persist deep copies of tasks so reloading from persistence catches any unpersisted
        // in-memory status transition (e.g. FAILED reverting to IN_PROGRESS on sweep reload).
        Map<String, TaskModel> persistedTasks = new LinkedHashMap<>();
        org.mockito.Mockito.doAnswer(
                        inv -> {
                            List<TaskModel> created = inv.getArgument(0);
                            for (TaskModel t : created) {
                                persistedTasks.put(t.getTaskId(), t.copy());
                            }
                            return created;
                        })
                .when(executionDAOFacade)
                .createTasks(any());
        org.mockito.Mockito.doAnswer(
                        inv -> {
                            TaskModel updated = inv.getArgument(0);
                            persistedTasks.put(updated.getTaskId(), updated.copy());
                            return null;
                        })
                .when(executionDAOFacade)
                .updateTask(any());
        org.mockito.Mockito.doAnswer(
                        inv -> {
                            List<TaskModel> updated = inv.getArgument(0);
                            for (TaskModel t : updated) {
                                persistedTasks.put(t.getTaskId(), t.copy());
                            }
                            return null;
                        })
                .when(executionDAOFacade)
                .updateTasks(any());

        AtomicBoolean failFirstPublish = new AtomicBoolean(true);
        org.mockito.Mockito.doAnswer(
                        inv -> {
                            if (failFirstPublish.compareAndSet(true, false)) {
                                throw new RuntimeException("simulated AMQP publish failure");
                            }
                            List<Message> batch = inv.getArgument(0);
                            publishedMessages.addAll(batch);
                            return null;
                        })
                .when(recordingQueue)
                .publish(any());

        WorkflowTask eventTaskDef = buildAsyncCompleteEventTaskDef("publish_fail_event_ref");
        TaskDef retryableDef = new TaskDef("generic_type_string");
        retryableDef.setRetryCount(1);
        retryableDef.setRetryDelaySeconds(0);
        eventTaskDef.setTaskDefinition(retryableDef);

        WorkflowDef wfDef = new WorkflowDef();
        wfDef.setName("publish_failure_retry_repro");
        wfDef.setVersion(1);
        wfDef.setTasks(List.of(eventTaskDef));

        WorkflowModel persistedWorkflow = new WorkflowModel();
        persistedWorkflow.setWorkflowId("wf-publish-fail-1");
        persistedWorkflow.setWorkflowDefinition(wfDef);
        persistedWorkflow.setStatus(WorkflowModel.Status.RUNNING);
        persistedWorkflow.setTasks(new ArrayList<>());

        when(executionDAOFacade.getWorkflowModel(persistedWorkflow.getWorkflowId(), true))
                .thenAnswer(
                        inv -> {
                            WorkflowModel reloaded = new WorkflowModel();
                            reloaded.setWorkflowId(persistedWorkflow.getWorkflowId());
                            reloaded.setWorkflowDefinition(wfDef);
                            reloaded.setStatus(persistedWorkflow.getStatus());
                            List<TaskModel> copies = new ArrayList<>();
                            for (TaskModel t : persistedTasks.values()) {
                                copies.add(t.copy());
                            }
                            reloaded.setTasks(copies);
                            return reloaded;
                        });

        // First decide(): attempt 1 publish throws -> FAILED is persisted -> retry policy
        // schedules attempt 2 -> attempt 2 publishes once and stays IN_PROGRESS.
        workflowExecutor.decide(persistedWorkflow.getWorkflowId());

        List<TaskModel> reloadedTasks = new ArrayList<>(persistedTasks.values());
        assertEquals(
                "Persisted tasks must contain failed attempt 1 and retried attempt 2",
                2,
                reloadedTasks.size());
        assertEquals(
                "Attempt 1 failure must be persisted to the datastore",
                TaskModel.Status.FAILED,
                reloadedTasks.get(0).getStatus());
        assertEquals(
                "Attempt 2 must be persisted as IN_PROGRESS",
                TaskModel.Status.IN_PROGRESS,
                reloadedTasks.get(1).getStatus());
        assertEquals(
                "Configured retry attempt must publish exactly once", 1, publishedMessages.size());
        assertEquals(reloadedTasks.get(1).getTaskId(), publishedMessages.get(0).getId());

        // Subsequent sweeper reloads from persistence must not re-publish
        for (int sweep = 0; sweep < 3; sweep++) {
            workflowExecutor.decide(persistedWorkflow.getWorkflowId());
        }
        assertEquals(
                "Subsequent sweeps after reload must not re-publish", 1, publishedMessages.size());
    }

    private WorkflowTask buildAsyncCompleteEventTaskDef(String refName) {
        WorkflowTask eventTaskDef = new WorkflowTask();
        eventTaskDef.setName("generic_type_string");
        eventTaskDef.setTaskReferenceName(refName);
        eventTaskDef.setType(TaskType.EVENT.name());
        eventTaskDef.setSink(
                "amqp_exchange:aue.agent.action?routingKey=aue.agent.action.agent-1.range-1");
        eventTaskDef.setAsyncComplete(true);
        Map<String, Object> inputParams = new HashMap<>();
        inputParams.put("asyncComplete", true);
        inputParams.put(
                "sink",
                "amqp_exchange:aue.agent.action?routingKey=aue.agent.action.agent-1.range-1");
        eventTaskDef.setInputParameters(inputParams);
        return eventTaskDef;
    }
}
