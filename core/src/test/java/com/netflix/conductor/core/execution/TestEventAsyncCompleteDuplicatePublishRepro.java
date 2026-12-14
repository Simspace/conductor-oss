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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.Before;
import org.junit.Test;

import com.netflix.conductor.common.metadata.tasks.TaskType;
import com.netflix.conductor.common.metadata.workflow.WorkflowDef;
import com.netflix.conductor.common.metadata.workflow.WorkflowTask;
import com.netflix.conductor.core.config.ConductorProperties;
import com.netflix.conductor.core.dal.ExecutionDAOFacade;
import com.netflix.conductor.core.events.EventQueueProvider;
import com.netflix.conductor.core.events.EventQueues;
import com.netflix.conductor.core.events.queue.Message;
import com.netflix.conductor.core.events.queue.ObservableQueue;
import com.netflix.conductor.core.execution.mapper.EventTaskMapper;
import com.netflix.conductor.core.execution.mapper.TaskMapper;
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
    private List<Message> publishedMessages;

    @Before
    public void setUp() {
        ObjectMapper objectMapper = new ObjectMapper();
        ParametersUtils parametersUtils = new ParametersUtils(objectMapper);
        publishedMessages = new CopyOnWriteArrayList<>();

        ObservableQueue recordingQueue = mock(ObservableQueue.class);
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

        Event eventSystemTask = new Event(eventQueues, parametersUtils, objectMapper);
        SystemTaskRegistry systemTaskRegistry = new SystemTaskRegistry(Set.of(eventSystemTask));

        MetadataDAO metadataDAO = mock(MetadataDAO.class);
        Map<String, TaskMapper> taskMappers = new HashMap<>();
        taskMappers.put(TaskType.EVENT.name(), new EventTaskMapper(parametersUtils));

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

        executionDAOFacade = mock(ExecutionDAOFacade.class);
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
        workflowExecutor.decide(workflow.getWorkflowId());

        assertEquals(1, workflow.getTasks().size());
        TaskModel scheduledEventTask = workflow.getTasks().get(0);
        assertEquals(TaskModel.Status.IN_PROGRESS, scheduledEventTask.getStatus());
        assertEquals(
                scheduledEventTask.getTaskId(),
                scheduledEventTask.getOutputData().get("event_published"));
        assertEquals(
                "Single initial decide() must publish the asyncComplete EVENT task exactly once",
                1,
                publishedMessages.size());
        org.junit.Assert.assertFalse(
                "Published AMQP payload must not include internal event_published marker",
                publishedMessages.get(0).getPayload().contains("event_published"));
        org.mockito.Mockito.verify(executionDAOFacade, org.mockito.Mockito.atLeastOnce())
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
                                                                                                        .getTaskId())
                                                                                && scheduledEventTask
                                                                                        .getTaskId()
                                                                                        .equals(
                                                                                                t.getOutputData()
                                                                                                        .get(
                                                                                                                "event_published")))));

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
}
