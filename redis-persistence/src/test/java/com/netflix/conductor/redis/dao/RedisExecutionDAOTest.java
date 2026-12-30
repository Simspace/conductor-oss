/*
 * Copyright 2022 Conductor Authors.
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
package com.netflix.conductor.redis.dao;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.junit4.SpringRunner;

import com.netflix.conductor.common.config.TestObjectMapperConfiguration;
import com.netflix.conductor.common.metadata.tasks.TaskDef;
import com.netflix.conductor.core.config.ConductorProperties;
import com.netflix.conductor.dao.ExecutionDAO;
import com.netflix.conductor.dao.ExecutionDAOTest;
import com.netflix.conductor.model.TaskModel;
import com.netflix.conductor.redis.config.RedisProperties;
import com.netflix.conductor.redis.jedis.JedisMock;
import com.netflix.conductor.redis.jedis.JedisProxy;
import com.netflix.conductor.redis.jedis.JedisSentinel;
import com.netflix.conductor.redis.jedis.JedisStandalone;

import com.fasterxml.jackson.databind.ObjectMapper;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolAbstract;
import redis.clients.jedis.commands.JedisCommands;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ContextConfiguration(classes = {TestObjectMapperConfiguration.class})
@RunWith(SpringRunner.class)
public class RedisExecutionDAOTest extends ExecutionDAOTest {

    private RedisExecutionDAO executionDAO;

    @Autowired private ObjectMapper objectMapper;

    @Before
    public void init() {
        ConductorProperties conductorProperties = mock(ConductorProperties.class);
        RedisProperties properties = mock(RedisProperties.class);
        when(properties.getEventExecutionPersistenceTTL()).thenReturn(Duration.ofSeconds(5));
        JedisCommands jedisMock = new JedisMock();
        JedisProxy jedisProxy = new JedisProxy(jedisMock);

        executionDAO =
                new RedisExecutionDAO(jedisProxy, objectMapper, conductorProperties, properties);
    }

    @Test
    public void testCorrelateTaskToWorkflowInDS() {
        String workflowId = "workflowId";
        String taskId = "taskId1";
        String taskDefName = "task1";

        TaskDef def = new TaskDef();
        def.setName("task1");
        def.setConcurrentExecLimit(1);

        TaskModel task = new TaskModel();
        task.setTaskId(taskId);
        task.setWorkflowInstanceId(workflowId);
        task.setReferenceTaskName("ref_name");
        task.setTaskDefName(taskDefName);
        task.setTaskType(taskDefName);
        task.setStatus(TaskModel.Status.IN_PROGRESS);
        List<TaskModel> tasks = executionDAO.createTasks(Collections.singletonList(task));
        assertNotNull(tasks);
        assertEquals(1, tasks.size());

        executionDAO.correlateTaskToWorkflowInDS(taskId, workflowId);
        tasks = executionDAO.getTasksForWorkflow(workflowId);
        assertNotNull(tasks);
        assertEquals(workflowId, tasks.get(0).getWorkflowInstanceId());
        assertEquals(taskId, tasks.get(0).getTaskId());
    }

    @Test
    public void testGetTasksReturnsStoredTasksInOrderAndSkipsMissingIds() {
        // Default: one GET per task.
        assertGetTasksOrderAndMissingIds(executionDAO);
    }

    @Test
    public void testGetTasksBatchedUsesMgetForSentinelAndSkipsMissingAndEmptyValues() {
        Jedis jedis = mock(Jedis.class);
        JedisPoolAbstract pool = mock(JedisPoolAbstract.class);
        when(pool.getResource()).thenReturn(jedis);

        TaskModel task0 = newTask("batched-task-0", "ref_0");
        TaskModel task1 = newTask("batched-task-1", "ref_1");
        try {
            when(jedis.mget(any(String[].class)))
                    .thenReturn(
                            Arrays.asList(
                                    objectMapper.writeValueAsString(task0),
                                    null,
                                    "",
                                    objectMapper.writeValueAsString(task1)));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        ConductorProperties conductorProperties = mock(ConductorProperties.class);
        RedisProperties redisProperties = new RedisProperties(conductorProperties);
        redisProperties.setEventExecutionPersistenceTTL(Duration.ofSeconds(5));
        redisProperties.setBatchedTaskReadsEnabled(true);
        RedisExecutionDAO batchedDAO =
                new RedisExecutionDAO(
                        new JedisProxy(new JedisSentinel(pool)),
                        objectMapper,
                        conductorProperties,
                        redisProperties);

        List<TaskModel> loaded =
                batchedDAO.getTasks(
                        List.of("batched-task-0", "missing", "empty", "batched-task-1"));

        assertEquals(2, loaded.size());
        assertEquals("batched-task-0", loaded.get(0).getTaskId());
        assertEquals("ref_0", loaded.get(0).getReferenceTaskName());
        assertEquals("batched-task-1", loaded.get(1).getTaskId());
        assertEquals("ref_1", loaded.get(1).getReferenceTaskName());
        verify(jedis).mget(any(String[].class));
        verify(jedis, never()).get(any(String.class));
        assertTrue(batchedDAO.getTasks(Collections.emptyList()).isEmpty());
    }

    @Test
    public void testGetTasksBatchedUsesMgetForStandalone() {
        Jedis jedis = mock(Jedis.class);
        JedisPool pool = mock(JedisPool.class);
        when(pool.getResource()).thenReturn(jedis);

        TaskModel task = newTask("standalone-task-0", "ref_0");
        try {
            when(jedis.mget(any(String[].class)))
                    .thenReturn(List.of(objectMapper.writeValueAsString(task)));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        ConductorProperties conductorProperties = mock(ConductorProperties.class);
        RedisProperties redisProperties = new RedisProperties(conductorProperties);
        redisProperties.setEventExecutionPersistenceTTL(Duration.ofSeconds(5));
        redisProperties.setBatchedTaskReadsEnabled(true);
        RedisExecutionDAO batchedDAO =
                new RedisExecutionDAO(
                        new JedisProxy(new JedisStandalone(pool)),
                        objectMapper,
                        conductorProperties,
                        redisProperties);

        List<TaskModel> loaded = batchedDAO.getTasks(List.of("standalone-task-0"));
        assertEquals(1, loaded.size());
        assertEquals("standalone-task-0", loaded.get(0).getTaskId());
        verify(jedis).mget(any(String[].class));
        verify(jedis, never()).get(any(String.class));
    }

    @Test
    public void testGetTasksBatchedFallsBackToSingleGetOutsideSentinelAndStandalone() {
        ConductorProperties conductorProperties = mock(ConductorProperties.class);
        RedisProperties redisProperties = new RedisProperties(conductorProperties);
        redisProperties.setEventExecutionPersistenceTTL(Duration.ofSeconds(5));
        redisProperties.setBatchedTaskReadsEnabled(true);
        JedisProxy proxy = new JedisProxy(new JedisMock());
        RedisExecutionDAO batchedDAO =
                new RedisExecutionDAO(proxy, objectMapper, conductorProperties, redisProperties);
        assertGetTasksOrderAndMissingIds(batchedDAO);
    }

    private void assertGetTasksOrderAndMissingIds(RedisExecutionDAO dao) {
        List<TaskModel> tasks = new ArrayList<>();
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 25; i++) {
            TaskModel task = newTask("batched-task-" + i, "ref_" + i);
            tasks.add(task);
            ids.add(task.getTaskId());
        }
        dao.createTasks(tasks);
        ids.add(10, "no-such-task");
        ids.add("another-missing-task");

        List<TaskModel> loaded = dao.getTasks(ids);

        assertEquals(25, loaded.size());
        for (int i = 0; i < 25; i++) {
            assertEquals("batched-task-" + i, loaded.get(i).getTaskId());
            assertEquals("ref_" + i, loaded.get(i).getReferenceTaskName());
        }
        assertTrue(dao.getTasks(Collections.emptyList()).isEmpty());
        assertTrue(dao.getTasks(List.of("no-such-task")).isEmpty());
    }

    private TaskModel newTask(String taskId, String refName) {
        TaskModel task = new TaskModel();
        task.setTaskId(taskId);
        task.setWorkflowInstanceId("batched-wf");
        task.setReferenceTaskName(refName);
        task.setTaskDefName("batched_task");
        task.setTaskType("batched_task");
        task.setStatus(TaskModel.Status.SCHEDULED);
        return task;
    }

    @Override
    protected ExecutionDAO getExecutionDAO() {
        return executionDAO;
    }
}
