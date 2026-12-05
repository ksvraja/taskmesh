package com.palmyralabs.taskmesh.max.starter;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.mock.env.MockEnvironment;

import com.palmyralabs.taskmesh.starter.QueueMode;
import com.palmyralabs.taskmesh.starter.TaskmeshProperties;

class MaxDefaultsTest {

    private static QueueMode resolved(MockEnvironment env) {
        ConfigurationPropertySources.attach(env);
        TaskmeshProperties p = Binder.get(env).bind("taskmesh", TaskmeshProperties.class).orElseGet(TaskmeshProperties::new);
        return ((TaskmeshProperties) new MaxDefaults(env).postProcessAfterInitialization(p, "p")).getQueueMode();
    }

    @Test
    void unsetIsPartitioned() {
        assertEquals(QueueMode.PARTITIONED, resolved(new MockEnvironment()));
    }

    @Test
    void unsetPromotionIsThrottledAndAnExplicitEagerWins() {
        MockEnvironment env = new MockEnvironment();
        ConfigurationPropertySources.attach(env);
        TaskmeshProperties p = new TaskmeshProperties();
        new MaxDefaults(env).postProcessAfterInitialization(p, "p");
        assertEquals(com.palmyralabs.taskmesh.starter.BacklogPromotion.THROTTLED, p.getBacklogPromotion());
        MockEnvironment eager = new MockEnvironment().withProperty("taskmesh.backlog-promotion", "EAGER");
        TaskmeshProperties q = Binder.get(eager).bind("taskmesh", TaskmeshProperties.class).get();
        new MaxDefaults(eager).postProcessAfterInitialization(q, "q");
        assertEquals(com.palmyralabs.taskmesh.starter.BacklogPromotion.EAGER, q.getBacklogPromotion());
    }

    @Test
    void anExplicitFifoWins() {
        assertEquals(QueueMode.FIFO, resolved(new MockEnvironment().withProperty("taskmesh.queue-mode", "FIFO")));
    }

    @Test
    void theRelaxedEnvironmentFormCounts() {
        MockEnvironment env = new MockEnvironment();
        env.getPropertySources().addFirst(new org.springframework.core.env.SystemEnvironmentPropertySource(
                "systemEnvironment", java.util.Map.of("TASKMESH_QUEUEMODE", "FIFO")));
        assertEquals(QueueMode.FIFO, resolved(env));
    }
}
