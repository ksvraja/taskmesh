package com.palmyralabs.taskmesh.max.starter;

import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.core.env.Environment;

import com.palmyralabs.taskmesh.starter.BacklogPromotion;
import com.palmyralabs.taskmesh.starter.QueueMode;
import com.palmyralabs.taskmesh.starter.TaskmeshProperties;

/**
 * taskmesh-max's own defaults (2026-12-05), where they differ from the starter's (which the simple and pro tiers
 * share and can only run): with {@code taskmesh.queue-mode} not set the bound {@link TaskmeshProperties} read
 * {@link QueueMode#PARTITIONED}, so the pressure engine steers the threads (the partitioned beans match a missing
 * property the same way, {@code matchIfMissing}); with {@code taskmesh.backlog-promotion} not set they read
 * {@link BacklogPromotion#THROTTLED}. An explicit setting always wins.
 */
final class MaxDefaults implements BeanPostProcessor {

    static final String QUEUE_MODE = "taskmesh.queue-mode";
    static final String BACKLOG_PROMOTION = "taskmesh.backlog-promotion";

    private final Environment environment;

    MaxDefaults(Environment environment) {
        this.environment = environment;
    }

    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) {
        if (bean instanceof TaskmeshProperties p) {
            if (!environment.containsProperty(QUEUE_MODE)) {
                p.setQueueMode(QueueMode.PARTITIONED);
            }
            if (!environment.containsProperty(BACKLOG_PROMOTION)) {
                p.setBacklogPromotion(BacklogPromotion.THROTTLED);
            }
        }
        return bean;
    }
}
