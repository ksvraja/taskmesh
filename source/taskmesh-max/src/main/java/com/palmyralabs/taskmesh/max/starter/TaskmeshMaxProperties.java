package com.palmyralabs.taskmesh.max.starter;

import org.springframework.boot.context.properties.ConfigurationProperties;

import lombok.Getter;
import lombok.Setter;

/**
 * Settings that only taskmesh-max understands ({@code taskmesh.max.*}), kept out of
 * the tier-agnostic {@code TaskmeshProperties} so the shared starter does not carry
 * one tier's knobs.
 */
@Getter
@Setter
@ConfigurationProperties(prefix = "taskmesh.max")
public class TaskmeshMaxProperties {

    /**
     * With consumer-supplied partition weights: the largest fraction of the in-flight
     * window one partition may hold, so a newly appearing partition always finds room
     * (2026-12-01). In (0, 1].
     */
    private double partitionMaxShare = 0.8;
}
