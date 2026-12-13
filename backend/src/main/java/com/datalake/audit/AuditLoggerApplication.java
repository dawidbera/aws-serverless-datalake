package com.datalake.audit;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/**
 * Entry point for the Data Lake Audit Logger service.
 */
@SpringBootApplication
@ConfigurationPropertiesScan
public class AuditLoggerApplication {

    public static void main(String[] args) {
        SpringApplication.run(AuditLoggerApplication.class, args);
    }
}
