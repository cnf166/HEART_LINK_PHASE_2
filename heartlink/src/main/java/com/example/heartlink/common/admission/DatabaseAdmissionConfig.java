package com.example.heartlink.common.admission;

import com.zaxxer.hikari.HikariDataSource;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

import javax.sql.DataSource;
import java.sql.SQLException;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "app.db-admission", name = "enabled", havingValue = "true")
@EnableConfigurationProperties(DatabaseAdmissionProperties.class)
@Order(Ordered.HIGHEST_PRECEDENCE)
public class DatabaseAdmissionConfig implements WebMvcConfigurer {

    private final DatabaseAdmissionInterceptor interceptor;

    public DatabaseAdmissionConfig(DatabaseAdmissionInterceptor interceptor) {
        this.interceptor = interceptor;
    }

    @Bean
    static DatabaseAdmission databaseAdmission(DataSource dataSource, DatabaseAdmissionProperties properties) {
        return createAdmission(dataSource, properties);
    }

    @Bean
    static DatabaseAdmissionInterceptor databaseAdmissionInterceptor(DatabaseAdmission admission) {
        return new DatabaseAdmissionInterceptor(admission);
    }

    static DatabaseAdmission createAdmission(DataSource dataSource, DatabaseAdmissionProperties properties) {
        HikariDataSource hikari = resolveHikari(dataSource);
        int poolMaximum = hikari.getMaximumPoolSize();
        int reserve = properties.reservedNonSwipeSlots();
        if (poolMaximum <= reserve) {
            throw new IllegalStateException(
                    "Hikari maximumPoolSize must exceed reserved non-swipe slots when admission is enabled");
        }
        return new DatabaseAdmission(poolMaximum, poolMaximum - reserve);
    }

    private static HikariDataSource resolveHikari(DataSource dataSource) {
        if (dataSource instanceof HikariDataSource hikari) {
            return hikari;
        }
        try {
            if (dataSource.isWrapperFor(HikariDataSource.class)) {
                return dataSource.unwrap(HikariDataSource.class);
            }
        } catch (SQLException exception) {
            throw new IllegalStateException("Cannot resolve the effective Hikari datasource", exception);
        }
        throw new IllegalStateException("Database admission requires a resolvable HikariDataSource");
    }

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(interceptor).addPathPatterns("/api/v1/**");
    }
}
