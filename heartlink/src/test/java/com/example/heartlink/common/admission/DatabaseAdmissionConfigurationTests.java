package com.example.heartlink.common.admission;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class DatabaseAdmissionConfigurationTests {

    @Test
    void derivesBothLimitsFromEffectiveHikariMaximumWithoutChangingPoolSettings() {
        HikariDataSource dataSource = mock(HikariDataSource.class);
        when(dataSource.getMaximumPoolSize()).thenReturn(7);

        DatabaseAdmission admission = DatabaseAdmissionConfig.createAdmission(
                dataSource, new DatabaseAdmissionProperties(true, 2));

        var swipeLeases = java.util.stream.IntStream.range(0, 5)
                .mapToObj(ignored -> admission.tryAcquire(DatabaseAdmission.RequestClass.SWIPE))
                .toList();
        assertThat(swipeLeases).allMatch(java.util.Optional::isPresent);
        assertThat(admission.tryAcquire(DatabaseAdmission.RequestClass.SWIPE)).isEmpty();
        var otherOne = admission.tryAcquire(DatabaseAdmission.RequestClass.OTHER_DATABASE_HTTP).orElseThrow();
        var otherTwo = admission.tryAcquire(DatabaseAdmission.RequestClass.OTHER_DATABASE_HTTP).orElseThrow();
        assertThat(admission.tryAcquire(DatabaseAdmission.RequestClass.OTHER_DATABASE_HTTP)).isEmpty();
        swipeLeases.forEach(lease -> lease.orElseThrow().close());
        otherOne.close();
        otherTwo.close();
        org.mockito.Mockito.verify(dataSource).getMaximumPoolSize();
        org.mockito.Mockito.verify(dataSource, org.mockito.Mockito.never()).setMaximumPoolSize(org.mockito.ArgumentMatchers.anyInt());
    }

    @Test
    void failsFastForInvalidReserveOrNonHikariDatasource() {
        HikariDataSource dataSource = mock(HikariDataSource.class);
        when(dataSource.getMaximumPoolSize()).thenReturn(2);
        assertThatThrownBy(() -> DatabaseAdmissionConfig.createAdmission(
                dataSource, new DatabaseAdmissionProperties(true, 2)))
                .isInstanceOf(IllegalStateException.class);

        assertThatThrownBy(() -> DatabaseAdmissionConfig.createAdmission(
                mock(DataSource.class), new DatabaseAdmissionProperties(true, 1)))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void validatesPositiveReserve() {
        assertThatThrownBy(() -> new DatabaseAdmissionProperties(false, 0))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
