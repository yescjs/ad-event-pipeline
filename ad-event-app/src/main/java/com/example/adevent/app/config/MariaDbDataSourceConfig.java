package com.example.adevent.app.config;

import org.springframework.boot.autoconfigure.jdbc.DataSourceProperties;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

import javax.sql.DataSource;

/**
 * MariaDB DataSource 빈 명시적 등록.
 *
 * 왜 필요한가?
 * - Spring Boot는 DataSource 타입 빈이 이미 있으면(ClickHouseConfig의 clickHouseDataSource)
 *   기본 DataSource 자동 설정을 건너뜀.
 * - 그래서 application.yml의 spring.datasource.url=mariadb... 설정만으로는 DataSource가 생기지 않음.
 * - JPA는 "기본 DataSource"(=@Primary)를 타고 들어가므로, MariaDB용을 명시적으로 @Primary로 등록해야
 *   Hibernate DDL이 올바른 DB로 실행됨 (ClickHouse로 갔을 때 AUTO_INCREMENT 에러).
 *
 * 편의점 비유: "JPA/Hibernate에게 '장부는 이쪽(MariaDB)이야'라고 명찰 달아주기"
 *
 * 왜 DataSourceProperties.initializeDataSourceBuilder() 패턴인가?
 * - DataSourceBuilder.create()만 쓰면 HikariCP의 jdbcUrl 속성 매핑이 누락되어
 *   "jdbcUrl is required with driverClassName" 에러 발생.
 * - initializeDataSourceBuilder()는 DataSourceProperties에서 url/user/password/driver를
 *   Hikari 전용 속성(jdbcUrl)으로 올바르게 매핑해서 builder를 초기화.
 */
@Configuration
public class MariaDbDataSourceConfig {

    @Bean
    @Primary
    @ConfigurationProperties("spring.datasource")
    public DataSourceProperties mariaDbDataSourceProperties() {
        return new DataSourceProperties();
    }

    @Bean
    @Primary
    public DataSource mariaDbDataSource(DataSourceProperties properties) {
        return properties.initializeDataSourceBuilder().build();
    }
}
