package com.example.adevent.app.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.sql.DriverManager;
import java.sql.Connection;
import java.util.Properties;

/**
 * ClickHouse JDBC 설정.
 *
 * 편의점 비유: "진짜 배송 트럭(ClickHouse)에 연결하는 설정".
 * 지금까지 임시 창고(InMemory)에 쌓았던 택배를 이제 진짜 트럭에 실을 수 있게 됨.
 *
 * Spring의 기본 DataSource(MariaDB)와 별도로, ClickHouse 전용 JdbcTemplate을 만듦.
 * → @Qualifier("clickHouseJdbcTemplate")로 구분해서 사용.
 */
@Configuration
public class ClickHouseConfig {

    @Value("${clickhouse.url}")
    private String url;

    @Value("${clickhouse.user}")
    private String user;

    @Value("${clickhouse.password}")
    private String password;

    @Bean(name = "clickHouseDataSource")
    public DataSource clickHouseDataSource() {
        // ClickHouse JDBC DataSource를 직접 생성
        // Spring의 기본 DataSource(MariaDB)와 충돌하지 않도록 별도 빈으로 등록
        return new org.springframework.jdbc.datasource.SimpleDriverDataSource() {{
            try {
                setDriverClass((Class<? extends java.sql.Driver>)
                    Class.forName("com.clickhouse.jdbc.ClickHouseDriver"));
            } catch (ClassNotFoundException e) {
                throw new RuntimeException("ClickHouse JDBC driver not found", e);
            }
            setUrl(url);
            setUsername(user);
            setPassword(password);
        }};
    }

    @Bean(name = "clickHouseJdbcTemplate")
    public JdbcTemplate clickHouseJdbcTemplate() {
        return new JdbcTemplate(clickHouseDataSource());
    }
}
