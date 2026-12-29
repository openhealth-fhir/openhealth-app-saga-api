package us.myong.openhealth.saga

import javax.sql.DataSource
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Primary
import org.springframework.jdbc.support.JdbcTransactionManager
import org.springframework.scheduling.annotation.EnableScheduling

@SpringBootApplication
@EnableScheduling
class SagaApplication {
    @Bean @Primary
    fun transactionManager(dataSource: DataSource) = JdbcTransactionManager(dataSource)
}

fun main(args: Array<String>) { runApplication<SagaApplication>(*args) }
