package us.myong.openhealth.saga

import java.time.Instant
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.context.TestConfiguration
import org.springframework.context.annotation.Bean
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.security.oauth2.jwt.JwtDecoder
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*
import com.fasterxml.jackson.databind.ObjectMapper

@SpringBootTest(classes = [SagaApplication::class, SagaHttpTest.Fixture::class], properties = [
    "spring.datasource.url=jdbc:h2:mem:http;MODE=PostgreSQL", "spring.sql.init.mode=always",
    "spring.sql.init.schema-locations=classpath:db/saga.sql", "openhealth.saga.transport=false",
    "spring.security.oauth2.resourceserver.jwt.issuer-uri=https://issuer.invalid",
    "spring.security.oauth2.resourceserver.jwt.audiences=fixture"
])
@AutoConfigureMockMvc
class SagaHttpTest {
    @TestConfiguration
    class Fixture {
        @Bean fun testDecoder() = JwtDecoder { token ->
            Jwt.withTokenValue(token).header("alg", "test").subject(token)
                .expiresAt(Instant.now().plusSeconds(120))
                .claim("saga_resources", listOf("records:a", "care:b", "care:c"))
                .claim("scope", if (token == "reader") "saga.read" else "saga.read saga.write").build()
        }
    }

    @Autowired lateinit var mvc: MockMvc
    @Autowired lateinit var mapper: ObjectMapper

    @Test fun authenticatedOwnerOnly() {
        val root = "/api/sagas"
        fun start(user: String, resource: String) = mvc.perform(post(root)
            .header("Authorization", "Bearer $user").header("Idempotency-Key", "http")
            .contentType("application/json").content("""["records:a","care:$resource"]""")).andReturn().response
        assertEquals(401, mvc.perform(get("$root/any")).andReturn().response.status)
        assertEquals(403, start("reader", "b").status)
        assertEquals(403, start("owner", "ungranted").status)
        val response = start("owner", "b")
        assertEquals(200, response.status)
        val id = mapper.readTree(response.contentAsByteArray)["id"].asText()
        assertEquals(409, start("owner", "c").status)
        fun history(user: String) = mvc.perform(get("$root/$id/events")
            .header("Authorization", "Bearer $user")).andReturn().response
        assertEquals(404, history("other").status)
        assertEquals(200, history("owner").status)
        assertFalse(history("owner").contentAsString.contains("records:a"))
        assertEquals(200, mvc.perform(post("$root/$id/cancel").header("Authorization", "Bearer owner"))
            .andReturn().response.status)
        assertEquals(2, mapper.readTree(history("owner").contentAsByteArray).size())
    }
}
