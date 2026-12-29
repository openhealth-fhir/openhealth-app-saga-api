package us.myong.openhealth.saga.infrastructure.security

import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.security.config.annotation.web.builders.HttpSecurity
import org.springframework.security.config.http.SessionCreationPolicy

@Configuration
class SagaSecurity {
    @Bean
    fun security(http: HttpSecurity) = http
        .csrf { it.disable() }
        .sessionManagement { it.sessionCreationPolicy(SessionCreationPolicy.STATELESS) }
        .authorizeHttpRequests {
            it.requestMatchers(org.springframework.http.HttpMethod.GET, "/api/sagas/*", "/api/sagas/*/events").hasAuthority("SCOPE_saga.read")
                .requestMatchers(org.springframework.http.HttpMethod.POST, "/api/sagas", "/api/sagas/*/cancel")
                .hasAuthority("SCOPE_saga.write").anyRequest().denyAll()
        }.oauth2ResourceServer { it.jwt {} }.build()
}
