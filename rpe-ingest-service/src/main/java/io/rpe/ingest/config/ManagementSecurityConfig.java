package io.rpe.ingest.config;

import java.time.Duration;

import jakarta.servlet.DispatcherType;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpMethod;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2TokenValidator;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.JwtValidators;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.web.client.RestTemplate;

/**
 * Security chains for the ingest service (ADR-19, ADR-33).
 * Three path-scoped chains, evaluated in order:
 * webhook (HMAC is the auth), actuator (OAuth2 JWT), fallback (deny).
 * Per-service copy by design (no shared rpe-common jar).
 *
 * <p>{@link ConditionalOnWebApplication}(SERVLET) keeps these beans out of non-web test contexts.
 *
 * <p>ERROR dispatches stay open so MVC's 404/405/413 are not masked as 403 by the /error forward.
 */
@Configuration
@EnableWebSecurity
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
public class ManagementSecurityConfig {

    /**
     * Webhook chain: no framework auth; WebhookSignatureVerifier rejects unsigned requests with 401.
     * Path-only matcher so wrong methods reach MVC (405), not the filter chain.
     */
    @Bean
    @Order(1)
    SecurityFilterChain webhookSecurity(HttpSecurity http) {
        return http
                .securityMatcher("/webhooks/razorpay")
                .authorizeHttpRequests(auth -> auth.anyRequest().permitAll())
                .csrf(AbstractHttpConfigurer::disable)      // HMAC-signed POST, no browser session
                .httpBasic(AbstractHttpConfigurer::disable)
                .formLogin(AbstractHttpConfigurer::disable)
                .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .build();
    }

    /**
     * Actuator chain: same policy as alert/triage/relay (ADR-19).
     * Probes are public; prometheus needs {@code SCOPE_metrics:scrape}.
     */
    @Bean
    @Order(2)
    SecurityFilterChain actuatorSecurity(HttpSecurity http) {
        return http
                .securityMatcher("/actuator/**")
                .authorizeHttpRequests(auth -> auth
                        .requestMatchers(HttpMethod.GET,
                                "/actuator/health/liveness",
                                "/actuator/health/readiness").permitAll()
                        .requestMatchers(HttpMethod.GET, "/actuator/prometheus")
                        .hasAuthority("SCOPE_metrics:scrape")
                        .anyRequest().authenticated())
                .oauth2ResourceServer(o -> o.jwt(Customizer.withDefaults()))
                .csrf(AbstractHttpConfigurer::disable)      // bearer-token only, no cookies
                .httpBasic(AbstractHttpConfigurer::disable)
                .formLogin(AbstractHttpConfigurer::disable)
                .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .build();
    }

    /**
     * Fallback: anything no other chain matches is denied.
     * Without it, unmatched paths bypass Spring Security entirely.
     */
    @Bean
    @Order(3)
    SecurityFilterChain denyRest(HttpSecurity http) {
        return http
                .authorizeHttpRequests(auth -> auth
                        .dispatcherTypeMatchers(DispatcherType.ERROR).permitAll()   // error forward only
                        .anyRequest().denyAll())
                .csrf(AbstractHttpConfigurer::disable)
                .httpBasic(AbstractHttpConfigurer::disable)
                .formLogin(AbstractHttpConfigurer::disable)
                .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .build();
    }

    /**
     * Validates signature (JWKS, timeout-bounded), issuer and audience. Fail-closed: no defaults
     * for jwk-set-uri or issuer.
     */
    @Bean
    JwtDecoder actuatorJwtDecoder(
            @Value("${rpe.security.oauth2.jwk-set-uri}") String jwkSetUri,
            @Value("${rpe.security.oauth2.issuer}") String issuer,
            @Value("${rpe.security.oauth2.audience}") String audience,
            @Value("${rpe.security.oauth2.jwks-connect-timeout-ms:2000}") long connectMs,
            @Value("${rpe.security.oauth2.jwks-read-timeout-ms:2000}") long readMs) {

        SimpleClientHttpRequestFactory rf = new SimpleClientHttpRequestFactory();
        rf.setConnectTimeout(Duration.ofMillis(connectMs));
        rf.setReadTimeout(Duration.ofMillis(readMs));

        NimbusJwtDecoder decoder = NimbusJwtDecoder.withJwkSetUri(jwkSetUri)
                .restOperations(new RestTemplate(rf))
                .build();

        OAuth2TokenValidator<Jwt> withIssuer = JwtValidators.createDefaultWithIssuer(issuer);
        OAuth2TokenValidator<Jwt> withAudience = new AudienceValidator(audience);
        decoder.setJwtValidator(new DelegatingOAuth2TokenValidator<>(withIssuer, withAudience));
        return decoder;
    }
}
