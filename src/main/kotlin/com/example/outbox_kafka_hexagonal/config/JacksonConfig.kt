package com.example.outbox_kafka_hexagonal.config

import tools.jackson.databind.ObjectMapper
import tools.jackson.databind.json.JsonMapper
import tools.jackson.module.kotlin.KotlinModule
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

@Configuration
class JacksonConfig {

	@Bean
	fun objectMapper(): ObjectMapper =
		JsonMapper.builder()
			.addModule(KotlinModule.Builder().build())
			.build()
}
