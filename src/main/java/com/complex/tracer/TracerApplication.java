package com.complex.tracer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class TracerApplication {

	public static void main(String[] args) {
		SpringApplication.run(TracerApplication.class, args);
	}

}
