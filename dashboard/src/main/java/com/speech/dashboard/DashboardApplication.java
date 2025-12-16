package com.speech.dashboard;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class DashboardApplication {

    public static void main(String[] args) {
        System.out.println("=".repeat(80));
        System.out.println("Speech Analytics Dashboard - Lambda Architecture");
        System.out.println("Real-time visualization of multi-modal speech data");
        System.out.println("=".repeat(80));
        SpringApplication.run(DashboardApplication.class, args);
    }
}
