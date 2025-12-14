package scheduleclient.trainscheduleclient;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.ComponentScan;

@SpringBootApplication
@ComponentScan(basePackages = {"scheduleclient.trainscheduleclient", "com.example.config"})
public class TrainScheduleClientApplication {
    public static void main(String[] args) {
        SpringApplication.run(TrainScheduleClientApplication.class, args);
    }
}