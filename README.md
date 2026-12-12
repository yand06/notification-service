# notification-service

Notification Service skeleton: only the application entry point and a `contextLoads` test exist. Business features are not implemented yet.

## Stack

- Java 21
- Spring Boot 3.5.16
- Port 8084

## Run

```powershell
.\mvnw.cmd spring-boot:run
```

Test (uses the Kafka-off test profile):

```powershell
.\mvnw.cmd test
```
