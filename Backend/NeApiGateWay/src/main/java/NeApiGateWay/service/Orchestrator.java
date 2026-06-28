package NeApiGateWay.service;

import NeApiGateWay.logging.Logger;
import NeApiGateWay.model.CalculationRequest;
import NeApiGateWay.model.CalculationTask;
import NeApiGateWay.service.RedisPublisher;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDateTime;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api")
public class Orchestrator {

    private final Logger log = Logger.getLogger(Orchestrator.class);
    private final RedisPublisher redisPublisher;
    private final ObjectMapper objectMapper;

    public Orchestrator(RedisPublisher redisPublisher) {
        this.redisPublisher = redisPublisher;
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());
        this.objectMapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    @PostMapping("/strategy/start")
    public ResponseEntity<Map<String, Object>> startStrategy(@RequestBody CalculationRequest request) {
        LocalDateTime startTime = LocalDateTime.now();

        log.header("📥 ПОЛУЧЕН ЗАПРОС НА ЗАПУСК СТРАТЕГИИ");
        log.info("   👤 User ID:     {}", request.getUserId());
        log.info("   💰 Капитал:     {}", request.getTotalCapital());
        log.info("   📊 Режим:       {}", request.getCapitalMode());
        log.info("   📋 Инструментов: {}", request.getInstruments().size());
        log.info("   📈 Стратегий:   {}", request.getStrategies().size());
        log.info("   📅 Период:      {} → {}", request.getFromDate(), request.getTillDate());

        try {
            // 1. Логируем полный JSON запроса
            try {
                String json = objectMapper.writeValueAsString(request);
                log.info("📦 JSON: {}", json);
            } catch (Exception e) {
                log.warning("   ⚠️ Ошибка сериализации JSON: {}", e.getMessage());
            }

            // 2. Генерируем taskId
            String taskId = UUID.randomUUID().toString();

            // 3. Создаём CalculationTask
            CalculationTask task = new CalculationTask();
            task.setTaskId(taskId);
            task.setUserId(request.getUserId());
            task.setRequest(request);
            task.setTimestamp(System.currentTimeMillis());

            log.info("");
            log.info("📤 Публикация задачи в Redis...");
            log.info("   🆔 Task ID:    {}", taskId);

            // 4. Публикуем в Redis (канал "tasks")
            redisPublisher.publish("tasks", task);

            log.success("Задача опубликована в Redis");

            // 5. Возвращаем ответ
            log.finish("ЗАПРОС ОБРАБОТАН", startTime);
            log.info("   🆔 Task ID:    {}", taskId);
            log.info("   👤 User ID:    {}", request.getUserId());
            log.info("   📊 Стратегий:  {}", request.getStrategies().size());

            return ResponseEntity.ok(Map.of(
                    "status", "OK",
                    "taskId", taskId,
                    "userId", request.getUserId(),
                    "strategies", request.getStrategies().size(),
                    "message", "Задача принята и отправлена в очередь"
            ));

        } catch (Exception e) {
            log.error("❌ Ошибка при обработке запроса: {}", e.getMessage(), e);
            return ResponseEntity.internalServerError().body(Map.of(
                    "status", "ERROR",
                    "message", e.getMessage()
            ));
        }
    }
}