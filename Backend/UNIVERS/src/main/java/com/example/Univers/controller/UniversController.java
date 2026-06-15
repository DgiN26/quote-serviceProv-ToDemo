package com.example.Univers.controller;

import com.example.Univers.config.ClickHouseConfig;
import com.example.Univers.logging.Logger;
import com.example.Univers.model.CalculationRequest;
import com.example.Univers.model.CalculationTask;
import com.example.Univers.service.OrchestratorService;
import com.example.Univers.service.DataLoadService;
import com.example.Univers.service.RedisPublisher;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/univers")
public class UniversController {

    private final Logger log = Logger.getLogger(UniversController.class);

    @Autowired
    private OrchestratorService orchestratorService;

    @Autowired
    private DataLoadService dataLoadService;

    @Autowired
    private ClickHouseConfig clickHouseConfig;

    @Autowired
    private RedisPublisher redisPublisher;

    // ClickHouseFunctionInstaller полностью удалён

    @PostMapping("/calculate")
    public String calculate(@RequestBody CalculationRequest request) {
        log.info("Получен запрос на расчёт от пользователя: {}", request.getUserId());

        try (Connection conn = clickHouseConfig.getConnection()) {
            orchestratorService.calculate(request, conn);
        } catch (SQLException e) {
            log.error("Ошибка подключения к ClickHouse: {}", e.getMessage());
            return "Ошибка подключения к ClickHouse: " + e.getMessage();
        } catch (Exception e) {
            log.error("Ошибка при расчёте: {}", e.getMessage());
            return "Ошибка: " + e.getMessage();
        }

        return "Расчёт запущен. Результаты будут сохранены в логах.";
    }

    @GetMapping("/symbols")
    public List<String> getSymbols() {
        try (Connection conn = clickHouseConfig.getConnection()) {
            return dataLoadService.getAvailableSymbols(conn);
        } catch (SQLException e) {
            log.error("Ошибка подключения к ClickHouse: {}", e.getMessage());
            return List.of();
        } catch (Exception e) {
            log.error("Ошибка получения списка символов: {}", e.getMessage());
            return List.of();
        }
    }

    @GetMapping("/dates/{symbol}")
    public List<String> getDates(@PathVariable String symbol) {
        try (Connection conn = clickHouseConfig.getConnection()) {
            return dataLoadService.getAvailableDates(conn, symbol);
        } catch (SQLException e) {
            log.error("Ошибка подключения к ClickHouse: {}", e.getMessage());
            return List.of();
        } catch (Exception e) {
            log.error("Ошибка получения дат: {}", e.getMessage());
            return List.of();
        }
    }

    @PostMapping("/calculate/async")
    public String calculateAsync(@RequestBody CalculationRequest request) {
        String taskId = UUID.randomUUID().toString();

        CalculationTask task = new CalculationTask();
        task.setTaskId(taskId);
        task.setUserId(request.getUserId());
        task.setRequest(request);
        task.setTimestamp(System.currentTimeMillis());

        redisPublisher.publish("tasks", task);

        return "Task accepted: " + taskId;
    }

    // Эндпоинты /functions/status и /functions/reinstall УДАЛЕНЫ
}