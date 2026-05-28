package NeApiGateWay.service;

import NeApiGateWay.logging.Logger;
import NeApiGateWay.model.StrategyRequest;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;
import java.util.Map;

@RestController
@RequestMapping("/api")
public class Orchestrator {

    private final Logger log = Logger.getLogger(Orchestrator.class);

    private final TopicManager topicManager;
    private final DataCopier dataCopier;
    private final StrategyDispatcher strategyDispatcher;

    private static final String ZAPUSK_TOPIC = "ZapuskStrategiy";

    private String lastUserId = null;

    public Orchestrator(TopicManager topicManager,
                        DataCopier dataCopier,
                        StrategyDispatcher strategyDispatcher) {
        this.topicManager = topicManager;
        this.dataCopier = dataCopier;
        this.strategyDispatcher = strategyDispatcher;
    }

    @PostMapping("/strategy/start")
    public ResponseEntity<Map<String, Object>> startStrategy(@RequestBody StrategyRequest request) {
        LocalDateTime startTime = LocalDateTime.now();

        log.info("");
        log.separator();
        log.info("🔄 ПОЛУЧЕН ЗАПРОС НА ЗАПУСК СТРАТЕГИИ");
        log.info("   👤 User ID:     {}", request.getUserId());
        log.info("   📈 Strategy:    {}", request.getStrategy());
        log.info("   📋 Instruments: {}", request.getInstruments());
        log.info("   📅 Period:      {} → {}", request.getFromDate(), request.getTillDate());
        log.separator();
        log.info("");

        try {
            String newUserId = request.getUserId();

            // Шаг 1: Создаём топик ZapuskStrategiy (один раз)
            topicManager.createTopicIfNotExists(ZAPUSK_TOPIC);

            // Шаг 2: Удаляем старый персональный топик (если userId изменился)
            if (lastUserId != null && !lastUserId.equals(newUserId)) {
                log.info("🗑️  Новый пользователь. Удаление старого топика: {}", lastUserId);
                topicManager.deleteTopic(lastUserId);
                log.success("Старый топик удалён: {}", lastUserId);
                log.info("");
            }

            // Шаг 3: Пересоздаём персональный топик пользователя
            log.info("🔧 Подготовка персонального топика: {}", newUserId);
            topicManager.recreateTopic(newUserId);
            log.success("Персональный топик готов: {}", newUserId);
            log.info("");

            // Шаг 4: Копируем данные из quotes_stocks в персональный топик
            log.info("📥 Копирование данных из {} в {}...", DataCopier.getSourceTopic(), newUserId);
            dataCopier.copyQuotesToUserTopic(
                    request.getUserId(),
                    request.getInstruments(),
                    request.getFromDate(),
                    request.getTillDate()
            );
            log.info("");

            // Шаг 5: Публикуем задание в ZapuskStrategiy
            log.info("📤 Публикация задания в {}...", ZAPUSK_TOPIC);
            strategyDispatcher.dispatch(request);
            log.info("");

            // Обновляем состояние
            lastUserId = newUserId;

            // Итоговый отчёт
            log.finish("ЗАПРОС ОБРАБОТАН", startTime);
            log.info("   👤 User ID:     {}", request.getUserId());
            log.info("   📈 Strategy:    {}", request.getStrategy());
            log.info("   📤 User topic:  {}", newUserId);
            log.info("   📤 Zapusk topic: {}", ZAPUSK_TOPIC);
            log.info("");

            return ResponseEntity.ok(Map.of(
                    "статус", "ОК",
                    "сообщение", "Стратегия запущена",
                    "userId", request.getUserId(),
                    "strategy", request.getStrategy()
            ));

        } catch (Exception e) {
            log.error("❌ Ошибка при обработке запроса: {}", e.getMessage(), e);
            return ResponseEntity.internalServerError().body(Map.of(
                    "статус", "ОШИБКА",
                    "сообщение", e.getMessage()
            ));
        }
    }
}