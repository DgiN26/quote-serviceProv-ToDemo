package com.example.Univers.controller;

import com.example.Univers.config.ClickHouseFunctionInstaller;
import com.example.Univers.logging.Logger;
import com.example.Univers.orchestration.CalculationRequest;
import com.example.Univers.orchestration.UniversOrchestrator;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/univers")
public class UniversController {

    private final Logger log = Logger.getLogger(UniversController.class);

    @Autowired
    private UniversOrchestrator orchestrator;

    @PostMapping("/calculate")
    public String calculate(@RequestBody CalculationRequest request) {
        log.info("Получен запрос на расчёт от пользователя: {}", request.getUserId());
        orchestrator.calculate(request);
        return "Расчёт запущен. Результаты будут сохранены в логах.";
    }

    @GetMapping("/symbols")
    public List<String> getSymbols() {
        return orchestrator.getAvailableSymbols();
    }

    @GetMapping("/dates/{symbol}")
    public List<String> getDates(@PathVariable String symbol) {
        return orchestrator.getAvailableDates(symbol);
    }

    @Autowired
    private ClickHouseFunctionInstaller functionInstaller;

    @GetMapping("/functions/status")
    public Map<String, Object> getFunctionsStatus() {
        Map<String, Object> status = new HashMap<>();
        status.put("installed", functionInstaller.isFunctionsInstalled());
        status.put("auto_install", true);
        return status;
    }

    @PostMapping("/functions/reinstall")
    public String reinstallFunctions() {
        functionInstaller.reinstallFunctions();
        return "Функции переустановлены";
    }
}