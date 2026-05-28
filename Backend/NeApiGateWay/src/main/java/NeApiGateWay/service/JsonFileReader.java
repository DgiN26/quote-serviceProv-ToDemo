package NeApiGateWay.service;

import NeApiGateWay.logging.Logger;
import NeApiGateWay.model.StrategyRequest;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.File;
import java.nio.file.Path;
import java.nio.file.Paths;

//@Service
public class JsonFileReader {

    private final Logger log = Logger.getLogger(JsonFileReader.class);
    private final ObjectMapper objectMapper;

    @Value("${gateway.input-file:json.json}")
    private String inputFileName;

    public JsonFileReader() {
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());
    }

    public StrategyRequest read() {
        log.info("📂 Поиск файла запроса: {}", inputFileName);

        File file = findFile(inputFileName);

        while (file == null || !file.exists()) {
            if (file != null) {
                log.warning("Файл не найден: {}. Ожидание 5 секунд...", file.getAbsolutePath());
            } else {
                log.warning("Файл не найден: {}. Ожидание 5 секунд...", inputFileName);
            }
            try {
                Thread.sleep(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Interrupted while waiting for input file", e);
            }
            file = findFile(inputFileName);
        }

        try {
            log.info("   📁 Файл найден: {}", file.getAbsolutePath());
            StrategyRequest request = objectMapper.readValue(file, StrategyRequest.class);
            log.success("Файл прочитан успешно");
            log.info("   👤 User ID:     {}", request.getUserId());
            log.info("   📈 Strategy:    {}", request.getStrategy());
            log.info("   📋 Instruments: {}", request.getInstruments());
            log.info("   📅 Period:      {} → {}", request.getFromDate(), request.getTillDate());
            log.info("   ⚙️  Parameters:  {}", request.getParameters() != null ? request.getParameters().size() : 0);
            return request;
        } catch (Exception e) {
            log.error("Ошибка при чтении файла: {}", e.getMessage(), e);
            throw new RuntimeException("Failed to parse input JSON file", e);
        }
    }

    private File findFile(String fileName) {
        // 1. Текущая рабочая директория (где запущена JVM)
        String workingDir = System.getProperty("user.dir");
        log.debug("   🔍 Working dir: {}", workingDir);

        File file = Paths.get(workingDir, fileName).toFile();
        if (file.exists()) {
            log.debug("   ✅ Найден в working dir: {}", file.getAbsolutePath());
            return file;
        }

        // 2. На уровень выше от working dir
        try {
            Path parentPath = Paths.get(workingDir).getParent();
            if (parentPath != null) {
                file = parentPath.resolve(fileName).toFile();
                if (file.exists()) {
                    log.debug("   ✅ Найден в родительской директории: {}", file.getAbsolutePath());
                    return file;
                }
            }
        } catch (Exception e) {
            log.debug("   Не удалось проверить родительскую директорию");
        }

        // 3. На два уровня выше (quote-serviceProv1/)
        try {
            Path grandParentPath = Paths.get(workingDir).getParent().getParent();
            if (grandParentPath != null) {
                file = grandParentPath.resolve(fileName).toFile();
                if (file.exists()) {
                    log.debug("   ✅ Найден на два уровня выше: {}", file.getAbsolutePath());
                    return file;
                }
            }
        } catch (Exception e) {
            log.debug("   Не удалось проверить директорию двумя уровнями выше");
        }

        // 4. Как абсолютный путь
        file = new File(fileName);
        if (file.exists()) {
            log.debug("   ✅ Найден как абсолютный путь: {}", file.getAbsolutePath());
            return file;
        }

        // 5. Относительно classpath (resources)
        try {
            var resource = getClass().getClassLoader().getResource(fileName);
            if (resource != null) {
                file = new File(resource.toURI());
                if (file.exists()) {
                    log.debug("   ✅ Найден в classpath: {}", file.getAbsolutePath());
                    return file;
                }
            }
        } catch (Exception e) {
            log.debug("   Не удалось проверить classpath");
        }

        return null;
    }
}