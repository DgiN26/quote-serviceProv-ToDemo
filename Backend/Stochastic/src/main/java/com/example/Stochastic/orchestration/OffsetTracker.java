package com.example.Stochastic.orchestration;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashSet;
import java.util.Set;

/**
 * Отслеживает обработанные offset'ы сообщений из ZapuskStrategiy.
 * Хранит в памяти + синхронизирует с файлом для персистентности.
 */
public class OffsetTracker {

    private final Set<Long> processedOffsets;
    private final Path filePath;

    public OffsetTracker(String filePath) {
        this.filePath = Paths.get(filePath);
        this.processedOffsets = new HashSet<>();
        load();
    }

    /**
     * Загружает обработанные offset'ы из файла.
     */
    private void load() {
        try {
            if (Files.exists(filePath)) {
                Files.lines(filePath).forEach(line -> {
                    try {
                        processedOffsets.add(Long.parseLong(line.trim()));
                    } catch (NumberFormatException ignored) {}
                });
                System.out.println("   📂 Загружено " + processedOffsets.size() + " обработанных offset'ов из " + filePath);
            } else {
                Files.createDirectories(filePath.getParent());
                System.out.println("   📂 Файл offset'ов не найден, начинаем с чистого списка");
            }
        } catch (IOException e) {
            System.err.println("   ⚠️ Ошибка при загрузке offset'ов: " + e.getMessage());
        }
    }

    /**
     * Проверяет был ли offset уже обработан.
     */
    public boolean isProcessed(long offset) {
        return processedOffsets.contains(offset);
    }

    /**
     * Отмечает offset как обработанный (в памяти + файл).
     */
    public void markProcessed(long offset) {
        processedOffsets.add(offset);
        appendToFile(offset);
    }

    /**
     * Добавляет один offset в файл.
     */
    private synchronized void appendToFile(long offset) {
        try (BufferedWriter writer = new BufferedWriter(new FileWriter(filePath.toFile(), true))) {
            writer.write(String.valueOf(offset));
            writer.newLine();
            writer.flush();
        } catch (IOException e) {
            System.err.println("   ⚠️ Ошибка при записи offset'а в файл: " + e.getMessage());
        }
    }

    /**
     * Сохраняет все offset'ы в файл (полная перезапись).
     */
    public void save() {
        try (BufferedWriter writer = new BufferedWriter(new FileWriter(filePath.toFile(), false))) {
            for (long offset : processedOffsets) {
                writer.write(String.valueOf(offset));
                writer.newLine();
            }
            writer.flush();
            System.out.println("   💾 Сохранено " + processedOffsets.size() + " offset'ов в " + filePath);
        } catch (IOException e) {
            System.err.println("   ⚠️ Ошибка при сохранении offset'ов: " + e.getMessage());
        }
    }

    /**
     * Возвращает количество обработанных offset'ов.
     */
    public int size() {
        return processedOffsets.size();
    }
}