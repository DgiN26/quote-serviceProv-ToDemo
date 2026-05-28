/*
package com.example.Univers.logick;

import java.util.ArrayList;
import java.util.List;

*/
/**
 * Универсальная структура для хранения дневных свечей.
 * Используется ВСЕМИ компонентами: Oscelytor, Trend, LC.
 *
 * ВАЖНО: Поля публичные для быстрого доступа без геттеров/сеттеров.
 * Данные отсортированы по дате.
 *//*

public class DailyHistory {

    public final List<Double> highs = new ArrayList<>();
    public final List<Double> lows = new ArrayList<>();
    public final List<Double> closes = new ArrayList<>();
    public final List<String> dates = new ArrayList<>();

    */
/**
     * Добавляет одну дневную свечу.
     *//*

    public void add(String date, double high, double low, double close) {
        dates.add(date);
        highs.add(high);
        lows.add(low);
        closes.add(close);
    }

    */
/**
     * Количество дневных свечей.
     *//*

    public int size() {
        return dates.size();
    }

    */
/**
     * Проверяет, достаточно ли данных для расчета.
     *//*

    public boolean hasEnoughData(int minRequired) {
        return dates.size() >= minRequired;
    }

    */
/**
     * Сортирует все данные по дате (если загружены не по порядку).
     *//*

    public void sortByDate() {
        // Создаем индексы для сортировки
        List<Integer> indices = new ArrayList<>();
        for (int i = 0; i < dates.size(); i++) {
            indices.add(i);
        }

        indices.sort((a, b) -> dates.get(a).compareTo(dates.get(b)));

        // Создаем отсортированные копии
        List<String> sortedDates = new ArrayList<>();
        List<Double> sortedHighs = new ArrayList<>();
        List<Double> sortedLows = new ArrayList<>();
        List<Double> sortedCloses = new ArrayList<>();

        for (int idx : indices) {
            sortedDates.add(dates.get(idx));
            sortedHighs.add(highs.get(idx));
            sortedLows.add(lows.get(idx));
            sortedCloses.add(closes.get(idx));
        }

        // Заменяем оригинальные списки
        dates.clear();
        dates.addAll(sortedDates);
        highs.clear();
        highs.addAll(sortedHighs);
        lows.clear();
        lows.addAll(sortedLows);
        closes.clear();
        closes.addAll(sortedCloses);
    }
}*/
