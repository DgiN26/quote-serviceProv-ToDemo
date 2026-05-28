export default [
    {
        key: "stochastic",
        label: "Стохастик",
        sections: {
            oscelytor: {
                label: "Осциллятор",
                params: {
                    k_period:         { label: "Период %K",         type: "number", default: 14,  info: "Период расчета быстрого %K" },
                    d_period:         { label: "Период %D",         type: "number", default: 3,   info: "Период сглаживания %D" },
                    slow_percent:     { label: "Замедление %K",     type: "number", default: 3,   info: "Период замедления slow %K" },
                    oversold:         { label: "Перепроданность",   type: "number", default: 20,  step: 1, info: "Уровень перепроданности" },
                    overbought:       { label: "Перекупленность",   type: "number", default: 80,  step: 1, info: "Уровень перекупленности" },
                    smoothing_type:   { label: "Сглаживание",      type: "select", default: "SMA", options: [{value:"SMA",label:"SMA"},{value:"EMA",label:"EMA"}] }
                }
            },
            trend: {
                label: "Trend",
                enabled: true,
                params: {
                    trend_period:     { label: "Период тренда",     type: "number", default: 4,   info: "Период для определения тренда" },
                    trend_smoothing:  { label: "Сглаживание",      type: "select", default: "SMA", options: [{value:"SMA",label:"SMA"},{value:"EMA",label:"EMA"}] }
                }
            },
            lc: {
                label: "LC (дивергенции)",
                enabled: true,
                params: {
                    divergence_lookback: { label: "Дивергенция (дней)", type: "number", default: 20, info: "Период поиска дивергенций" },
                    hidden_divergence:   { label: "Скрытая дивергенция", type: "boolean", default: false, info: "Искать скрытые дивергенции" }
                }
            },
            money_management: {
                label: "Money Management",
                params: {
                    initial_capital:      { label: "Начальный капитал",    type: "number", default: 1000000, info: "Стартовый капитал" },
                    position_size_percent: { label: "Размер позиции %",     type: "number", default: 5.0, step: 0.5, info: "Процент капитала на позицию" },
                    stop_loss_percent:     { label: "Стоп-лосс %",          type: "number", default: 5.0, step: 0.5, info: "Процент стоп-лосса" },
                    max_holding_days:      { label: "Макс. дней удержания", type: "number", default: 0, info: "0 = без ограничения" }
                }
            },
            entry: {
                label: "Вход",
                params: {
                    entry_at_first_minute: { label: "Вход с первой минуты", type: "boolean", default: true, info: "Входить сразу при сигнале" },
                    entry_hour:            { label: "Час входа",            type: "number", default: 10, min: 0, max: 23, info: "Час входа (0-23)" },
                    entry_minute:         { label: "Минута входа",         type: "number", default: 0, min: 0, max: 59, info: "Минута входа (0-59)" }
                }
            },
            signal_priority: {
                label: "Приоритет сигналов",
                params: {
                    first:  { label: "Первый",  type: "select", default: "lc", options: [{value:"lc",label:"LC"},{value:"oscelytor",label:"Осциллятор"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] },
                    second: { label: "Второй",  type: "select", default: "oscelytor", options: [{value:"lc",label:"LC"},{value:"oscelytor",label:"Осциллятор"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] },
                    third:  { label: "Третий",  type: "select", default: "trend", options: [{value:"lc",label:"LC"},{value:"oscelytor",label:"Осциллятор"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] }
                }
            },
            trend_filter: {
                label: "Фильтр тренда",
                enabled: true,
                params: {
                    bullish: { label: "Bullish", type: "select", default: "LONG_ONLY", options: [{value:"LONG_ONLY",label:"Только LONG"},{value:"NO_SHORT",label:"Без SHORT"},{value:"BOTH",label:"Оба"}] },
                    bearish: { label: "Bearish", type: "select", default: "SHORT_ONLY", options: [{value:"SHORT_ONLY",label:"Только SHORT"},{value:"NO_LONG",label:"Без LONG"},{value:"BOTH",label:"Оба"}] },
                    neutral: { label: "Neutral", type: "select", default: "BOTH", options: [{value:"BOTH",label:"Оба"},{value:"LONG_ONLY",label:"Только LONG"},{value:"SHORT_ONLY",label:"Только SHORT"}] }
                }
            }
        }
    },
    {
        key: "rsi",
        label: "RSI",
        sections: {
            oscelytor: {
                label: "Осциллятор",
                params: {
                    rsi_period:       { label: "Период RSI",       type: "number", default: 14,  info: "Период расчета RSI" },
                    oversold:         { label: "Перепроданность",   type: "number", default: 30,  step: 1, info: "Уровень перепроданности" },
                    overbought:       { label: "Перекупленность",   type: "number", default: 70,  step: 1, info: "Уровень перекупленности" },
                    ma_period:        { label: "Период MA",         type: "number", default: 200, info: "Период скользящей средней" }
                }
            },
            trend: {
                label: "Trend",
                enabled: true,
                params: {
                    trend_ma_period:  { label: "Период MA тренда",  type: "number", default: 200, info: "Период для определения тренда" }
                }
            },
            lc: {
                label: "LC (дивергенции)",
                enabled: true,
                params: {
                    divergence_lookback:      { label: "Дивергенция (дней)",   type: "number", default: 20, info: "Период поиска дивергенций" },
                    enable_divergence_signals: { label: "Сигналы дивергенций",  type: "boolean", default: true, info: "Включить сигналы дивергенций" },
                    enable_zone_signals:       { label: "Сигналы зон",          type: "boolean", default: true, info: "Включить сигналы перекупленности/перепроданности" },
                    enable_center_cross:       { label: "Пересечение центра",   type: "boolean", default: true, info: "Включить сигналы пересечения 50" },
                    filter_by_trend:           { label: "Фильтр по тренду",     type: "boolean", default: true, info: "Фильтровать сигналы по тренду" }
                }
            },
            money_management: {
                label: "Money Management",
                params: {
                    initial_capital:      { label: "Начальный капитал",    type: "number", default: 1000000, info: "Стартовый капитал" },
                    position_size_percent: { label: "Размер позиции %",     type: "number", default: 5.0, step: 0.5, info: "Процент капитала на позицию" },
                    stop_loss_percent:     { label: "Стоп-лосс %",          type: "number", default: 5.0, step: 0.5, info: "Процент стоп-лосса" },
                    max_holding_days:      { label: "Макс. дней удержания", type: "number", default: 0, info: "0 = без ограничения" }
                }
            },
            entry: {
                label: "Вход",
                params: {
                    entry_at_first_minute: { label: "Вход с первой минуты", type: "boolean", default: true, info: "Входить сразу при сигнале" },
                    entry_hour:            { label: "Час входа",            type: "number", default: 10, min: 0, max: 23, info: "Час входа (0-23)" },
                    entry_minute:         { label: "Минута входа",         type: "number", default: 0, min: 0, max: 59, info: "Минута входа (0-59)" }
                }
            },
            signal_priority: {
                label: "Приоритет сигналов",
                params: {
                    first:  { label: "Первый",  type: "select", default: "lc", options: [{value:"lc",label:"LC"},{value:"oscelytor",label:"Осциллятор"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] },
                    second: { label: "Второй",  type: "select", default: "oscelytor", options: [{value:"lc",label:"LC"},{value:"oscelytor",label:"Осциллятор"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] },
                    third:  { label: "Третий",  type: "select", default: "trend", options: [{value:"lc",label:"LC"},{value:"oscelytor",label:"Осциллятор"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] }
                }
            },
            trend_filter: {
                label: "Фильтр тренда",
                enabled: true,
                params: {
                    bullish: { label: "Bullish", type: "select", default: "LONG_ONLY", options: [{value:"LONG_ONLY",label:"Только LONG"},{value:"NO_SHORT",label:"Без SHORT"},{value:"BOTH",label:"Оба"}] },
                    bearish: { label: "Bearish", type: "select", default: "SHORT_ONLY", options: [{value:"SHORT_ONLY",label:"Только SHORT"},{value:"NO_LONG",label:"Без LONG"},{value:"BOTH",label:"Оба"}] },
                    neutral: { label: "Neutral", type: "select", default: "BOTH", options: [{value:"BOTH",label:"Оба"},{value:"LONG_ONLY",label:"Только LONG"},{value:"SHORT_ONLY",label:"Только SHORT"}] }
                }
            }
        }
    },
    {
        key: "macd",
        label: "MACD",
        sections: {
            oscelytor: {
                label: "Осциллятор",
                params: {
                    fast_period:      { label: "Быстрый период",   type: "number", default: 12,  info: "Период быстрой EMA" },
                    slow_period:      { label: "Медленный период", type: "number", default: 26,  info: "Период медленной EMA" },
                    signal_period:    { label: "Сигнальный период", type: "number", default: 9,   info: "Период сигнальной линии" }
                }
            },
            trend: {
                label: "Trend",
                enabled: true,
                params: {
                    trend_period:     { label: "Период тренда",     type: "number", default: 4,   info: "Период для определения тренда" }
                }
            },
            lc: {
                label: "LC (дивергенции)",
                enabled: true,
                params: {
                    divergence_lookback: { label: "Дивергенция (дней)", type: "number", default: 20, info: "Период поиска дивергенций" }
                }
            },
            money_management: {
                label: "Money Management",
                params: {
                    initial_capital:      { label: "Начальный капитал",    type: "number", default: 1000000, info: "Стартовый капитал" },
                    position_size_percent: { label: "Размер позиции %",     type: "number", default: 5.0, step: 0.5, info: "Процент капитала на позицию" },
                    stop_loss_percent:     { label: "Стоп-лосс %",          type: "number", default: 5.0, step: 0.5, info: "Процент стоп-лосса" },
                    max_holding_days:      { label: "Макс. дней удержания", type: "number", default: 0, info: "0 = без ограничения" }
                }
            },
            entry: {
                label: "Вход",
                params: {
                    entry_at_first_minute: { label: "Вход с первой минуты", type: "boolean", default: true, info: "Входить сразу при сигнале" },
                    entry_hour:            { label: "Час входа",            type: "number", default: 10, min: 0, max: 23, info: "Час входа (0-23)" },
                    entry_minute:         { label: "Минута входа",         type: "number", default: 0, min: 0, max: 59, info: "Минута входа (0-59)" }
                }
            },
            signal_priority: {
                label: "Приоритет сигналов",
                params: {
                    first:  { label: "Первый",  type: "select", default: "lc", options: [{value:"lc",label:"LC"},{value:"oscelytor",label:"Осциллятор"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] },
                    second: { label: "Второй",  type: "select", default: "oscelytor", options: [{value:"lc",label:"LC"},{value:"oscelytor",label:"Осциллятор"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] },
                    third:  { label: "Третий",  type: "select", default: "trend", options: [{value:"lc",label:"LC"},{value:"oscelytor",label:"Осциллятор"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] }
                }
            },
            trend_filter: {
                label: "Фильтр тренда",
                enabled: true,
                params: {
                    bullish: { label: "Bullish", type: "select", default: "LONG_ONLY", options: [{value:"LONG_ONLY",label:"Только LONG"},{value:"NO_SHORT",label:"Без SHORT"},{value:"BOTH",label:"Оба"}] },
                    bearish: { label: "Bearish", type: "select", default: "SHORT_ONLY", options: [{value:"SHORT_ONLY",label:"Только SHORT"},{value:"NO_LONG",label:"Без LONG"},{value:"BOTH",label:"Оба"}] },
                    neutral: { label: "Neutral", type: "select", default: "BOTH", options: [{value:"BOTH",label:"Оба"},{value:"LONG_ONLY",label:"Только LONG"},{value:"SHORT_ONLY",label:"Только SHORT"}] }
                }
            }
        }
    },
    {
        key: "bollinger",
        label: "Боллинджер",
        sections: {
            oscelytor: {
                label: "Осциллятор",
                params: {
                    bb_period:         { label: "Период",           type: "number", default: 20,  info: "Период скользящей средней" },
                    bb_k:              { label: "Множитель K",      type: "number", default: 2.0, step: 0.1, info: "Множитель стандартного отклонения" },
                    atr_period:        { label: "Период ATR",       type: "number", default: 14,  info: "Период расчета ATR" }
                }
            },
            trend: { label: "Trend", enabled: false, params: {} },
            lc: { label: "LC", enabled: false, params: {} },
            money_management: {
                label: "Money Management",
                params: {
                    initial_capital:      { label: "Начальный капитал",    type: "number", default: 1000000, info: "Стартовый капитал" },
                    position_size_percent: { label: "Размер позиции %",     type: "number", default: 5.0, step: 0.5, info: "Процент капитала на позицию" },
                    stop_loss_percent:     { label: "Стоп-лосс %",          type: "number", default: 5.0, step: 0.5, info: "Процент стоп-лосса" },
                    max_holding_days:      { label: "Макс. дней удержания", type: "number", default: 0, info: "0 = без ограничения" }
                }
            },
            entry: {
                label: "Вход",
                params: {
                    entry_at_first_minute: { label: "Вход с первой минуты", type: "boolean", default: true, info: "Входить сразу при сигнале" },
                    entry_hour:            { label: "Час входа",            type: "number", default: 10, min: 0, max: 23, info: "Час входа (0-23)" },
                    entry_minute:         { label: "Минута входа",         type: "number", default: 0, min: 0, max: 59, info: "Минута входа (0-59)" }
                }
            },
            signal_priority: {
                label: "Приоритет сигналов",
                params: {
                    first:  { label: "Первый",  type: "select", default: "oscelytor", options: [{value:"oscelytor",label:"Осциллятор"},{value:"lc",label:"LC"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] },
                    second: { label: "Второй",  type: "select", default: "none", options: [{value:"lc",label:"LC"},{value:"oscelytor",label:"Осциллятор"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] },
                    third:  { label: "Третий",  type: "select", default: "none", options: [{value:"lc",label:"LC"},{value:"oscelytor",label:"Осциллятор"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] }
                }
            },
            trend_filter: { label: "Фильтр тренда", enabled: false, params: {} }
        }
    },
    {
        key: "keltner",
        label: "Кельтнер",
        sections: {
            oscelytor: {
                label: "Осциллятор",
                params: {
                    kc_period:         { label: "Период",           type: "number", default: 20,  info: "Период скользящей средней" },
                    kc_multiplier:     { label: "Множитель",        type: "number", default: 1.5, step: 0.1, info: "Множитель ATR" },
                    atr_period:        { label: "Период ATR",       type: "number", default: 20,  info: "Период расчета ATR" }
                }
            },
            trend: { label: "Trend", enabled: false, params: {} },
            lc: { label: "LC", enabled: false, params: {} },
            money_management: {
                label: "Money Management",
                params: {
                    initial_capital:      { label: "Начальный капитал",    type: "number", default: 1000000, info: "Стартовый капитал" },
                    position_size_percent: { label: "Размер позиции %",     type: "number", default: 5.0, step: 0.5, info: "Процент капитала на позицию" },
                    stop_loss_percent:     { label: "Стоп-лосс %",          type: "number", default: 5.0, step: 0.5, info: "Процент стоп-лосса" },
                    max_holding_days:      { label: "Макс. дней удержания", type: "number", default: 0, info: "0 = без ограничения" }
                }
            },
            entry: {
                label: "Вход",
                params: {
                    entry_at_first_minute: { label: "Вход с первой минуты", type: "boolean", default: true, info: "Входить сразу при сигнале" },
                    entry_hour:            { label: "Час входа",            type: "number", default: 10, min: 0, max: 23, info: "Час входа (0-23)" },
                    entry_minute:         { label: "Минута входа",         type: "number", default: 0, min: 0, max: 59, info: "Минута входа (0-59)" }
                }
            },
            signal_priority: {
                label: "Приоритет сигналов",
                params: {
                    first:  { label: "Первый",  type: "select", default: "oscelytor", options: [{value:"oscelytor",label:"Осциллятор"},{value:"lc",label:"LC"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] },
                    second: { label: "Второй",  type: "select", default: "none", options: [{value:"lc",label:"LC"},{value:"oscelytor",label:"Осциллятор"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] },
                    third:  { label: "Третий",  type: "select", default: "none", options: [{value:"lc",label:"LC"},{value:"oscelytor",label:"Осциллятор"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] }
                }
            },
            trend_filter: { label: "Фильтр тренда", enabled: false, params: {} }
        }
    },
    {
        key: "ma_cross",
        label: "MA Cross",
        sections: {
            oscelytor: {
                label: "Осциллятор",
                params: {
                    fast_period:       { label: "Быстрый период",   type: "number", default: 10,  info: "Период быстрой MA" },
                    slow_period:       { label: "Медленный период", type: "number", default: 40,  info: "Период медленной MA" }
                }
            },
            trend: { label: "Trend", enabled: false, params: {} },
            lc: {
                label: "LC",
                enabled: true,
                params: {
                    cross_threshold_percent: { label: "Порог пересечения %", type: "number", default: 1.0, step: 0.1, info: "Минимальный процент пересечения" }
                }
            },
            money_management: {
                label: "Money Management",
                params: {
                    initial_capital:      { label: "Начальный капитал",    type: "number", default: 1000000, info: "Стартовый капитал" },
                    position_size_percent: { label: "Размер позиции %",     type: "number", default: 5.0, step: 0.5, info: "Процент капитала на позицию" },
                    stop_loss_percent:     { label: "Стоп-лосс %",          type: "number", default: 5.0, step: 0.5, info: "Процент стоп-лосса" },
                    max_holding_days:      { label: "Макс. дней удержания", type: "number", default: 0, info: "0 = без ограничения" }
                }
            },
            entry: {
                label: "Вход",
                params: {
                    entry_at_first_minute: { label: "Вход с первой минуты", type: "boolean", default: true, info: "Входить сразу при сигнале" },
                    entry_hour:            { label: "Час входа",            type: "number", default: 10, min: 0, max: 23, info: "Час входа (0-23)" },
                    entry_minute:         { label: "Минута входа",         type: "number", default: 0, min: 0, max: 59, info: "Минута входа (0-59)" }
                }
            },
            signal_priority: {
                label: "Приоритет сигналов",
                params: {
                    first:  { label: "Первый",  type: "select", default: "lc", options: [{value:"lc",label:"LC"},{value:"oscelytor",label:"Осциллятор"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] },
                    second: { label: "Второй",  type: "select", default: "none", options: [{value:"lc",label:"LC"},{value:"oscelytor",label:"Осциллятор"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] },
                    third:  { label: "Третий",  type: "select", default: "none", options: [{value:"lc",label:"LC"},{value:"oscelytor",label:"Осциллятор"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] }
                }
            },
            trend_filter: { label: "Фильтр тренда", enabled: false, params: {} }
        }
    },
    {
        key: "elliott",
        label: "Волны Эллиотта",
        sections: {
            oscelytor: {
                label: "Осциллятор",
                params: {
                    min_wave_lookback:      { label: "Мин. период волны",      type: "number", default: 5,    info: "Минимальный период поиска волн" },
                    max_wave_lookback:      { label: "Макс. период волны",     type: "number", default: 200,  info: "Максимальный период поиска волн" },
                    min_extreme_deviation:  { label: "Мин. отклонение",        type: "number", default: 0.01, step: 0.01, info: "Минимальное отклонение экстремума" },
                    min_wave_amplitude:     { label: "Мин. амплитуда",         type: "number", default: 0.02, step: 0.01, info: "Минимальная амплитуда волны" }
                }
            },
            trend: { label: "Trend", enabled: false, params: {} },
            lc: { label: "LC", enabled: true, params: {} },
            money_management: {
                label: "Money Management",
                params: {
                    initial_capital:      { label: "Начальный капитал",    type: "number", default: 1000000, info: "Стартовый капитал" },
                    position_size_percent: { label: "Размер позиции %",     type: "number", default: 5.0, step: 0.5, info: "Процент капитала на позицию" },
                    stop_loss_percent:     { label: "Стоп-лосс %",          type: "number", default: 5.0, step: 0.5, info: "Процент стоп-лосса" },
                    max_holding_days:      { label: "Макс. дней удержания", type: "number", default: 0, info: "0 = без ограничения" }
                }
            },
            entry: {
                label: "Вход",
                params: {
                    entry_at_first_minute: { label: "Вход с первой минуты", type: "boolean", default: true, info: "Входить сразу при сигнале" },
                    entry_hour:            { label: "Час входа",            type: "number", default: 10, min: 0, max: 23, info: "Час входа (0-23)" },
                    entry_minute:         { label: "Минута входа",         type: "number", default: 0, min: 0, max: 59, info: "Минута входа (0-59)" }
                }
            },
            signal_priority: {
                label: "Приоритет сигналов",
                params: {
                    first:  { label: "Первый",  type: "select", default: "lc", options: [{value:"lc",label:"LC"},{value:"oscelytor",label:"Осциллятор"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] },
                    second: { label: "Второй",  type: "select", default: "none", options: [{value:"lc",label:"LC"},{value:"oscelytor",label:"Осциллятор"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] },
                    third:  { label: "Третий",  type: "select", default: "none", options: [{value:"lc",label:"LC"},{value:"oscelytor",label:"Осциллятор"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] }
                }
            },
            trend_filter: { label: "Фильтр тренда", enabled: false, params: {} }
        }
    },
    {
        key: "adx",
        label: "ADX / DMI",
        sections: {
            oscelytor: {
                label: "Осциллятор",
                params: {
                    adx_period:        { label: "Период ADX",       type: "number", default: 14,  info: "Период расчета ADX" },
                    trend_strong:      { label: "Сильный тренд",    type: "number", default: 25,  step: 1, info: "Порог сильного тренда" },
                    trend_weak:        { label: "Слабый тренд",     type: "number", default: 20,  step: 1, info: "Порог слабого тренда" }
                }
            },
            trend: { label: "Trend", enabled: false, params: {} },
            lc: { label: "LC", enabled: false, params: {} },
            money_management: {
                label: "Money Management",
                params: {
                    initial_capital:      { label: "Начальный капитал",    type: "number", default: 1000000, info: "Стартовый капитал" },
                    position_size_percent: { label: "Размер позиции %",     type: "number", default: 5.0, step: 0.5, info: "Процент капитала на позицию" },
                    stop_loss_percent:     { label: "Стоп-лосс %",          type: "number", default: 5.0, step: 0.5, info: "Процент стоп-лосса" },
                    max_holding_days:      { label: "Макс. дней удержания", type: "number", default: 0, info: "0 = без ограничения" }
                }
            },
            entry: {
                label: "Вход",
                params: {
                    entry_at_first_minute: { label: "Вход с первой минуты", type: "boolean", default: true, info: "Входить сразу при сигнале" },
                    entry_hour:            { label: "Час входа",            type: "number", default: 10, min: 0, max: 23, info: "Час входа (0-23)" },
                    entry_minute:         { label: "Минута входа",         type: "number", default: 0, min: 0, max: 59, info: "Минута входа (0-59)" }
                }
            },
            signal_priority: {
                label: "Приоритет сигналов",
                params: {
                    first:  { label: "Первый",  type: "select", default: "oscelytor", options: [{value:"oscelytor",label:"Осциллятор"},{value:"lc",label:"LC"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] },
                    second: { label: "Второй",  type: "select", default: "none", options: [{value:"lc",label:"LC"},{value:"oscelytor",label:"Осциллятор"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] },
                    third:  { label: "Третий",  type: "select", default: "none", options: [{value:"lc",label:"LC"},{value:"oscelytor",label:"Осциллятор"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] }
                }
            },
            trend_filter: { label: "Фильтр тренда", enabled: false, params: {} }
        }
    },
    {
        key: "ichimoku",
        label: "Ишимоку",
        sections: {
            oscelytor: {
                label: "Осциллятор",
                params: {
                    tenkan_period:     { label: "Tenkan",           type: "number", default: 9,   info: "Период Tenkan-sen" },
                    kijun_period:      { label: "Kijun",             type: "number", default: 26,  info: "Период Kijun-sen" },
                    senkou_b_period:   { label: "Senkou B",          type: "number", default: 52,  info: "Период Senkou Span B" },
                    shift:             { label: "Смещение",          type: "number", default: 26,  info: "Смещение Senkou Span" }
                }
            },
            trend: { label: "Trend", enabled: false, params: {} },
            lc: { label: "LC", enabled: true, params: {} },
            money_management: {
                label: "Money Management",
                params: {
                    initial_capital:      { label: "Начальный капитал",    type: "number", default: 1000000, info: "Стартовый капитал" },
                    position_size_percent: { label: "Размер позиции %",     type: "number", default: 5.0, step: 0.5, info: "Процент капитала на позицию" },
                    stop_loss_percent:     { label: "Стоп-лосс %",          type: "number", default: 5.0, step: 0.5, info: "Процент стоп-лосса" },
                    max_holding_days:      { label: "Макс. дней удержания", type: "number", default: 0, info: "0 = без ограничения" }
                }
            },
            entry: {
                label: "Вход",
                params: {
                    entry_at_first_minute: { label: "Вход с первой минуты", type: "boolean", default: true, info: "Входить сразу при сигнале" },
                    entry_hour:            { label: "Час входа",            type: "number", default: 10, min: 0, max: 23, info: "Час входа (0-23)" },
                    entry_minute:         { label: "Минута входа",         type: "number", default: 0, min: 0, max: 59, info: "Минута входа (0-59)" }
                }
            },
            signal_priority: {
                label: "Приоритет сигналов",
                params: {
                    first:  { label: "Первый",  type: "select", default: "oscelytor", options: [{value:"oscelytor",label:"Осциллятор"},{value:"lc",label:"LC"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] },
                    second: { label: "Второй",  type: "select", default: "lc", options: [{value:"lc",label:"LC"},{value:"oscelytor",label:"Осциллятор"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] },
                    third:  { label: "Третий",  type: "select", default: "none", options: [{value:"lc",label:"LC"},{value:"oscelytor",label:"Осциллятор"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] }
                }
            },
            trend_filter: { label: "Фильтр тренда", enabled: false, params: {} }
        }
    },
    {
        key: "turtle",
        label: "Черепахи",
        sections: {
            oscelytor: {
                label: "Осциллятор",
                params: {
                    system1_entry:     { label: "System 1 вход",    type: "number", default: 20,  info: "Период входа System 1" },
                    system1_exit:      { label: "System 1 выход",   type: "number", default: 10,  info: "Период выхода System 1" },
                    system2_entry:     { label: "System 2 вход",    type: "number", default: 55,  info: "Период входа System 2" },
                    system2_exit:      { label: "System 2 выход",   type: "number", default: 20,  info: "Период выхода System 2" },
                    use_system1:       { label: "System 1",         type: "boolean", default: true, info: "Использовать System 1" },
                    use_system2:       { label: "System 2",         type: "boolean", default: true, info: "Использовать System 2" }
                }
            },
            trend: { label: "Trend", enabled: false, params: {} },
            lc: { label: "LC", enabled: false, params: {} },
            money_management: {
                label: "Money Management",
                params: {
                    initial_capital:      { label: "Начальный капитал",    type: "number", default: 1000000, info: "Стартовый капитал" },
                    position_size_percent: { label: "Размер позиции %",     type: "number", default: 5.0, step: 0.5, info: "Процент капитала на позицию" },
                    stop_loss_percent:     { label: "Стоп-лосс %",          type: "number", default: 5.0, step: 0.5, info: "Процент стоп-лосса" },
                    max_holding_days:      { label: "Макс. дней удержания", type: "number", default: 0, info: "0 = без ограничения" }
                }
            },
            entry: {
                label: "Вход",
                params: {
                    entry_at_first_minute: { label: "Вход с первой минуты", type: "boolean", default: true, info: "Входить сразу при сигнале" },
                    entry_hour:            { label: "Час входа",            type: "number", default: 10, min: 0, max: 23, info: "Час входа (0-23)" },
                    entry_minute:         { label: "Минута входа",         type: "number", default: 0, min: 0, max: 59, info: "Минута входа (0-59)" }
                }
            },
            signal_priority: {
                label: "Приоритет сигналов",
                params: {
                    first:  { label: "Первый",  type: "select", default: "oscelytor", options: [{value:"oscelytor",label:"Осциллятор"},{value:"lc",label:"LC"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] },
                    second: { label: "Второй",  type: "select", default: "none", options: [{value:"lc",label:"LC"},{value:"oscelytor",label:"Осциллятор"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] },
                    third:  { label: "Третий",  type: "select", default: "none", options: [{value:"lc",label:"LC"},{value:"oscelytor",label:"Осциллятор"},{value:"trend",label:"Trend"},{value:"none",label:"Нет"}] }
                }
            },
            trend_filter: { label: "Фильтр тренда", enabled: false, params: {} }
        }
    }
];