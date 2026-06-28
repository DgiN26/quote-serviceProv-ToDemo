const API_URL = 'http://localhost:8072/api/strategy/start';

/**
 * Формирует JSON в формате CalculationRequest для отправки в NeApiGateWay.
 * Структура соответствует requesti.json с массивом strategies.
 * Все параметры приходят из UI через sections, хардкод отсутствует.
 */
export const buildPortfolioJson = (config) => {
    // Собираем секции из переданных параметров
    const sections = config.sections || {};
    
    // Формируем одну стратегию (выбранную пользователем)
    // БЕЗ ХАРДКОДА moneyManagement — все параметры приходят из sections
    const strategy = {
        name: config.strategyKey,
        enabled: true,
        allocation: config.allocation || 1.0,
        instruments: config.instruments && config.instruments.includes("ALL") 
            ? ["ALL"] 
            : config.instruments || [],
        oscelytor: {},
        trend: { enabled: false },
        lc: { enabled: false },
        signal_priority: { 
            first: "lc", 
            second: "oscelytor", 
            third: "trend" 
        },
        trend_filter: { enabled: false },
        entry: {
            entry_at_first_minute: true,
            hour: 10,
            minute: 0
        }
    };

    // Заполняем секции из параметров (включая money_management)
    Object.entries(sections).forEach(([sectionKey, section]) => {
        // Если есть параметры — копируем их
        if (section.params && Object.keys(section.params).length > 0) {
            strategy[sectionKey] = { ...section.params };
        }
        
        // Если есть enabled — устанавливаем
        if (section.enabled !== undefined) {
            if (typeof strategy[sectionKey] === 'object' && strategy[sectionKey] !== null) {
                strategy[sectionKey].enabled = section.enabled;
            } else {
                strategy[sectionKey] = { enabled: section.enabled };
            }
        }
    });

    // Формируем итоговый JSON
    return {
        userId: config.userId,
        total_capital: config.total_capital || 100000,
        capital_mode: config.capital_mode || "allocation",
        from_date: config.fromDate,
        till_date: config.tillDate,
        instruments: config.instruments || [],
        strategies: [strategy]
    };
};

/**
 * Отправляет JSON в NeApiGateWay.
 */
export const sendPortfolio = async (json) => {
    console.log("📤 Отправка портфеля в NeApiGateWay...");
    console.log("📍 URL:", API_URL);
    console.log("📦 Body:", JSON.stringify(json, null, 2));

    try {
        const response = await fetch(API_URL, {
            method: 'POST',
            headers: { 
                'Content-Type': 'application/json' 
            },
            body: JSON.stringify(json)
        });

        const result = await response.json();
        
        if (response.ok) {
            console.log("✅ Портфель отправлен:", result);
            return { 
                status: "ok", 
                message: result.message || result.сообщение || "Задача принята",
                taskId: result.taskId,
                userId: result.userId
            };
        } else {
            console.error("❌ Ошибка сервера:", result);
            return { 
                status: "error", 
                message: result.message || result.сообщение || "Ошибка сервера" 
            };
        }
    } catch (error) {
        console.error("❌ Ошибка сети:", error.message);
        return { 
            status: "error", 
            message: "Не удалось подключиться к серверу. Проверьте, запущен ли NeApiGateWay." 
        };
    }
};