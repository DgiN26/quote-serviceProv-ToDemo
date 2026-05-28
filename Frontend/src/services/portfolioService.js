const API_URL = 'http://localhost:8072/api/strategy/start';

/**
 * Формирует JSON для отправки в NeApiGateWay.
 */
export const buildPortfolioJson = (config) => {
    const strategies = {};
    
    const allStrategyKeys = [
        "stochastic", "rsi", "macd", "bollinger", "keltner",
        "ma_cross", "elliott", "adx", "ichimoku", "turtle"
    ];
    
    allStrategyKeys.forEach((key) => {
        const isSelected = (key === config.strategyKey);
        
        strategies[key] = {
            enabled: isSelected,
            oscelytor: {},
            trend: { enabled: false },
            lc: { enabled: false },
            money_management: {
                initial_capital: 1000000,
                position_size_percent: 5.0,
                stop_loss_percent: 5.0,
                max_holding_days: 0
            },
            entry: {
                entry_at_first_minute: true,
                entry_hour: 10,
                entry_minute: 0
            },
            signal_priority: {
                first: "lc",
                second: "oscelytor",
                third: "trend"
            },
            trend_filter: { enabled: false }
        };

        if (isSelected && config.sections) {
            Object.entries(config.sections).forEach(([sectionKey, section]) => {
                if (section.params && Object.keys(section.params).length > 0) {
                    strategies[key][sectionKey] = { ...section.params };
                }
                if (section.enabled !== undefined) {
                    strategies[key][sectionKey].enabled = section.enabled;
                }
            });
        }
    });

    return {
        userId: config.userId,
        strategy: "UNIVERS",
        instruments: config.instruments,
        from_date: config.fromDate,
        till_date: config.tillDate,
        parameters: { strategies }
    };
};

/**
 * Отправляет JSON в NeApiGateWay.
 */
export const sendPortfolio = async (json) => {
    console.log("📤 Отправка портфеля в NeApiGateWay...");
    console.log(JSON.stringify(json, null, 2));

    try {
        const response = await fetch(API_URL, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(json)
        });

        const result = await response.json();
        
        if (response.ok) {
            console.log("✅ Портфель отправлен:", result);
            return { status: "ok", message: result.сообщение };
        } else {
            console.error("❌ Ошибка сервера:", result);
            return { status: "error", message: result.сообщение };
        }
    } catch (error) {
        console.error("❌ Ошибка сети:", error.message);
        return { status: "error", message: "Не удалось подключиться к серверу" };
    }
};