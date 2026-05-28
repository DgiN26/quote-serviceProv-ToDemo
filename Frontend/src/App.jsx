import { useState } from 'react';
import './App.css';
import Home from './screens/Home/Home';
import CreatePortfolio from './screens/CreatePortfolio/CreatePortfolio';
import InstrumentsSelect from './screens/InstrumentsSelect/InstrumentsSelect';
import StrategySelect from './screens/StrategySelect/StrategySelect';
import StrategyParams from './screens/StrategyParams/StrategyParams';
import ManagePortfolios from './screens/ManagePortfolios/ManagePortfolios';
import instruments from './data/instruments';
import strategies from './data/strategies';
import { buildPortfolioJson, sendPortfolio } from './services/portfolioService';

const USER_ID = 'google_play_user_123456';

const App = () => {
    // Навигация
    const [screen, setScreen] = useState('home');

    // Данные создания портфеля
    const [selectedInstruments, setSelectedInstruments] = useState([]);
    const [fromDate, setFromDate] = useState('');
    const [tillDate, setTillDate] = useState('');
    const [selectedStrategy, setSelectedStrategy] = useState(null);
    const [strategyParams, setStrategyParams] = useState(null);

    // Портфели пользователя
    const [portfolios, setPortfolios] = useState([]);

    // Обработчики
    const handleInstrumentsAccept = (tickers) => {
        setSelectedInstruments(tickers);
        setScreen('createPortfolio');
    };

    const handleStrategySelect = (key) => {
        setSelectedStrategy(key);
        setScreen('strategyParams');
    };

    const handleStrategyParamsConfirm = (values, enabled) => {
        setStrategyParams({ values, enabled });
        setScreen('createPortfolio');
    };

    const handleSubmit = async () => {
        // Находим выбранную стратегию чтобы получить её sections
        const strategy = strategies.find(s => s.key === selectedStrategy);
        
        // Формируем полную конфигурацию секций со значениями из формы
        const sections = {};
        if (strategy?.sections && strategyParams?.values) {
            Object.entries(strategy.sections).forEach(([sectionKey, section]) => {
                sections[sectionKey] = {
                    ...section,
                    enabled: strategyParams.enabled[sectionKey] !== false
                };
                
                if (section.params) {
                    sections[sectionKey].params = {};
                    Object.entries(section.params).forEach(([paramKey, paramConfig]) => {
                        const fullKey = `${sectionKey}.${paramKey}`;
                        sections[sectionKey].params[paramKey] = 
                            strategyParams.values[fullKey] ?? paramConfig.default;
                    });
                }
            });
        }

        const json = buildPortfolioJson({
            userId: USER_ID,
            instruments: selectedInstruments,
            fromDate,
            tillDate,
            strategyKey: selectedStrategy,
            sections
        });

        await sendPortfolio(json);

        // Добавляем портфель в список
        const newPortfolio = {
            id: Date.now(),
            name: `Портфель ${portfolios.length + 1}`,
            strategy: selectedStrategy,
            userId: USER_ID,
            json
        };
        setPortfolios([...portfolios, newPortfolio]);

        // Возвращаемся на главную
        setScreen('home');
    };

    // Рендер экранов
    switch (screen) {
        case 'home':
            return (
                <Home
                    onCreatePortfolio={() => setScreen('createPortfolio')}
                    onManagePortfolios={() => setScreen('managePortfolios')}
                />
            );

        case 'createPortfolio':
            return (
                <CreatePortfolio
                    onBack={() => setScreen('home')}
                    onSelectInstruments={() => setScreen('instrumentsSelect')}
                    onSelectStrategy={() => setScreen('strategySelect')}
                    selectedInstruments={selectedInstruments}
                    selectedStrategy={selectedStrategy}
                    strategyParams={strategyParams}
                    fromDate={fromDate}
                    tillDate={tillDate}
                    onFromDateChange={setFromDate}
                    onTillDateChange={setTillDate}
                    onSubmit={handleSubmit}
                />
            );

        case 'instrumentsSelect':
            return (
                <InstrumentsSelect
                    instruments={instruments}
                    selected={selectedInstruments}
                    onAccept={handleInstrumentsAccept}
                    onBack={() => setScreen('createPortfolio')}
                />
            );

        case 'strategySelect':
            return (
                <StrategySelect
                    strategies={strategies}
                    onSelect={handleStrategySelect}
                    onBack={() => setScreen('createPortfolio')}
                />
            );

        case 'strategyParams':
            const strategy = strategies.find(s => s.key === selectedStrategy);
            return (
                <StrategyParams
                    strategyKey={selectedStrategy}
                    sections={strategy?.sections || {}}
                    onConfirm={handleStrategyParamsConfirm}
                    onBack={() => setScreen('strategySelect')}
                />
            );

        case 'managePortfolios':
            return (
                <ManagePortfolios
                    portfolios={portfolios}
                    onBack={() => setScreen('home')}
                />
            );

        default:
            return (
                <Home
                    onCreatePortfolio={() => setScreen('createPortfolio')}
                    onManagePortfolios={() => setScreen('managePortfolios')}
                />
            );
    }
};

export default App;