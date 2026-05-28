import { useState } from 'react';
import './CreatePortfolio.css';
import Button from '../../components/Button/Button';
import DatePicker from '../../components/DatePicker/DatePicker';

const CreatePortfolio = ({ 
    onBack, 
    onSelectInstruments, 
    onSelectStrategy,
    selectedInstruments,
    selectedStrategy,
    strategyParams,
    fromDate,
    tillDate,
    onFromDateChange,
    onTillDateChange,
    onSubmit
}) => {
    const canSubmit = selectedInstruments.length > 0 && selectedStrategy && fromDate && tillDate;

    return (
        <div className="create-portfolio">
            <button className="back-btn" onClick={onBack}>← Назад</button>
            <h2 className="create-title">СОЗДАНИЕ ПОРТФЕЛЯ</h2>

            <div className="create-section">
                <Button text="Инструменты" onClick={onSelectInstruments} variant="secondary" />
                {selectedInstruments.length > 0 && (
                    <p className="selected-info">Выбрано: {selectedInstruments.length} шт.</p>
                )}
            </div>

            <div className="create-section">
                <h3 className="section-label">Период</h3>
                <div className="date-row">
                    <DatePicker label="с" value={fromDate} onChange={onFromDateChange} />
                    <DatePicker label="по" value={tillDate} onChange={onTillDateChange} />
                </div>
            </div>

            <div className="create-section">
                <Button text={selectedStrategy || "Стратегия"} onClick={onSelectStrategy} variant="secondary" />
                {strategyParams && (
                    <p className="selected-info">Параметры настроены</p>
                )}
            </div>

            <div className="create-submit">
                <Button 
                    text="ВРЕМЯ ПОШЛО" 
                    onClick={onSubmit} 
                    variant="success" 
                    disabled={!canSubmit} 
                />
            </div>
        </div>
    );
};

export default CreatePortfolio;