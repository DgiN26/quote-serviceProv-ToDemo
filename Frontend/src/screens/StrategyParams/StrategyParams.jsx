import { useState } from 'react';
import './StrategyParams.css';
import Modal from '../../components/Modal/Modal';
import Button from '../../components/Button/Button';

const StrategyParams = ({ strategyKey, sections, onConfirm, onBack }) => {
    // Состояние: значения всех параметров
    const [values, setValues] = useState(() => {
        const initial = {};
        Object.entries(sections).forEach(([sectionKey, section]) => {
            if (section.params) {
                Object.entries(section.params).forEach(([paramKey, config]) => {
                    initial[`${sectionKey}.${paramKey}`] = config.default;
                });
            }
        });
        return initial;
    });

    // Состояние: enabled для секций
    const [enabled, setEnabled] = useState(() => {
        const initial = {};
        Object.entries(sections).forEach(([sectionKey, section]) => {
            initial[sectionKey] = section.enabled !== false;
        });
        return initial;
    });

    const handleChange = (sectionKey, paramKey, value) => {
        const fullKey = `${sectionKey}.${paramKey}`;
        setValues(prev => ({ ...prev, [fullKey]: value }));
    };

    const toggleEnabled = (sectionKey) => {
        setEnabled(prev => ({ ...prev, [sectionKey]: !prev[sectionKey] }));
    };

    return (
        <Modal onClose={onBack}>
            <h2 className="params-title">Параметры: {strategyKey}</h2>

            <div className="params-sections">
                {Object.entries(sections).map(([sectionKey, section]) => (
                    <div key={sectionKey} className="param-section">
                        <div className="section-header">
                            <h3 className="section-label">{section.label}</h3>
                            {section.params && Object.keys(section.params).length > 0 && (
                                <span
                                    className={`section-checkbox ${enabled[sectionKey] ? 'checked' : ''}`}
                                    onClick={() => toggleEnabled(sectionKey)}
                                >
                                    {enabled[sectionKey] ? '☑' : '☐'}
                                </span>
                            )}
                        </div>

                        {section.params && Object.keys(section.params).length > 0 && (
                            <div className={`section-params ${!enabled[sectionKey] ? 'disabled' : ''}`}>
                                {Object.entries(section.params).map(([paramKey, config]) => (
                                    <div key={paramKey} className="param-item">
                                        <div className="param-header">
                                            <span className="param-label">{config.label}</span>
                                            {config.info && (
                                                <span className="param-info" title={config.info}>ℹ️</span>
                                            )}
                                        </div>

                                        {config.type === 'number' && (
                                            <input
                                                type="number"
                                                className="param-input"
                                                value={values[`${sectionKey}.${paramKey}`] ?? config.default}
                                                onChange={(e) => handleChange(sectionKey, paramKey, parseFloat(e.target.value) || 0)}
                                                disabled={!enabled[sectionKey]}
                                                step={config.step || 1}
                                                min={config.min}
                                                max={config.max}
                                            />
                                        )}

                                        {config.type === 'select' && (
                                            <select
                                                className="param-input"
                                                value={values[`${sectionKey}.${paramKey}`] ?? config.default}
                                                onChange={(e) => handleChange(sectionKey, paramKey, e.target.value)}
                                                disabled={!enabled[sectionKey]}
                                            >
                                                {config.options.map(opt => (
                                                    <option key={opt.value} value={opt.value}>{opt.label}</option>
                                                ))}
                                            </select>
                                        )}

                                        {config.type === 'boolean' && (
                                            <span
                                                className={`param-boolean ${values[`${sectionKey}.${paramKey}`] ? 'true' : 'false'}`}
                                                onClick={() => handleChange(sectionKey, paramKey, !values[`${sectionKey}.${paramKey}`])}
                                            >
                                                {values[`${sectionKey}.${paramKey}`] ? 'Да' : 'Нет'}
                                            </span>
                                        )}
                                    </div>
                                ))}
                            </div>
                        )}
                    </div>
                ))}
            </div>

            <div className="params-actions">
                <Button text="ОК" onClick={() => onConfirm(values, enabled)} variant="success" />
            </div>
        </Modal>
    );
};

export default StrategyParams;