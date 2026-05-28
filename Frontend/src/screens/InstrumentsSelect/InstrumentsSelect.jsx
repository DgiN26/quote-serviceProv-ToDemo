import { useState } from 'react';
import './InstrumentsSelect.css';
import Modal from '../../components/Modal/Modal';
import Button from '../../components/Button/Button';

const InstrumentsSelect = ({ instruments, selected, onAccept, onBack }) => {
    const [selectedSet, setSelectedSet] = useState(new Set(selected));

    const toggleInstrument = (ticker) => {
        const newSet = new Set(selectedSet);
        if (newSet.has(ticker)) {
            newSet.delete(ticker);
        } else {
            newSet.add(ticker);
        }
        setSelectedSet(newSet);
    };

    return (
        <Modal onClose={onBack}>
            <h2 className="instruments-title">Инструменты</h2>
            <p className="instruments-count">Выбрано: {selectedSet.size}</p>
            
            <div className="instruments-list">
                {instruments.map((ticker) => (
                    <div
                        key={ticker}
                        className={`instrument-item ${selectedSet.has(ticker) ? 'selected' : ''}`}
                        onClick={() => toggleInstrument(ticker)}
                    >
                        <span className="instrument-ticker">{ticker}</span>
                        {selectedSet.has(ticker) && <span className="instrument-check">✓</span>}
                    </div>
                ))}
            </div>

            <div className="instruments-actions">
                <Button text="Принять" onClick={() => onAccept([...selectedSet])} variant="success" />
            </div>
        </Modal>
    );
};

export default InstrumentsSelect;