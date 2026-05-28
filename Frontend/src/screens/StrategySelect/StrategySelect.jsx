import './StrategySelect.css';
import Modal from '../../components/Modal/Modal';

const StrategySelect = ({ strategies, onSelect, onBack }) => {
    return (
        <Modal onClose={onBack}>
            <h2 className="strategy-title">Выбор стратегии</h2>
            
            <div className="strategy-list">
                {strategies.map((s) => (
                    <div
                        key={s.key}
                        className="strategy-item"
                        onClick={() => onSelect(s.key)}
                    >
                        <span className="strategy-name">{s.label}</span>
                        <span className="strategy-arrow">→</span>
                    </div>
                ))}
            </div>
        </Modal>
    );
};

export default StrategySelect;