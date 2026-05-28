import './Checkbox.css';

const Checkbox = ({ checked, onChange, label, disabled = false }) => {
    return (
        <label className={`checkbox-label ${disabled ? 'disabled' : ''}`}>
            <input
                type="checkbox"
                checked={checked}
                onChange={onChange}
                disabled={disabled}
                className="checkbox-input"
            />
            <span className="checkbox-box">{checked ? '☑' : '☐'}</span>
            {label && <span className="checkbox-text">{label}</span>}
        </label>
    );
};

export default Checkbox;