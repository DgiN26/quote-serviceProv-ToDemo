import './DatePicker.css';

const DatePicker = ({ label, value, onChange }) => {
    return (
        <div className="datepicker">
            <label className="datepicker-label">{label}</label>
            <input
                type="date"
                className="datepicker-input"
                value={value}
                onChange={(e) => onChange(e.target.value)}
            />
        </div>
    );
};

export default DatePicker;