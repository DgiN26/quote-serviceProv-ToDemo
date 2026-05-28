import './Home.css';
import Button from '../../components/Button/Button';

const Home = ({ onCreatePortfolio, onManagePortfolios }) => {
    return (
        <div className="home">
            <h1 className="home-title">UNIVERS TRADING</h1>
            <div className="home-buttons">
                <Button text="Создать портфель" onClick={onCreatePortfolio} />
                <Button text="Управление портфелями" onClick={onManagePortfolios} variant="secondary" />
            </div>
        </div>
    );
};

export default Home;