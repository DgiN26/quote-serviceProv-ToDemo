import { useState } from 'react';
import './ManagePortfolios.css';
import WebSocketView from '../WebSocketView/WebSocketView';

const ManagePortfolios = ({ portfolios, onBack }) => {
    const [activePortfolio, setActivePortfolio] = useState(null);

    return (
        <div className="manage-portfolios">
            <button className="back-btn" onClick={onBack}>← Назад</button>
            <h2 className="manage-title">УПРАВЛЕНИЕ ПОРТФЕЛЯМИ</h2>

            <div className="manage-layout">
                <div className="portfolio-list">
                    <h3 className="list-title">Портфели</h3>
                    {portfolios.map((p) => (
                        <div
                            key={p.id}
                            className={`portfolio-item ${activePortfolio?.id === p.id ? 'active' : ''}`}
                            onClick={() => setActivePortfolio(p)}
                        >
                            <span className="portfolio-name">{p.name}</span>
                            <span className="portfolio-strategy">{p.strategy}</span>
                        </div>
                    ))}
                </div>

                <div className="portfolio-view">
                    {activePortfolio ? (
                        <WebSocketView portfolio={activePortfolio} />
                    ) : (
                        <p className="no-selection">Выберите портфель слева</p>
                    )}
                </div>
            </div>
        </div>
    );
};

export default ManagePortfolios;