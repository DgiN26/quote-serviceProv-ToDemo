import { useState, useEffect, useRef } from 'react';
import './WebSocketView.css';
import Button from '../../components/Button/Button';

const WebSocketView = ({ portfolio }) => {
    const [isFullscreen, setIsFullscreen] = useState(false);
    const [isConnected, setIsConnected] = useState(false);
    const [portfolioData, setPortfolioData] = useState(null);
    const [trades, setTrades] = useState([]);
    const wsRef = useRef(null);

    const connectWebSocket = () => {
        const ws = new WebSocket(`ws://localhost:8097/ws/${portfolio.userId}`);
        
        ws.onopen = () => {
            setIsConnected(true);
        };

        ws.onmessage = (event) => {
            const data = JSON.parse(event.data);
            
            if (data.тип === 'ОБНОВЛЕНИЕ_ПОРТФЕЛЯ') {
                setPortfolioData(data);
            }
            
            if (data.тип === 'ИСТОРИЯ_СДЕЛОК') {
                setTrades(prev => [...prev, ...data.сделки]);
            }
        };

        ws.onclose = () => {
            setIsConnected(false);
        };

        wsRef.current = ws;
    };

    const disconnectWebSocket = () => {
        if (wsRef.current) {
            wsRef.current.close();
            wsRef.current = null;
        }
        setIsConnected(false);
    };

    useEffect(() => {
        return () => {
            disconnectWebSocket();
        };
    }, []);

    const toggleFullscreen = () => {
        setIsFullscreen(!isFullscreen);
    };

    return (
        <div className={`websocket-view ${isFullscreen ? 'fullscreen' : ''}`} onClick={toggleFullscreen}>
            {!isConnected ? (
                <div className="ws-connect">
                    <p className="ws-status">Портфель: {portfolio.name}</p>
                    <Button text="Подключиться" onClick={connectWebSocket} variant="primary" />
                </div>
            ) : (
                <>
                    <div className="ws-header">
                        <span className="ws-portfolio-name">{portfolio.name}</span>
                        <span className="ws-indicator">● LIVE</span>
                    </div>

                    <div className="ws-content">
                        {portfolioData && (
                            <div className="portfolio-card">
                                <h3>Капитал</h3>
                                <p className="capital-total">{portfolioData.общийКапитал} ₽</p>
                                <div className="capital-details">
                                    <span>Свободно: {portfolioData.свободныйКапитал} ₽</span>
                                    <span>В акциях: {portfolioData.капиталВАкциях} ₽</span>
                                </div>
                                <p className={`pnl ${portfolioData.общаяПрибыль >= 0 ? 'positive' : 'negative'}`}>
                                    P&L: {portfolioData.общаяПрибыль} ₽ ({portfolioData.общаяПрибыльПроцент}%)
                                </p>
                            </div>
                        )}

                        {trades.length > 0 && (
                            <div className="trades-card">
                                <h3>История сделок</h3>
                                <div className="trades-list">
                                    {trades.slice(-10).reverse().map((trade, idx) => (
                                        <div key={idx} className="trade-row">
                                            <span className="trade-symbol">{trade.тикер}</span>
                                            <span className={`trade-type ${trade.тип === 'LONG' ? 'long' : 'short'}`}>
                                                {trade.тип}
                                            </span>
                                            <span className={`trade-pnl ${trade.прибыль >= 0 ? 'positive' : 'negative'}`}>
                                                {trade.прибыль} ₽
                                            </span>
                                        </div>
                                    ))}
                                </div>
                            </div>
                        )}
                    </div>

                    <div className="ws-stop">
                        <Button text="ВРЕМЯ СТОП" onClick={disconnectWebSocket} variant="danger" />
                    </div>
                </>
            )}
        </div>
    );
};

export default WebSocketView;