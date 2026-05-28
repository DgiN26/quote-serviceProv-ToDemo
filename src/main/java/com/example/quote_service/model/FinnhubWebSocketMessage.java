package com.example.quote_service.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.math.BigDecimal;
import java.util.List;

public class FinnhubWebSocketMessage {
    private String type;
    private List<TradeData> data;

    public String getType() { return type; }
    public void setType(String type) { this.type = type; }
    public List<TradeData> getData() { return data; }
    public void setData(List<TradeData> data) { this.data = data; }

    public static class TradeData {
        private String s;  // symbol
        private BigDecimal p;  // price
        private BigDecimal v;  // volume
        private Long t;  // timestamp

        public String getS() { return s; }
        public void setS(String s) { this.s = s; }
        public BigDecimal getP() { return p; }
        public void setP(BigDecimal p) { this.p = p; }
        public BigDecimal getV() { return v; }
        public void setV(BigDecimal v) { this.v = v; }
        public Long getT() { return t; }
        public void setT(Long t) { this.t = t; }
    }
}