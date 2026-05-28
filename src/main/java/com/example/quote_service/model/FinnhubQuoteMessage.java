package com.example.quote_service.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.math.BigDecimal;

public class FinnhubQuoteMessage {
    private String type;
    private QuoteData data;

    public String getType() { return type; }
    public void setType(String type) { this.type = type; }
    public QuoteData getData() { return data; }
    public void setData(QuoteData data) { this.data = data; }

    public static class QuoteData {
        private String s;  // symbol
        private BigDecimal bp;  // bid price
        private BigDecimal ap;  // ask price
        private Long t;  // timestamp

        public String getS() { return s; }
        public void setS(String s) { this.s = s; }
        public BigDecimal getBp() { return bp; }
        public void setBp(BigDecimal bp) { this.bp = bp; }
        public BigDecimal getAp() { return ap; }
        public void setAp(BigDecimal ap) { this.ap = ap; }
        public Long getT() { return t; }
        public void setT(Long t) { this.t = t; }

        public BigDecimal getMidPrice() {
            if (bp != null && ap != null) {
                return bp.add(ap).divide(BigDecimal.valueOf(2));
            }
            return BigDecimal.ZERO;
        }
    }
}