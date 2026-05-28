package NeApiGateWay.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.datatype.jsr310.deser.LocalDateDeserializer;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;

public class StrategyRequest {

    @JsonProperty("userId")
    private String userId;

    @JsonProperty("strategy")
    private String strategy;

    @JsonProperty("instruments")
    private List<String> instruments;

    @JsonProperty("from_date")
    @JsonDeserialize(using = LocalDateDeserializer.class)
    private LocalDate fromDate;

    @JsonProperty("till_date")
    @JsonDeserialize(using = LocalDateDeserializer.class)
    private LocalDate tillDate;

    @JsonProperty("parameters")
    private Map<String, Object> parameters;

    public StrategyRequest() {}

    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }

    public String getStrategy() { return strategy; }
    public void setStrategy(String strategy) { this.strategy = strategy; }

    public List<String> getInstruments() { return instruments; }
    public void setInstruments(List<String> instruments) { this.instruments = instruments; }

    public LocalDate getFromDate() { return fromDate; }
    public void setFromDate(LocalDate fromDate) { this.fromDate = fromDate; }

    public LocalDate getTillDate() { return tillDate; }
    public void setTillDate(LocalDate tillDate) { this.tillDate = tillDate; }

    public Map<String, Object> getParameters() { return parameters; }
    public void setParameters(Map<String, Object> parameters) { this.parameters = parameters; }

    @Override
    public String toString() {
        return "StrategyRequest{" +
                "userId='" + userId + '\'' +
                ", strategy='" + strategy + '\'' +
                ", instruments=" + instruments +
                ", fromDate=" + fromDate +
                ", tillDate=" + tillDate +
                '}';
    }
}