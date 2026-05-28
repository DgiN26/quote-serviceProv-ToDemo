package com.example.quote_service.services;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Исторический сборщик минутных свечей для MOEX
 * - Поддерживает акции, фьючерсы и валютные пары
 * - Лимит 500 свечей на запрос
 * - Обход по дням (каждый день запрашивается отдельно)
 * - Сохраняет прогресс и может возобновить при перезапуске
 */
//@Service
public class HistoricalDataCollector {

    private static final Logger log = LoggerFactory.getLogger(HistoricalDataCollector.class);

    // Конфигурация
    private static final LocalDateTime START_DATE = LocalDateTime.of(2024, 4, 15, 0, 0);
    private static final LocalDateTime END_DATE = LocalDateTime.of(2026, 4, 15, 0, 0);
    private static final int DELAY_BETWEEN_REQUESTS_MS = 1;   // 1 секунда между запросами
    private static final int DELAY_BETWEEN_SYMBOLS_MS = 5;      // 0.5 секунды между символами
    private static final int MOEX_TIMEOUT_MS = 60000;             // 60 секунд таймаут
    private static final int MAX_RETRIES = 3;                     // Максимум повторов при ошибке

    // Папки для хранения
    private static final String BASE_DIR = "historical_dumps";
    private static final String MOEX_STOCKS_DIR = BASE_DIR + "/moex_stocks";
    private static final String MOEX_FUTURES_DIR = BASE_DIR + "/moex_futuresfull";
    private static final String MOEX_FOREX_DIR = BASE_DIR + "/moex_forex";

    // Прогресс
    private static final String PROGRESS_FILE = BASE_DIR + "/collector_progress.json";

    // ==================== СПИСОК АКЦИЙ MOEX ====================
    private final String[] moexStocks = {
                      "SBER", "GAZP", "LKOH", "ROSN", "VTBR", "TATN", "NVTK", "PLZL", "MGNT", "MOEX",
                      "CHMF", "GMKN", "MTSS", "SNGS", "TATNP", "YNDX", "AFKS", "ALRS", "BANE", "DSKY",
          "FEES", "FIVE", "HYDR", "IRAO", "MAGN", "MFON", "MVID", "NLMK", "PHOR", "PIKK",
           "POLY", "RASP", "RUAL", "SBERP", "SELG", "SGZH", "SIBN", "SMLT", "TRNFP", "UPRO",
            "AFLT", "AGRO", "AKRN", "AMEZ", "APTK", "ARSA", "ASSB", "AVAN", "BANEP", "BELU",
           "BLNG", "BRZL", "BSPB", "BURY", "CBOM", "CHEP", "CHKZ", "CMMT", "CNTL", "COLC",
           "DASB", "DELI", "DIOD", "DIXY", "DNEP", "DZRD", "EELT", "ELTZ", "ENPG", "EPGL",
          "ESMO", "ETLN", "FESH", "FINT", "FORT", "FRZA", "FUEL", "GAZC", "GEMA", "GLTR",
         "GTRK", "GTSS", "HALS", "HRUS", "HSPB", "HSTC", "IGST", "INAR", "INGR", "INTP",
           "ISKJ", "JNOS", "KAZT", "KBSB", "KBTK", "KDSB", "KLSB", "KLZC", "KMAZ", "KMEZ",
          "KOGK", "KRKN", "KROT", "KUZB", "LIFE", "LNZL", "LPSB", "LSRG", "LVHK", "MAGE",
         "MBNK", "MFGS", "MGTS", "MISB", "MRKZ", "MRKV", "MRSB", "MRKY", "MSRS", "MSTT",
         "MTLR", "NAUK", "NFAZ", "NKNC", "NKSH", "NNSB", "NSVZ", "OGKB", "PMSB", "PRMB",
           "RBCM", "RGSS", "RNFT", "ROLO"
    };

    // ==================== СПИСОК ФЬЮЧЕРСОВ MOEX ====================
    private final String[] moexFutures = {
            "CNYRUBF",  "EURRUBF", "USDRUBF", "GLDRUBF", "SLVRUBF", "SBERF", "GAZPF", "RGBIF", "IMOEXF",
            "EuJ4", "UCM4", "JPYJ4", "CHFJ4", "CADJ4", "AUDJ4", "NZDJ4", "TRYJ4",
            "SiJ4", "RiJ4", "MXJ4", "MMJ4", "NAJ4", "RMJ4", "R2J4", "HSJ4", "N2J4", "SXJ4", "DXJ4", "BRJ4",
            "GDJ4", "SVJ4", "NGJ4", "CEJ4", "ANJ4", "ZCJ4", "NCJ4", "ALUJ4", "COPPERJ4", "W4J4",
            "CCJ4", "KCJ4", "OJJ4", "SBJ4", "SAKJ4", "SANJ4", "SuJ4", "LKJ4", "RNJ4", "VBJ4",
            "TTJ4", "MNJ4", "MEJ4", "CHJ4", "GKJ4", "ALJ4", "AKJ4", "MGJ4", "NMJ4", "SNJ4",
            "SOJ4", "RTJ4", "MTJ4", "PHJ4", "PIJ4", "ONJ4", "YDJ4", "X5J4", "VKJ4", "TBJ4",
            "SSJ4", "PSJ4", "SZJ4", "RUJ4", "WUJ4", "SFJ4", "S1J4", "IBJ4", "ETJ4", "BTJ4",
            "EHJ4", "GNJ4", "LDJ4", "LTJ4", "PDJ4", "PTJ4",

            // МАЙ 2024 (K4)
            "EuK4", "UCK4", "JPYK4", "CHFK4", "CADK4", "AUDK4", "NZDK4", "TRYK4",
            "SiK4", "RiK4", "MXK4", "MMK4", "NAK4", "RMK4", "R2K4", "HSK4", "N2K4", "SXK4", "DXK4", "BRK4",
            "GDK4", "SVK4", "NGK4", "CEK4", "ANK4", "ZCK4", "NCK4", "ALUK4", "COPPERK4", "W4K4",
            "CCK4", "KCK4", "OJK4", "SBK4", "SAKK4", "SANK4", "SuK4", "LKK4", "RNK4", "VBK4",
            "TTK4", "MNK4", "MEK4", "CHK4", "GKK4", "ALK4", "AKK4", "MGK4", "NMK4", "SNK4",
            "SOK4", "RTK4", "MTK4", "PHK4", "PIK4", "ONK4", "YDK4", "X5K4", "VKK4", "TBK4",
            "SSK4", "PSK4", "SZK4", "RUK4", "WUK4", "SFK4", "S1K4", "IBK4", "ETK4", "BTK4",
            "EHK4", "GNK4", "LDK4", "LTK4", "PDK4", "PTK4",

            // ИЮНЬ 2024 (M4)
            "EuM4", "UCM4", "GBPM4", "JPYM4", "CHFM4", "CADM4", "AUDM4", "NZDM4", "TRYM4",
            "SiM4", "RiM4", "MXM4", "MMM4", "NAM4", "RMM4", "R2M4", "HSM4", "N2M4", "SXM4", "DXM4", "BRM4",
            "GDM4", "SVM4", "NGM4", "CEM4", "ANM4", "ZCM4", "NCM4", "ALUM4", "COPPERM4", "W4M4",
            "CCM4", "KCM4", "OJM4", "SBM4", "SAKM4", "SANM4", "SuM4", "LKM4", "RNM4", "VBM4",
            "TTM4", "MNM4", "MEM4", "CHM4", "GKM4", "ALM4", "AKM4", "MGM4", "NMM4", "SNM4",
            "SOM4", "RTM4", "MTM4", "PHM4", "PIM4", "ONM4", "YDM4", "X5M4", "VKM4", "TBM4",
            "SSM4", "PSM4", "SZM4", "RUM4", "WUM4", "SFM4", "S1M4", "IBM4", "ETM4", "BTM4",
            "EHM4", "GNM4", "LDM4", "LTM4", "PDM4", "PTM4",

            // ИЮЛЬ 2024 (N4)
            "EuN4", "UCN4", "GBPN4", "JPYN4", "CHFN4", "CADN4", "AUDN4", "NZDN4", "TRYN4",
            "SiN4", "RiN4", "MXN4", "MMN4", "NAN4", "RMN4", "R2N4", "HSN4", "N2N4", "SXN4", "DXN4", "BRN4",
            "GDN4", "SVN4", "NGN4", "CEN4", "ANN4", "ZCN4", "NCN4", "ALUN4", "COPPERN4", "W4N4",
            "CCN4", "KCN4", "OJN4", "SBN4", "SAKN4", "SANN4", "SuN4", "LKN4", "RNN4", "VBN4",
            "TTN4", "MNN4", "MEN4", "CHN4", "GKN4", "ALN4", "AKN4", "MGN4", "NMN4", "SNN4",
            "SON4", "RTN4", "MTN4", "PHN4", "PIN4", "ONN4", "YDN4", "X5N4", "VKN4", "TBN4",
            "SSN4", "PSN4", "SZN4", "RUN4", "WUN4", "SFN4", "S1N4", "IBN4", "ETN4", "BTN4",
            "EHN4", "GNN4", "LDN4", "LTN4", "PDN4", "PTN4",

            // АВГУСТ 2024 (Q4)
            "EuQ4", "UCQ4", "GBPQ4", "JPYQ4", "CHFQ4", "CADQ4", "AUDQ4", "NZDQ4", "TRYQ4",
            "SiQ4", "RiQ4", "MXQ4", "MMQ4", "NAQ4", "RMQ4", "R2Q4", "HSQ4", "N2Q4", "SXQ4", "DXQ4", "BRQ4",
            "GDQ4", "SVQ4", "NGQ4", "CEQ4", "ANQ4", "ZCQ4", "NCQ4", "ALUQ4", "COPPERQ4", "W4Q4",
            "CCQ4", "KCQ4", "OJQ4", "SBQ4", "SAKQ4", "SANQ4", "SuQ4", "LKQ4", "RNQ4", "VBQ4",
            "TTQ4", "MNQ4", "MEQ4", "CHQ4", "GKQ4", "ALQ4", "AKQ4", "MGQ4", "NMQ4", "SNQ4",
            "SOQ4", "RTQ4", "MTQ4", "PHQ4", "PIQ4", "ONQ4", "YDQ4", "X5Q4", "VKQ4", "TBQ4",
            "SSQ4", "PSQ4", "SZQ4", "RUQ4", "WUQ4", "SFQ4", "S1Q4", "IBQ4", "ETQ4", "BTQ4",
            "EHQ4", "GNQ4", "LDQ4", "LTQ4", "PDQ4", "PTQ4",

            // СЕНТЯБРЬ 2024 (U4)
            "EuU4", "UCU4", "GBPU4", "JPYU4", "CHFU4", "CADU4", "AUDU4", "NZDU4", "TRYU4",
            "SiU4", "RiU4", "MXU4", "MMU4", "NAU4", "RMU4", "R2U4", "HSU4", "N2U4", "SXU4", "DXU4", "BRU4",
            "GDU4", "SVU4", "NGU4", "CEU4", "ANU4", "ZCU4", "NCU4", "ALUU4", "COPPERU4", "W4U4",
            "CCU4", "KCU4", "OJU4", "SBU4", "SAKU4", "SANU4", "SuU4", "LKU4", "RNU4", "VBU4",
            "TTU4", "MNU4", "MEU4", "CHU4", "GKU4", "ALU4", "AKU4", "MGU4", "NMU4", "SNU4",
            "SOU4", "RTU4", "MTU4", "PHU4", "PIU4", "ONU4", "YDU4", "X5U4", "VKU4", "TBU4",
            "SSU4", "PSU4", "SZU4", "RUU4", "WUU4", "SFU4", "S1U4", "IBU4", "ETU4", "BTU4",
            "EHU4", "GNU4", "LDU4", "LTU4", "PDU4", "PTU4",

            // ОКТЯБРЬ 2024 (V4)
            "EuV4", "UCV4", "GBPV4", "JPYV4", "CHFV4", "CADV4", "AUDV4", "NZDV4", "TRYV4",
            "SiV4", "RiV4", "MXV4", "MMV4", "NAV4", "RMV4", "R2V4", "HSV4", "N2V4", "SXV4", "DXV4", "BRV4",
            "GDV4", "SVV4", "NGV4", "CEV4", "ANV4", "ZCV4", "NCV4", "ALUV4", "COPPERV4", "W4V4",
            "CCV4", "KCV4", "OJV4", "SBV4", "SAKV4", "SANV4", "SuV4", "LKV4", "RNV4", "VBV4",
            "TTV4", "MNV4", "MEV4", "CHV4", "GKV4", "ALV4", "AKV4", "MGV4", "NMV4", "SNV4",
            "SOV4", "RTV4", "MTV4", "PHV4", "PIV4", "ONV4", "YDV4", "X5V4", "VKV4", "TBV4",
            "SSV4", "PSV4", "SZV4", "RUV4", "WUV4", "SFV4", "S1V4", "IBV4", "ETV4", "BTV4",
            "EHV4", "GNV4", "LDV4", "LTV4", "PDV4", "PTV4",

            // НОЯБРЬ 2024 (X4)
            "EuX4", "UCX4", "GBPX4", "JPYX4", "CHFX4", "CADX4", "AUDX4", "NZDX4", "TRYX4",
            "SiX4", "RiX4", "MXX4", "MMX4", "NAX4", "RMX4", "R2X4", "HSX4", "N2X4", "SXX4", "DXX4", "BRX4",
            "GDX4", "SVX4", "NGX4", "CEX4", "ANX4", "ZCX4", "NCX4", "ALUX4", "COPPERX4", "W4X4",
            "CCX4", "KCX4", "OJX4", "SBX4", "SAKX4", "SANX4", "SuX4", "LKX4", "RNX4", "VBX4",
            "TTX4", "MNX4", "MEX4", "CHX4", "GKX4", "ALX4", "AKX4", "MGX4", "NMX4", "SNX4",
            "SOX4", "RTX4", "MTX4", "PHX4", "PIX4", "ONX4", "YDX4", "X5X4", "VKX4", "TBX4",
            "SSX4", "PSX4", "SZX4", "RUX4", "WUX4", "SFX4", "S1X4", "IBX4", "ETX4", "BTX4",
            "EHX4", "GNX4", "LDX4", "LTX4", "PDX4", "PTX4",

            // ДЕКАБРЬ 2024 (Z4)
            "EuZ4", "UCZ4", "GBPZ4", "JPYZ4", "CHFZ4", "CADZ4", "AUDZ4", "NZDZ4", "TRYZ4",
            "SiZ4", "RiZ4", "MXZ4", "MMZ4", "NAZ4", "RMZ4", "R2Z4", "HSZ4", "N2Z4", "SXZ4", "DXZ4", "BRZ4",
            "GDZ4", "SVZ4", "NGZ4", "CEZ4", "ANZ4", "ZCZ4", "NCZ4", "ALUZ4", "COPPERZ4", "W4Z4",
            "CCZ4", "KCZ4", "OJZ4", "SBZ4", "SAKZ4", "SANZ4", "SuZ4", "LKZ4", "RNZ4", "VBZ4",
            "TTZ4", "MNZ4", "MEZ4", "CHZ4", "GKZ4", "ALZ4", "AKZ4", "MGZ4", "NMZ4", "SNZ4",
            "SOZ4", "RTZ4", "MTZ4", "PHZ4", "PIZ4", "ONZ4", "YDZ4", "X5Z4", "VKZ4", "TBZ4",
            "SSZ4", "PSZ4", "SZZ4", "RUZ4", "WUZ4", "SFZ4", "S1Z4", "IBZ4", "ETZ4", "BTZ4",
            "EHZ4", "GNZ4", "LDZ4", "LTZ4", "PDZ4", "PTZ4",

            // ЯНВАРЬ 2025 (F5)
            "EuF5", "UCF5", "GBPF5", "JPYF5", "CHFF5", "CADF5", "AUDF5", "NZDF5", "TRYF5",
            "SiF5", "RiF5", "MXF5", "MMF5", "NAF5", "RMF5", "R2F5", "HSF5", "N2F5", "SXF5", "DXF5", "BRF5",
            "GDF5", "SVF5", "NGF5", "CEF5", "ANF5", "ZCF5", "NCF5", "ALUF5", "COPPERF5", "W4F5",
            "CCF5", "KCF5", "OJF5", "SBF5", "SAKF5", "SANF5", "SuF5", "LKF5", "RNF5", "VBF5",
            "TTF5", "MNF5", "MEF5", "CHF5", "GKF5", "ALF5", "AKF5", "MGF5", "NMF5", "SNF5",
            "SOF5", "RTF5", "MTF5", "PHF5", "PIF5", "ONF5", "YDF5", "X5F5", "VKF5", "TBF5",
            "SSF5", "PSF5", "SZF5", "RUF5", "WUF5", "SFF5", "S1F5", "IBF5", "ETF5", "BTF5",
            "EHF5", "GNF5", "LDF5", "LTF5", "PDF5", "PTF5",

            // ФЕВРАЛЬ 2025 (G5)
            "EuG5", "UCG5", "GBPG5", "JPYG5", "CHFG5", "CADG5", "AUDG5", "NZDG5", "TRYG5",
            "SiG5", "RiG5", "MXG5", "MMG5", "NAG5", "RMG5", "R2G5", "HSG5", "N2G5", "SXG5", "DXG5", "BRG5",
            "GDG5", "SVG5", "NGG5", "CEG5", "ANG5", "ZCG5", "NCG5", "ALUG5", "COPPERG5", "W4G5",
            "CCG5", "KCG5", "OJG5", "SBG5", "SAKG5", "SANG5", "SuG5", "LKG5", "RNG5", "VBG5",
            "TTG5", "MNG5", "MEG5", "CHG5", "GKG5", "ALG5", "AKG5", "MGG5", "NMG5", "SNG5",
            "SOG5", "RTG5", "MTG5", "PHG5", "PIG5", "ONG5", "YDG5", "X5G5", "VKG5", "TBG5",
            "SSG5", "PSG5", "SZG5", "RUG5", "WUG5", "SFG5", "S1G5", "IBG5", "ETG5", "BTG5",
            "EHG5", "GNG5", "LDG5", "LTG5", "PDG5", "PTG5",

            // МАРТ 2025 (H5)
            "EuH5", "UCH5", "GBPH5", "JPYH5", "CHFH5", "CADH5", "AUDH5", "NZDH5", "TRYH5",
            "SiH5", "RiH5", "MXH5", "MMH5", "NAH5", "RMH5", "R2H5", "HSH5", "N2H5", "SXH5", "DXH5", "BRH5",
            "GDH5", "SVH5", "NGH5", "CEH5", "ANH5", "ZCH5", "NCH5", "ALUH5", "COPPERH5", "W4H5",
            "CCH5", "KCH5", "OJH5", "SBH5", "SAKH5", "SANH5", "SuH5", "LKH5", "RNH5", "VBH5",
            "TTH5", "MNH5", "MEH5", "CHH5", "GKH5", "ALH5", "AKH5", "MGH5", "NMH5", "SNH5",
            "SOH5", "RTH5", "MTH5", "PHH5", "PIH5", "ONH5", "YDH5", "X5H5", "VKH5", "TBH5",
            "SSH5", "PSH5", "SZH5", "RUH5", "WUH5", "SFH5", "S1H5", "IBH5", "ETH5", "BTH5",
            "EHH5", "GNH5", "LDH5", "LTH5", "PDH5", "PTH5",

            // АПРЕЛЬ 2025 (J5)
            "EuJ5", "UCJ5", "GBPJ5", "JPYJ5", "CHFJ5", "CADJ5", "AUDJ5", "NZDJ5", "TRYJ5",
            "SiJ5", "RiJ5", "MXJ5", "MMJ5", "NAJ5", "RMJ5", "R2J5", "HSJ5", "N2J5", "SXJ5", "DXJ5", "BRJ5",
            "GDJ5", "SVJ5", "NGJ5", "CEJ5", "ANJ5", "ZCJ5", "NCJ5", "ALUJ5", "COPPERJ5", "W4J5",
            "CCJ5", "KCJ5", "OJJ5", "SBJ5", "SAKJ5", "SANJ5", "SuJ5", "LKJ5", "RNJ5", "VBJ5",
            "TTJ5", "MNJ5", "MEJ5", "CHJ5", "GKJ5", "ALJ5", "AKJ5", "MGJ5", "NMJ5", "SNJ5",
            "SOJ5", "RTJ5", "MTJ5", "PHJ5", "PIJ5", "ONJ5", "YDJ5", "X5J5", "VKJ5", "TBJ5",
            "SSJ5", "PSJ5", "SZJ5", "RUJ5", "WUJ5", "SFJ5", "S1J5", "IBJ5", "ETJ5", "BTJ5",
            "EHJ5", "GNJ5", "LDJ5", "LTJ5", "PDJ5", "PTJ5",

            // МАЙ 2025 (K5)
            "EuK5", "UCK5", "GBPK5", "JPYK5", "CHFK5", "CADK5", "AUDK5", "NZDK5", "TRYK5",
            "SiK5", "RiK5", "MXK5", "MMK5", "NAK5", "RMK5", "R2K5", "HSK5", "N2K5", "SXK5", "DXK5", "BRK5",
            "GDK5", "SVK5", "NGK5", "CEK5", "ANK5", "ZCK5", "NCK5", "ALUK5", "COPPERK5", "W4K5",
            "CCK5", "KCK5", "OJK5", "SBK5", "SAKK5", "SANK5", "SuK5", "LKK5", "RNK5", "VBK5",
            "TTK5", "MNK5", "MEK5", "CHK5", "GKK5", "ALK5", "AKK5", "MGK5", "NMK5", "SNK5",
            "SOK5", "RTK5", "MTK5", "PHK5", "PIK5", "ONK5", "YDK5", "X5K5", "VKK5", "TBK5",
            "SSK5", "PSK5", "SZK5", "RUK5", "WUK5", "SFK5", "S1K5", "IBK5", "ETK5", "BTK5",
            "EHK5", "GNK5", "LDK5", "LTK5", "PDK5", "PTK5",

            // ИЮНЬ 2025 (M5)
            "EuM5", "UCM5", "GBPM5", "JPYM5", "CHFM5", "CADM5", "AUDM5", "NZDM5", "TRYM5",
            "SiM5", "RiM5", "MXM5", "MMM5", "NAM5", "RMM5", "R2M5", "HSM5", "N2M5", "SXM5", "DXM5", "BRM5",
            "GDM5", "SVM5", "NGM5", "CEM5", "ANM5", "ZCM5", "NCM5", "ALUM5", "COPPERM5", "W4M5",
            "CCM5", "KCM5", "OJM5", "SBM5", "SAKM5", "SANM5", "SuM5", "LKM5", "RNM5", "VBM5",
            "TTM5", "MNM5", "MEM5", "CHM5", "GKM5", "ALM5", "AKM5", "MGM5", "NMM5", "SNM5",
            "SOM5", "RTM5", "MTM5", "PHM5", "PIM5", "ONM5", "YDM5", "X5M5", "VKM5", "TBM5",
            "SSM5", "PSM5", "SZM5", "RUM5", "WUM5", "SFM5", "S1M5", "IBM5", "ETM5", "BTM5",
            "EHM5", "GNM5", "LDM5", "LTM5", "PDM5", "PTM5",

            // ИЮЛЬ 2025 (N5)
            "EuN5", "UCN5", "GBPN5", "JPYN5", "CHFN5", "CADN5", "AUDN5", "NZDN5", "TRYN5",
            "SiN5", "RiN5", "MXN5", "MMN5", "NAN5", "RMN5", "R2N5", "HSN5", "N2N5", "SXN5", "DXN5", "BRN5",
            "GDN5", "SVN5", "NGN5", "CEN5", "ANN5", "ZCN5", "NCN5", "ALUN5", "COPPERN5", "W4N5",
            "CCN5", "KCN5", "OJN5", "SBN5", "SAKN5", "SANN5", "SuN5", "LKN5", "RNN5", "VBN5",
            "TTN5", "MNN5", "MEN5", "CHN5", "GKN5", "ALN5", "AKN5", "MGN5", "NMN5", "SNN5",
            "SON5", "RTN5", "MTN5", "PHN5", "PIN5", "ONN5", "YDN5", "X5N5", "VKN5", "TBN5",
            "SSN5", "PSN5", "SZN5", "RUN5", "WUN5", "SFN5", "S1N5", "IBN5", "ETN5", "BTN5",
            "EHN5", "GNN5", "LDN5", "LTN5", "PDN5", "PTN5",

            // АВГУСТ 2025 (Q5)
            "EuQ5", "UCQ5", "GBPQ5", "JPYQ5", "CHFQ5", "CADQ5", "AUDQ5", "NZDQ5", "TRYQ5",
            "SiQ5", "RiQ5", "MXQ5", "MMQ5", "NAQ5", "RMQ5", "R2Q5", "HSQ5", "N2Q5", "SXQ5", "DXQ5", "BRQ5",
            "GDQ5", "SVQ5", "NGQ5", "CEQ5", "ANQ5", "ZCQ5", "NCQ5", "ALUQ5", "COPPERQ5", "W4Q5",
            "CCQ5", "KCQ5", "OJQ5", "SBQ5", "SAKQ5", "SANQ5", "SuQ5", "LKQ5", "RNQ5", "VBQ5",
            "TTQ5", "MNQ5", "MEQ5", "CHQ5", "GKQ5", "ALQ5", "AKQ5", "MGQ5", "NMQ5", "SNQ5",
            "SOQ5", "RTQ5", "MTQ5", "PHQ5", "PIQ5", "ONQ5", "YDQ5", "X5Q5", "VKQ5", "TBQ5",
            "SSQ5", "PSQ5", "SZQ5", "RUQ5", "WUQ5", "SFQ5", "S1Q5", "IBQ5", "ETQ5", "BTQ5",
            "EHQ5", "GNQ5", "LDQ5", "LTQ5", "PDQ5", "PTQ5",

            // СЕНТЯБРЬ 2025 (U5)
            "EuU5", "UCU5", "GBPU5", "JPYU5", "CHFU5", "CADU5", "AUDU5", "NZDU5", "TRYU5",
            "SiU5", "RiU5", "MXU5", "MMU5", "NAU5", "RMU5", "R2U5", "HSU5", "N2U5", "SXU5", "DXU5", "BRU5",
            "GDU5", "SVU5", "NGU5", "CEU5", "ANU5", "ZCU5", "NCU5", "ALUU5", "COPPERU5", "W4U5",
            "CCU5", "KCU5", "OJU5", "SBU5", "SAKU5", "SANU5", "SuU5", "LKU5", "RNU5", "VBU5",
            "TTU5", "MNU5", "MEU5", "CHU5", "GKU5", "ALU5", "AKU5", "MGU5", "NMU5", "SNU5",
            "SOU5", "RTU5", "MTU5", "PHU5", "PIU5", "ONU5", "YDU5", "X5U5", "VKU5", "TBU5",
            "SSU5", "PSU5", "SZU5", "RUU5", "WUU5", "SFU5", "S1U5", "IBU5", "ETU5", "BTU5",
            "EHU5", "GNU5", "LDU5", "LTU5", "PDU5", "PTU5",

            // ОКТЯБРЬ 2025 (V5)
            "EuV5", "UCV5", "GBPV5", "JPYV5", "CHFV5", "CADV5", "AUDV5", "NZDV5", "TRYV5",
            "SiV5", "RiV5", "MXV5", "MMV5", "NAV5", "RMV5", "R2V5", "HSV5", "N2V5", "SXV5", "DXV5", "BRV5",
            "GDV5", "SVV5", "NGV5", "CEV5", "ANV5", "ZCV5", "NCV5", "ALUV5", "COPPERV5", "W4V5",
            "CCV5", "KCV5", "OJV5", "SBV5", "SAKV5", "SANV5", "SuV5", "LKV5", "RNV5", "VBV5",
            "TTV5", "MNV5", "MEV5", "CHV5", "GKV5", "ALV5", "AKV5", "MGV5", "NMV5", "SNV5",
            "SOV5", "RTV5", "MTV5", "PHV5", "PIV5", "ONV5", "YDV5", "X5V5", "VKV5", "TBV5",
            "SSV5", "PSV5", "SZV5", "RUV5", "WUV5", "SFV5", "S1V5", "IBV5", "ETV5", "BTV5",
            "EHV5", "GNV5", "LDV5", "LTV5", "PDV5", "PTV5",

            // НОЯБРЬ 2025 (X5)
            "EuX5", "UCX5", "GBPX5", "JPYX5", "CHFX5", "CADX5", "AUDX5", "NZDX5", "TRYX5",
            "SiX5", "RiX5", "MXX5", "MMX5", "NAX5", "RMX5", "R2X5", "HSX5", "N2X5", "SXX5", "DXX5", "BRX5",
            "GDX5", "SVX5", "NGX5", "CEX5", "ANX5", "ZCX5", "NCX5", "ALUX5", "COPPERX5", "W4X5",
            "CCX5", "KCX5", "OJX5", "SBX5", "SAKX5", "SANX5", "SuX5", "LKX5", "RNX5", "VBX5",
            "TTX5", "MNX5", "MEX5", "CHX5", "GKX5", "ALX5", "AKX5", "MGX5", "NMX5", "SNX5",
            "SOX5", "RTX5", "MTX5", "PHX5", "PIX5", "ONX5", "YDX5", "X5X5", "VKX5", "TBX5",
            "SSX5", "PSX5", "SZX5", "RUX5", "WUX5", "SFX5", "S1X5", "IBX5", "ETX5", "BTX5",
            "EHX5", "GNX5", "LDX5", "LTX5", "PDX5", "PTX5",

            // ДЕКАБРЬ 2025 (Z5)
            "EuZ5", "UCZ5", "GBPZ5", "JPYZ5", "CHFZ5", "CADZ5", "AUDZ5", "NZDZ5", "TRYZ5",
            "SiZ5", "RiZ5", "MXZ5", "MMZ5", "NAZ5", "RMZ5", "R2Z5", "HSZ5", "N2Z5", "SXZ5", "DXZ5", "BRZ5",
            "GDZ5", "SVZ5", "NGZ5", "CEZ5", "ANZ5", "ZCZ5", "NCZ5", "ALUZ5", "COPPERZ5", "W4Z5",
            "CCZ5", "KCZ5", "OJZ5", "SBZ5", "SAKZ5", "SANZ5", "SuZ5", "LKZ5", "RNZ5", "VBZ5",
            "TTZ5", "MNZ5", "MEZ5", "CHZ5", "GKZ5", "ALZ5", "AKZ5", "MGZ5", "NMZ5", "SNZ5",
            "SOZ5", "RTZ5", "MTZ5", "PHZ5", "PIZ5", "ONZ5", "YDZ5", "X5Z5", "VKZ5", "TBZ5",
            "SSZ5", "PSZ5", "SZZ5", "RUZ5", "WUZ5", "SFZ5", "S1Z5", "IBZ5", "ETZ5", "BTZ5",
            "EHZ5", "GNZ5", "LDZ5", "LTZ5", "PDZ5", "PTZ5",

            // ЯНВАРЬ 2026 (F6)
            "EuF6", "UCF6", "GBPF6", "JPYF6", "CHFF6", "CADF6", "AUDF6", "NZDF6", "TRYF6",
            "SiF6", "RiF6", "MXF6", "MMF6", "NAF6", "RMF6", "R2F6", "HSF6", "N2F6", "SXF6", "DXF6", "BRF6",
            "GDF6", "SVF6", "NGF6", "CEF6", "ANF6", "ZCF6", "NCF6", "ALUF6", "COPPERF6", "W4F6",
            "CCF6", "KCF6", "OJF6", "SBF6", "SAKF6", "SANF6", "SuF6", "LKF6", "RNF6", "VBF6",
            "TTF6", "MNF6", "MEF6", "CHF6", "GKF6", "ALF6", "AKF6", "MGF6", "NMF6", "SNF6",
            "SOF6", "RTF6", "MTF6", "PHF6", "PIF6", "ONF6", "YDF6", "X5F6", "VKF6", "TBF6",
            "SSF6", "PSF6", "SZF6", "RUF6", "WUF6", "SFF6", "S1F6", "IBF6", "ETF6", "BTF6",
            "EHF6", "GNF6", "LDF6", "LTF6", "PDF6", "PTF6",

            // ФЕВРАЛЬ 2026 (G6)
            "EuG6", "UCG6", "GBPG6", "JPYG6", "CHFG6", "CADG6", "AUDG6", "NZDG6", "TRYG6",
            "SiG6", "RiG6", "MXG6", "MMG6", "NAG6", "RMG6", "R2G6", "HSG6", "N2G6", "SXG6", "DXG6", "BRG6",
            "GDG6", "SVG6", "NGG6", "CEG6", "ANG6", "ZCG6", "NCG6", "ALUG6", "COPPERG6", "W4G6",
            "CCG6", "KCG6", "OJG6", "SBG6", "SAKG6", "SANG6", "SuG6", "LKG6", "RNG6", "VBG6",
            "TTG6", "MNG6", "MEG6", "CHG6", "GKG6", "ALG6", "AKG6", "MGG6", "NMG6", "SNG6",
            "SOG6", "RTG6", "MTG6", "PHG6", "PIG6", "ONG6", "YDG6", "X5G6", "VKG6", "TBG6",
            "SSG6", "PSG6", "SZG6", "RUG6", "WUG6", "SFG6", "S1G6", "IBG6", "ETG6", "BTG6",
            "EHG6", "GNG6", "LDG6", "LTG6", "PDG6", "PTG6",

            // МАРТ 2026 (H6)
            "EuH6", "UCH6", "GBPH6", "JPYH6", "CHFH6", "CADH6", "AUDH6", "NZDH6", "TRYH6",
            "SiH6", "RiH6", "MXH6", "MMH6", "NAH6", "RMH6", "R2H6", "HSH6", "N2H6", "SXH6", "DXH6", "BRH6",
            "GDH6", "SVH6", "NGH6", "CEH6", "ANH6", "ZCH6", "NCH6", "ALUH6", "COPPERH6", "W4H6",
            "CCH6", "KCH6", "OJH6", "SBH6", "SAKH6", "SANH6", "SuH6", "LKH6", "RNH6", "VBH6",
            "TTH6", "MNH6", "MEH6", "CHH6", "GKH6", "ALH6", "AKH6", "MGH6", "NMH6", "SNH6",
            "SOH6", "RTH6", "MTH6", "PHH6", "PIH6", "ONH6", "YDH6", "X5H6", "VKH6", "TBH6",
            "SSH6", "PSH6", "SZH6", "RUH6", "WUH6", "SFH6", "S1H6", "IBH6", "ETH6", "BTH6",
            "EHH6", "GNH6", "LDH6", "LTH6", "PDH6", "PTH6",

            // АПРЕЛЬ 2026 (J6)
            "EuJ6", "UCJ6", "GBPJ6", "JPYJ6", "CHFJ6", "CADJ6", "AUDJ6", "NZDJ6", "TRYJ6",
            "SiJ6", "RiJ6", "MXJ6", "MMJ6", "NAJ6", "RMJ6", "R2J6", "HSJ6", "N2J6", "SXJ6", "DXJ6", "BRJ6",
            "GDJ6", "SVJ6", "NGJ6", "CEJ6", "ANJ6", "ZCJ6", "NCJ6", "ALUJ6", "COPPERJ6", "W4J6",
            "CCJ6", "KCJ6", "OJJ6", "SBJ6", "SAKJ6", "SANJ6", "SuJ6", "LKJ6", "RNJ6", "VBJ6",
            "TTJ6", "MNJ6", "MEJ6", "CHJ6", "GKJ6", "ALJ6", "AKJ6", "MGJ6", "NMJ6", "SNJ6",
            "SOJ6", "RTJ6", "MTJ6", "PHJ6", "PIJ6", "ONJ6", "YDJ6", "X5J6", "VKJ6", "TBJ6",
            "SSJ6", "PSJ6", "SZJ6", "RUJ6", "WUJ6", "SFJ6", "S1J6", "IBJ6", "ETJ6", "BTJ6",
            "EHJ6", "GNJ6", "LDJ6", "LTJ6", "PDJ6", "PTJ6"
    };
    // ==================== СПИСОК ВАЛЮТНЫХ ПАР MOEX (100 штук, без USD/EUR прямых) ====================
    private final String[] moexForex = {
            // ТОП-50 самых ликвидных
            "CNYRUB_TOM", "CNYRUB_TOD", "CNYRUB_SPT", "HKDRUB_TOM", "HKDRUB_TOD",
            "KZTRUB_TOM", "KZTRUB_TOD", "BYNRUB_TOM", "BYNRUB_TOD", "AMDRUB_TOM",
            "AMDRUB_TOD", "AZNRUB_TOM", "AZNRUB_TOD", "AEDRUB_TOM", "AEDRUB_TOD",
            "TRYRUB_TOM", "TRYRUB_TOD", "UZSRUB_TOM", "UZSRUB_TOD", "TJSRUB_TOM",
            "TJSRUB_TOD", "KGSRUB_TOM", "KGSRUB_TOD", "GBPRUB_TOM", "GBPRUB_TOD",
            "CHFRUB_TOM", "CHFRUB_TOD", "JPYRUB_TOM", "JPYRUB_TOD", "GLDRUB_TOM",
            "GLDRUB_TOD", "CNYRUB_TOM1M", "CNYRUB_TOM1W", "CNYRUB_TOM3M", "KZTRUB_TOM1W",
            "BYNRUB_TOM1W", "CNYRUB_TOM6M", "USDCNY_TOM", "USDCNY_TOD", "USDKZT_TOM",
            "USDKZT_TOD", "EURCNY_TOM", "GBPUSD_TOM", "GBPUSD_TOD", "EURGBP_TOM",
            "USDTRY_TOM", "USDINR_TOM", "XAUUSD_TOM", "XAGUSD_TOM", "GLDRUB_TOM1M",
            // Дополнительные 50
            "AEDRUB_SPT", "AMDRUB_SPT", "AZNRUB_SPT", "BYNRUB_SPT", "CHFRUB_SPT",
            "GBPRUB_SPT", "HKDRUB_SPT", "JPYRUB_SPT", "KGSRUB_SPT", "KZTRUB_SPT",
            "TJSRUB_SPT", "TRYRUB_SPT", "UZSRUB_SPT", "CNYRUB_TOM2W", "CNYRUB_TOM2M",
            "CNYRUB_TOM9M", "CNYRUB_TOM1Y", "KZTRUB_TOM1M", "KZTRUB_TOM3M", "BYNRUB_TOM1M",
            "GLDRUB_TOM1W", "GLDRUB_TOM3M", "SLVRUB_TOM", "SLVRUB_TOD", "PLDRUB_TOM",
            "PLDRUB_TOD", "USDAMD_TOM", "USDAZN_TOM", "USDBYN_TOM", "USDKGS_TOM",
            "USDTJS_TOM", "USDUZS_TOM", "USDAED_TOM", "USDTRY_TOD", "EURCNY_TOD",
            "EURKZT_TOM", "EURBYN_TOM", "EURTRY_TOM", "GBPCNY_TOM", "CHFCNY_TOM",
            "JPYCNY_TOM", "CNYINR_TOM", "USDCNY_TOM1W", "USDCNY_TOM1M", "EURUSD_TOM1W",
            "XAUCNY_TOM", "XAURUB_TOM", "CNYRUB_FWD", "KZTRUB_FWD", "BYNRUB_FWD"
    };

    private RestTemplate restTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    private final Map<String, Progress> progressMap = new ConcurrentHashMap<>();
    private final AtomicBoolean isRunning = new AtomicBoolean(true);
    private final AtomicInteger totalSymbolsProcessed = new AtomicInteger(0);
    private final AtomicInteger totalCandlesCollected = new AtomicInteger(0);
    private final AtomicInteger totalRequests = new AtomicInteger(0);
    private final AtomicInteger failedRequests = new AtomicInteger(0);

    private ScheduledExecutorService progressSaver;

    @Value("${historical.collector.enabled:true}")
    private boolean collectorEnabled;

    @PostConstruct
    public void init() {
        if (!collectorEnabled) {
            log.info("⏭️ HistoricalDataCollector disabled");
            return;
        }

        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(MOEX_TIMEOUT_MS);
        factory.setReadTimeout(MOEX_TIMEOUT_MS);
        restTemplate = new RestTemplate(factory);

        log.info("🚀 ========== HISTORICAL DATA COLLECTOR STARTED ==========");
        log.info("📅 Period: {} to {}", START_DATE.format(DateTimeFormatter.ISO_LOCAL_DATE), END_DATE.format(DateTimeFormatter.ISO_LOCAL_DATE));
        log.info("📊 Instruments: {} stocks, {} futures, {} forex", moexStocks.length, moexFutures.length, moexForex.length);
        log.info("⏱️ Delay: {}ms between requests, {}ms between symbols", DELAY_BETWEEN_REQUESTS_MS, DELAY_BETWEEN_SYMBOLS_MS);
        log.info("📦 Each day requested separately, max 525 candles per day");

        createDirectories();
        loadProgress();
        startProgressSaver();

        new Thread(this::collectAllHistoricalData).start();
    }

    private void createDirectories() {
        try {
            Files.createDirectories(Paths.get(BASE_DIR));
            Files.createDirectories(Paths.get(MOEX_STOCKS_DIR));
            Files.createDirectories(Paths.get(MOEX_FUTURES_DIR));
            Files.createDirectories(Paths.get(MOEX_FOREX_DIR));
            log.info("📁 Directories created: {}", BASE_DIR);
        } catch (IOException e) {
            log.error("Failed to create directories: {}", e.getMessage());
        }
    }

    private void loadProgress() {
        File progressFile = new File(PROGRESS_FILE);
        if (progressFile.exists()) {
            try {
                Progress[] progresses = objectMapper.readValue(progressFile, Progress[].class);
                for (Progress p : progresses) {
                    progressMap.put(p.getSymbol(), p);
                }
                log.info("✅ Loaded progress for {} symbols", progressMap.size());
            } catch (IOException e) {
                log.warn("Could not load progress file, starting fresh: {}", e.getMessage());
            }
        }
    }

    private void saveProgress() {
        try {
            File tempFile = new File(PROGRESS_FILE + ".tmp");
            objectMapper.writerWithDefaultPrettyPrinter().writeValue(tempFile, progressMap.values());
            File destFile = new File(PROGRESS_FILE);
            if (destFile.exists()) {
                destFile.delete();
            }
            tempFile.renameTo(destFile);
            log.debug("💾 Progress saved ({} symbols)", progressMap.size());
        } catch (IOException e) {
            log.error("Failed to save progress: {}", e.getMessage());
        }
    }

    private void startProgressSaver() {
        progressSaver = Executors.newSingleThreadScheduledExecutor();
        progressSaver.scheduleAtFixedRate(this::saveProgress, 30, 30, TimeUnit.SECONDS);
    }

    private void collectAllHistoricalData() {
        long startTime = System.currentTimeMillis();

        log.info("📥 STEP 1: Collecting MOEX stocks ({} symbols)", moexStocks.length);
        collectSymbols(moexStocks, "STOCK", MOEX_STOCKS_DIR, false);

        log.info("📥 STEP 2: Collecting MOEX futures ({} symbols)", moexFutures.length);
        collectSymbols(moexFutures, "FUTURE", MOEX_FUTURES_DIR, true);

        log.info("📥 STEP 3: Collecting MOEX forex ({} symbols)", moexForex.length);
        collectSymbols(moexForex, "FOREX", MOEX_FOREX_DIR, false);

        long duration = System.currentTimeMillis() - startTime;
        log.info("✅ ========== COLLECTION COMPLETED ==========");
        log.info("   📊 Symbols processed: {}", totalSymbolsProcessed.get());
        log.info("   🕯️ Total candles collected: {}", String.format("%,d", totalCandlesCollected.get()));
        log.info("   📡 Total API requests: {}", String.format("%,d", totalRequests.get()));
        log.info("   ❌ Failed requests: {}", failedRequests.get());
        log.info("   ⏱️ Duration: {} minutes", duration / 60000);

        saveProgress();
    }

    private void collectSymbols(String[] symbols, String type, String dir, boolean isFutures) {
        for (int i = 0; i < symbols.length; i++) {
            if (!isRunning.get()) {
                log.warn("⏸️ Collection interrupted");
                return;
            }

            String symbol = symbols[i];
            try {
                collectSingleSymbol(symbol, type, dir, isFutures);
                totalSymbolsProcessed.incrementAndGet();
            } catch (Exception e) {
                log.error("❌ Failed to collect {}: {}", symbol, e.getMessage());
            }

            if (i < symbols.length - 1) {
                try {
                    Thread.sleep(DELAY_BETWEEN_SYMBOLS_MS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    /**
     * Сбор данных для одного символа
     * Логика: обход по дням, каждый день запрашивается отдельно
     */
    private void collectSingleSymbol(String symbol, String type, String dir, boolean isFutures) {
        Progress progress = progressMap.getOrDefault(symbol, new Progress(symbol, START_DATE));
        LocalDateTime currentDay = progress.getLastSavedTime();

        // Если уже закончили - пропускаем
        if (currentDay.isAfter(END_DATE) || currentDay.isEqual(END_DATE)) {
            log.info("✅ {}: already completed (last day: {})", symbol, currentDay);
            return;
        }

        log.info("📥 {} [{}]: starting from day {}", symbol, type, currentDay);

        List<Candle> allCandles = new ArrayList<>();
        LocalDateTime dayStart = currentDay;
        int daysProcessed = 0;
        int totalDays = 0;

        // Подсчёт общего количества дней для прогресса
        LocalDateTime temp = START_DATE;
        while (temp.isBefore(END_DATE)) {
            totalDays++;
            temp = temp.plusDays(1);
        }

        while (dayStart.isBefore(END_DATE) && isRunning.get()) {
            daysProcessed++;
            LocalDateTime dayEnd = dayStart.plusDays(1);

            // Прогресс по дням
            if (daysProcessed % 10 == 0) {
                log.info("   {}: processing day {}/{} ({})", symbol, daysProcessed, totalDays, dayStart.toLocalDate());
            }

            // Запрос за один день
            List<Candle> dayCandles = fetchWithRetry(symbol, dayStart, dayEnd, isFutures);

            if (dayCandles != null && !dayCandles.isEmpty()) {
                allCandles.addAll(dayCandles);
                log.debug("   {}: day {} got {} candles", symbol, dayStart.toLocalDate(), dayCandles.size());
            } else {
                log.debug("   {}: day {} no data", symbol, dayStart.toLocalDate());
            }

            // Обновляем прогресс после каждого дня
            progress.setLastSavedTime(dayEnd);
            progress.setTotalCandles(allCandles.size());
            progress.setLastUpdate(LocalDateTime.now());
            progressMap.put(symbol, progress);

            // Сохраняем прогресс в файл каждые 10 дней
            if (daysProcessed % 10 == 0) {
                saveProgress();
            }

            dayStart = dayEnd;

            // Задержка между запросами
            if (dayStart.isBefore(END_DATE)) {
                try {
                    Thread.sleep(DELAY_BETWEEN_REQUESTS_MS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }

        if (!allCandles.isEmpty()) {
            // Сохраняем все свечи в файл
            saveCandlesToFile(symbol, type, dir, allCandles);

            totalCandlesCollected.addAndGet(allCandles.size());
            totalRequests.addAndGet(daysProcessed);

            log.info("   ✅ {}: saved {} candles ({} days), from {} to {}",
                    symbol, allCandles.size(), daysProcessed,
                    START_DATE.toLocalDate(), END_DATE.toLocalDate());
        } else {
            log.warn("   ⚠️ {}: NO DATA collected for any day", symbol);
        }
    }

    private List<Candle> fetchWithRetry(String symbol, LocalDateTime from, LocalDateTime to, boolean isFutures) {
        for (int attempt = 1; attempt <= MAX_RETRIES; attempt++) {
            try {
                return fetchMoexCandles(symbol, from, to, isFutures);
            } catch (Exception e) {
                log.warn("   {}: attempt {}/{} failed for day {}: {}",
                        symbol, attempt, MAX_RETRIES, from.toLocalDate(), e.getMessage());
                if (attempt < MAX_RETRIES) {
                    try {
                        Thread.sleep(2000 * attempt);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
        }
        failedRequests.incrementAndGet();
        return Collections.emptyList();
    }

    private void saveCandlesToFile(String symbol, String type, String dir, List<Candle> candles) {
        try {
            String filename = String.format("%s/%s_%s_%s.json", dir, symbol, type, LocalDate.now());
            File file = new File(filename);

            // Сортируем по времени
            candles.sort(Comparator.comparing(Candle::getBeginTime));

            // Находим min/max даты
            LocalDateTime minTime = candles.get(0).getBeginTime();
            LocalDateTime maxTime = candles.get(candles.size() - 1).getEndTime();

            // Создаём JSON
            ObjectNode root = objectMapper.createObjectNode();
            root.put("symbol", symbol);
            root.put("type", type);
            root.put("date", LocalDate.now().toString());
            root.put("from_date", minTime.format(DateTimeFormatter.ISO_LOCAL_DATE));
            root.put("till_date", maxTime.format(DateTimeFormatter.ISO_LOCAL_DATE));
            root.put("candles_count", candles.size());

            ArrayNode candlesArray = objectMapper.createArrayNode();
            for (Candle c : candles) {
                ArrayNode candle = objectMapper.createArrayNode();
                candle.add(c.getOpen());
                candle.add(c.getClose());
                candle.add(c.getHigh());
                candle.add(c.getLow());
                candle.add(0);
                candle.add(c.getVolume());
                candle.add(c.getBeginTime().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
                candle.add(c.getEndTime().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
                candlesArray.add(candle);
            }
            root.set("candles", candlesArray);

            ArrayNode columns = objectMapper.createArrayNode();
            columns.add("open");
            columns.add("close");
            columns.add("high");
            columns.add("low");
            columns.add("value");
            columns.add("volume");
            columns.add("begin");
            columns.add("end");
            root.set("columns", columns);

            // Атомарная запись
            File tempFile = new File(filename + ".tmp");
            objectMapper.writerWithDefaultPrettyPrinter().writeValue(tempFile, root);

            if (file.exists()) {
                file.delete();
            }
            tempFile.renameTo(file);

            log.info("   💾 {}: saved to {}", symbol, filename);

        } catch (Exception e) {
            log.error("Failed to save candles for {}: {}", symbol, e.getMessage());
        }
    }

    /**
     * Определяет тип инструмента и формирует правильный URL для запроса
     */
    private List<Candle> fetchMoexCandles(String symbol, LocalDateTime from, LocalDateTime to, boolean isFutures) {
        List<Candle> candles = new ArrayList<>();
        try {
            String fromDate = from.format(DateTimeFormatter.ISO_LOCAL_DATE);
            String toDate = to.format(DateTimeFormatter.ISO_LOCAL_DATE);

            String url;
            if (isFutures) {
                // Фьючерсы
                url = String.format(
                        "https://iss.moex.com/iss/engines/futures/markets/forts/securities/%s/candles.json?from=%s&till=%s&interval=1",
                        symbol, fromDate, toDate
                );
            } else {
                // Определяем: акция или валюта
                if (isForexSymbol(symbol)) {
                    // Валютная пара
                    url = String.format(
                            "https://iss.moex.com/iss/engines/currency/markets/selt/securities/%s/candles.json?from=%s&till=%s&interval=1",
                            symbol, fromDate, toDate
                    );
                } else {
                    // Акция
                    url = String.format(
                            "https://iss.moex.com/iss/engines/stock/markets/shares/boards/TQBR/securities/%s/candles.json?from=%s&till=%s&interval=1",
                            symbol, fromDate, toDate
                    );
                }
            }

            ResponseEntity<String> response = restTemplate.getForEntity(url, String.class);

            if (response.getStatusCode().is2xxSuccessful() && response.getBody() != null) {
                JsonNode root = objectMapper.readTree(response.getBody());

                JsonNode dataNode = null;
                if (root.has("candles") && root.get("candles").has("data")) {
                    dataNode = root.path("candles").path("data");
                } else if (root.has("candles") && root.get("candles").isArray()) {
                    dataNode = root.get("candles");
                } else if (root.has("data")) {
                    dataNode = root.get("data");
                }

                if (dataNode != null && dataNode.isArray()) {
                    for (JsonNode candleNode : dataNode) {
                        if (candleNode.size() >= 8) {
                            Candle candle = new Candle();
                            candle.setOpen(BigDecimal.valueOf(candleNode.get(0).asDouble()));
                            candle.setClose(BigDecimal.valueOf(candleNode.get(1).asDouble()));
                            candle.setHigh(BigDecimal.valueOf(candleNode.get(2).asDouble()));
                            candle.setLow(BigDecimal.valueOf(candleNode.get(3).asDouble()));
                            candle.setVolume(candleNode.get(5).asLong());

                            String beginStr = candleNode.get(6).asText();
                            String endStr = candleNode.get(7).asText();
                            DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
                            candle.setBeginTime(LocalDateTime.parse(beginStr, formatter));
                            candle.setEndTime(LocalDateTime.parse(endStr, formatter));

                            candles.add(candle);
                        }
                    }
                }
            }
        } catch (Exception e) {
            log.error("   {}: MOEX fetch error for day {}: {}", symbol, from.toLocalDate(), e.getMessage());
        }
        return candles;
    }

    /**
     * Определяет, является ли символ валютной парой
     */
    private boolean isForexSymbol(String symbol) {
        // Признаки валютной пары
        return symbol.contains("RUB") || symbol.contains("CNY") || symbol.contains("USD") ||
                symbol.contains("EUR") || symbol.contains("KZT") || symbol.contains("GBP") ||
                symbol.contains("CHF") || symbol.contains("JPY") || symbol.contains("TRY") ||
                symbol.contains("AED") || symbol.contains("KGS") || symbol.contains("UZS") ||
                symbol.contains("TJS") || symbol.contains("AMD") || symbol.contains("AZN") ||
                symbol.contains("BYN") || symbol.contains("HKD") || symbol.contains("XAU") ||
                symbol.contains("XAG") || symbol.contains("PLD") || symbol.contains("PLT") ||
                symbol.contains("SLV") || symbol.contains("INR") || symbol.contains("FWD");
    }

    @PreDestroy
    public void shutdown() {
        log.info("🛑 Shutting down HistoricalDataCollector...");
        log.info("   📊 Total symbols processed: {}", totalSymbolsProcessed.get());
        log.info("   🕯️ Total candles collected: {}", String.format("%,d", totalCandlesCollected.get()));
        log.info("   📡 Total API requests: {}", String.format("%,d", totalRequests.get()));
        log.info("   ❌ Failed requests: {}", failedRequests.get());
        isRunning.set(false);
        saveProgress();
        if (progressSaver != null) {
            progressSaver.shutdown();
            try {
                progressSaver.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                progressSaver.shutdownNow();
            }
        }
    }

    // ==================== ВНУТРЕННИЕ КЛАССЫ ====================

    private static class Candle {
        private BigDecimal open;
        private BigDecimal close;
        private BigDecimal high;
        private BigDecimal low;
        private long volume;
        private LocalDateTime beginTime;
        private LocalDateTime endTime;

        public BigDecimal getOpen() { return open; }
        public void setOpen(BigDecimal open) { this.open = open; }
        public BigDecimal getClose() { return close; }
        public void setClose(BigDecimal close) { this.close = close; }
        public BigDecimal getHigh() { return high; }
        public void setHigh(BigDecimal high) { this.high = high; }
        public BigDecimal getLow() { return low; }
        public void setLow(BigDecimal low) { this.low = low; }
        public long getVolume() { return volume; }
        public void setVolume(long volume) { this.volume = volume; }
        public LocalDateTime getBeginTime() { return beginTime; }
        public void setBeginTime(LocalDateTime beginTime) { this.beginTime = beginTime; }
        public LocalDateTime getEndTime() { return endTime; }
        public void setEndTime(LocalDateTime endTime) { this.endTime = endTime; }
    }

    private static class Progress {
        private String symbol;
        private LocalDateTime startDate;
        private LocalDateTime lastSavedTime;
        private int totalCandles;
        private int requestCount;
        private LocalDateTime lastUpdate;

        public Progress() {}

        public Progress(String symbol, LocalDateTime startDate) {
            this.symbol = symbol;
            this.startDate = startDate;
            this.lastSavedTime = startDate;
            this.totalCandles = 0;
            this.requestCount = 0;
            this.lastUpdate = LocalDateTime.now();
        }

        public String getSymbol() { return symbol; }
        public void setSymbol(String symbol) { this.symbol = symbol; }
        public LocalDateTime getStartDate() { return startDate; }
        public void setStartDate(LocalDateTime startDate) { this.startDate = startDate; }
        public LocalDateTime getLastSavedTime() { return lastSavedTime; }
        public void setLastSavedTime(LocalDateTime lastSavedTime) { this.lastSavedTime = lastSavedTime; }
        public int getTotalCandles() { return totalCandles; }
        public void setTotalCandles(int totalCandles) { this.totalCandles = totalCandles; }
        public int getRequestCount() { return requestCount; }
        public void setRequestCount(int requestCount) { this.requestCount = requestCount; }
        public LocalDateTime getLastUpdate() { return lastUpdate; }
        public void setLastUpdate(LocalDateTime lastUpdate) { this.lastUpdate = lastUpdate; }
    }
}