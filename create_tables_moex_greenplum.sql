create schema if not exists moex_raw;
create schema if not exists moex_mart;

create table if not exists moex_raw.securities (
    secid VARCHAR(20) not null,
    boardid VARCHAR(10),
    shortname VARCHAR(100),
    secname VARCHAR(300),
    lotsize INTEGER,
    facevalue NUMERIC(18,4),
    status VARCHAR(20),
    isin VARCHAR(12),
    regnumber VARCHAR(30),
    prevprice NUMERIC(18,4),
    prevdate DATE,
    currencyid VARCHAR(10),
    sectype VARCHAR(20),
    listlevel INTEGER,
    decimals INTEGER,
    issuesize NUMERIC(18,0),
    faceunit VARCHAR(10),
    totalstocks NUMERIC(18,0),
    updatetime TIMESTAMP,
    load_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
) WITH (APPENDONLY=true, ORIENTATION=row, COMPRESSTYPE=zstd, COMPRESSLEVEL=5)
DISTRIBUTED BY (secid);

create table if not exists moex_raw.candles (
    id BIGSERIAL,
    ticker VARCHAR(20),
    trade_date DATE,
    open_price NUMERIC(18,4),
    high_price NUMERIC(18,4),
    low_price NUMERIC(18,4),
    close_price NUMERIC(18,4),
    volume BIGINT,
    load_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
) WITH (APPENDONLY=true, ORIENTATION=column, COMPRESSTYPE=zstd, COMPRESSLEVEL=5)
DISTRIBUTED BY (ticker);

create table if not exists moex_mart.daily_stats (
    ticker VARCHAR(20),
    trade_date DATE,
    close_price NUMERIC(18,4),
    volume BIGINT,
    daily_return_pct NUMERIC(10,2),
    avg_volume_30d NUMERIC(18,2),
    load_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
) WITH (APPENDONLY=true, ORIENTATION=column, COMPRESSTYPE=zstd, COMPRESSLEVEL=5)
DISTRIBUTED BY (ticker);