CREATE TABLE IF NOT EXISTS cdm.dm_courier_ledger (
    id                   serial        NOT NULL,
    courier_id           varchar       NOT NULL,
    courier_name         varchar       NOT NULL,
    settlement_year      integer       NOT NULL,
    settlement_month     integer       NOT NULL,
    orders_count         integer       NOT NULL DEFAULT 0
        CONSTRAINT dm_courier_ledger_orders_count_check CHECK (orders_count >= 0),
    orders_total_sum     numeric(14,2) NOT NULL DEFAULT 0
        CONSTRAINT dm_courier_ledger_orders_total_sum_check CHECK (orders_total_sum >= 0),
    rate_avg             numeric(14,2) NOT NULL DEFAULT 0
        CONSTRAINT dm_courier_ledger_rate_avg_check CHECK (rate_avg >= 0),
    order_processing_fee numeric(14,2) NOT NULL DEFAULT 0
        CONSTRAINT dm_courier_ledger_order_processing_fee_check CHECK (order_processing_fee >= 0),
    courier_reward_sum   numeric(14,2) NOT NULL DEFAULT 0
        CONSTRAINT dm_courier_ledger_courier_reward_sum_check CHECK (courier_reward_sum >= 0),
    CONSTRAINT dm_courier_ledger_pkey PRIMARY KEY (id),
    CONSTRAINT dm_courier_ledger_uq UNIQUE (courier_id, settlement_year, settlement_month),
    CONSTRAINT dm_courier_ledger_year_check
        CHECK (settlement_year >= 2022 AND settlement_year < 2500),
    CONSTRAINT dm_courier_ledger_month_check
        CHECK (settlement_month >= 1 AND settlement_month <= 12)
);

-- DDS

-- Новая таблица измерения курьеров (SCD 2)
CREATE TABLE IF NOT EXISTS dds.dm_couriers (
    id           serial    NOT NULL,
    courier_id   varchar   NOT NULL,
    courier_name varchar   NOT NULL,
    active_from  timestamp NOT NULL,
    active_to    timestamp NOT NULL,
    CONSTRAINT dm_couriers_pkey PRIMARY KEY (id),
    CONSTRAINT dm_couriers_courier_id_active_from_uq UNIQUE (courier_id, active_from)
);

-- Изменение существующей таблицы заказов: ссылка на курьера
ALTER TABLE dds.dm_orders
    ADD COLUMN courier_id integer;

ALTER TABLE dds.dm_orders
    ADD CONSTRAINT dm_orders_courier_id_fkey
    FOREIGN KEY (courier_id) REFERENCES dds.dm_couriers (id);

-- Новая таблица фактов доставок
CREATE TABLE IF NOT EXISTS dds.fct_deliveries (
    id           serial        NOT NULL,
    delivery_id  varchar       NOT NULL,
    order_id     integer       NOT NULL,
    rate         numeric(14,2) NOT NULL DEFAULT 0
        CONSTRAINT fct_deliveries_rate_check CHECK (rate >= 0),
    tip_sum      numeric(14,2) NOT NULL DEFAULT 0
        CONSTRAINT fct_deliveries_tip_sum_check CHECK (tip_sum >= 0),
    order_sum    numeric(14,2) NOT NULL DEFAULT 0
        CONSTRAINT fct_deliveries_order_sum_check CHECK (order_sum >= 0),
    timestamp_id integer       NOT NULL,
    CONSTRAINT fct_deliveries_pkey PRIMARY KEY (id),
    CONSTRAINT fct_deliveries_delivery_id_uq UNIQUE (delivery_id),
    CONSTRAINT fct_deliveries_order_id_fkey
        FOREIGN KEY (order_id) REFERENCES dds.dm_orders (id),
    CONSTRAINT fct_deliveries_timestamp_id_fkey
        FOREIGN KEY (timestamp_id) REFERENCES dds.dm_timestamps (id)
);

-- При необходимости — таблица курсоров DDS (если ещё не создана)
CREATE TABLE IF NOT EXISTS dds.srv_wf_settings (
    id                serial  NOT NULL,
    workflow_key      varchar NOT NULL,
    workflow_settings json    NOT NULL,
    CONSTRAINT srv_wf_settings_pkey PRIMARY KEY (id),
    CONSTRAINT srv_wf_settings_workflow_key_uq UNIQUE (workflow_key)
);


-- STG

CREATE TABLE IF NOT EXISTS stg.deliverysystem_couriers (
    id           serial    NOT NULL,
    object_id    varchar   NOT NULL,
    object_value text      NOT NULL,
    update_ts    timestamp NOT NULL,
    CONSTRAINT deliverysystem_couriers_pkey PRIMARY KEY (id),
    CONSTRAINT deliverysystem_couriers_object_id_uindex UNIQUE (object_id)
);

CREATE TABLE IF NOT EXISTS stg.deliverysystem_deliveries (
    id           serial    NOT NULL,
    object_id    varchar   NOT NULL,
    object_value text      NOT NULL,
    update_ts    timestamp NOT NULL,
    CONSTRAINT deliverysystem_deliveries_pkey PRIMARY KEY (id),
    CONSTRAINT deliverysystem_deliveries_object_id_uindex UNIQUE (object_id)
);