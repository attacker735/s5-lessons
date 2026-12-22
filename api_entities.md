# Сущности API и поля для витрины cdm.dm_courier_ledger

## Поля витрины
- courier_id — идентификатор курьера
- courier_name — имя курьера
- settlement_year — год расчёта
- settlement_month — месяц расчёта
- orders_count — количество доставленных заказов
- orders_total_sum — общая сумма заказов
- rate_avg — средняя оценка курьера
- order_processing_fee — комиссия компании (25% от orders_total_sum)
- courier_reward_sum — сумма к перечислению курьеру

## Таблицы DDS
Существующие:
- dds.dm_orders — заказы; потребуется добавить ссылку на курьера (courier_id)
- dds.dm_timestamps — дата/время (год, месяц, дата доставки)

Новые:
- dds.dm_couriers — измерение курьеров (SCD 2)
- dds.fct_deliveries — факт доставок: rate, tip_sum, order_sum, order_id, timestamp_id

## Сущности и поля API
1. Couriers (курьеры)
   - _id / courier_id
   - name
   - update_ts (техническое)

2. Deliveries (доставки)
   - _id / delivery_id
   - order_id
   - courier_id
   - rate
   - tip_sum
   - order_sum
   - delivery_ts / date
   - update_ts (техническое)