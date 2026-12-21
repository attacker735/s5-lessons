BEGIN;

-- 1. Убираем старый FK sales.product_id -> products.product_id
ALTER TABLE sales
    DROP CONSTRAINT IF EXISTS sales_products_product_id_fk;

-- 2. Убираем старый PK products(product_id)
ALTER TABLE products
    DROP CONSTRAINT IF EXISTS products_pk;

-- 3. Добавляем суррогатный ключ версии id (serial -> int4 + nextval('products_id_seq'))
ALTER TABLE products
    ADD COLUMN id serial NOT NULL;

ALTER TABLE products
    ADD CONSTRAINT products_pk PRIMARY KEY (id);

-- 4. Поля SCD 2
ALTER TABLE products
    ADD COLUMN valid_from timestamptz NOT NULL DEFAULT now(),
    ADD COLUMN valid_to   timestamptz;

-- 5. Бизнес-ключ товара уникален в рамках версии
ALTER TABLE products
    ADD CONSTRAINT products_product_id_valid_from_uq UNIQUE (product_id, valid_from);

-- 6. Возвращаем FK sales.product_id -> products.id (на версию товара)
ALTER TABLE sales
    ADD CONSTRAINT sales_products_product_id_fk
    FOREIGN KEY (product_id)
    REFERENCES products (id);

COMMIT;