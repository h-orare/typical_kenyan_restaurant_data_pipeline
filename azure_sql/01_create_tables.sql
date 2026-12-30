-- Creates the 7 batch source tables in Azure SQL, database restuarant-ops.
-- Run once in DBeaver with Alt+X. Already run on 2026-12-27.
-- last_updated fills itself when a row is inserted. It is the cursor column for
-- Lakeflow Connect, so any later UPDATE must also set it to SYSUTCDATETIME().

CREATE SCHEMA restaurant;
GO

CREATE TABLE restaurant.branches (
    restaurant_id  VARCHAR(10)   NOT NULL PRIMARY KEY,
    branch_name    NVARCHAR(100) NOT NULL,
    city_town      NVARCHAR(50)  NOT NULL,
    area           NVARCHAR(50)  NOT NULL,
    location_type  VARCHAR(30)   NOT NULL,
    venue_type     VARCHAR(50)   NOT NULL,
    opening_date   VARCHAR(30)   NULL,
    last_updated   DATETIME2(3)  NOT NULL DEFAULT SYSUTCDATETIME()
);

CREATE TABLE restaurant.menu_items (
    item_id        VARCHAR(10)   NOT NULL PRIMARY KEY,
    item_name      NVARCHAR(100) NOT NULL,
    category       VARCHAR(50)   NOT NULL,
    is_combo       BIT           NOT NULL,
    last_updated   DATETIME2(3)  NOT NULL DEFAULT SYSUTCDATETIME()
);

CREATE TABLE restaurant.customers (
    customer_id    VARCHAR(10)   NOT NULL PRIMARY KEY,
    customer_name  NVARCHAR(100) NOT NULL,
    phone_number   VARCHAR(20)   NULL,
    home_town      NVARCHAR(50)  NULL,
    join_date      DATE          NOT NULL,
    last_updated   DATETIME2(3)  NOT NULL DEFAULT SYSUTCDATETIME()
);

CREATE TABLE restaurant.historical_orders (
    order_id          VARCHAR(20)   NOT NULL PRIMARY KEY,
    channel           VARCHAR(20)   NOT NULL,
    channel_order_id  VARCHAR(30)   NULL,
    restaurant_id     VARCHAR(10)   NOT NULL,
    customer_id       VARCHAR(10)   NOT NULL,
    order_timestamp   DATETIME2(0)  NOT NULL,
    order_type        VARCHAR(20)   NOT NULL,
    payment_method    VARCHAR(20)   NOT NULL,
    order_status      VARCHAR(20)   NOT NULL,
    total_amount      DECIMAL(10,2) NOT NULL,
    last_updated      DATETIME2(3)  NOT NULL DEFAULT SYSUTCDATETIME()
);

CREATE TABLE restaurant.historical_order_items (
    order_id      VARCHAR(20)   NOT NULL,
    line_number   INT           NOT NULL,
    item_id       VARCHAR(10)   NOT NULL,
    size          VARCHAR(30)   NULL,
    quantity      INT           NOT NULL,
    unit_price    DECIMAL(10,2) NOT NULL,
    line_total    DECIMAL(10,2) NOT NULL,
    last_updated  DATETIME2(3)  NOT NULL DEFAULT SYSUTCDATETIME(),
    PRIMARY KEY (order_id, line_number)
);

CREATE TABLE restaurant.reviews (
    review_id         VARCHAR(10)    NOT NULL PRIMARY KEY,
    order_id          VARCHAR(20)    NOT NULL,
    rating            INT            NOT NULL,
    review_text       NVARCHAR(1000) NOT NULL,
    review_timestamp  DATETIME2(0)   NOT NULL,
    last_updated      DATETIME2(3)   NOT NULL DEFAULT SYSUTCDATETIME()
);

CREATE TABLE restaurant.commission_rates (
    channel          VARCHAR(20)  NOT NULL,
    commission_rate  DECIMAL(5,4) NOT NULL,
    valid_from       DATE         NOT NULL,
    valid_to         DATE         NULL,
    last_updated     DATETIME2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
    PRIMARY KEY (channel, valid_from)
);

INSERT INTO restaurant.commission_rates (channel, commission_rate, valid_from, valid_to)
VALUES ('POS',       0.0000, '2024-12-26', NULL),
       ('Glovo',     0.1500, '2024-12-26', NULL),
       ('Uber Eats', 0.1500, '2024-12-26', NULL),
       ('Bolt Food', 0.1500, '2024-12-26', NULL);
