create schema if not exists oltp;
create schema if not exists dwh;

create table if not exists oltp.customers (
    customer_id VARCHAR(50) PRIMARY KEY,
    full_name VARCHAR(150),
    email VARCHAR(150),
    city VARCHAR(100),
    province VARCHAR(100),
    created_at TIMESTAMP
);

create table if not exists oltp.products (
    product_id VARCHAR(50) PRIMARY KEY,
    product_name VARCHAR(150),
    category VARCHAR(100),
    unit_price NUMERIC(10, 2)
);

create table if not exists oltp.orders (
    order_id VARCHAR(50) PRIMARY KEY,
    customer_id VARCHAR(50) REFERENCES oltp.customers(customer_id),
    product_id VARCHAR(50) REFERENCES oltp.products(product_id),
    quantity INT,
    order_status VARCHAR(50),
    order_date TIMESTAMP,
    delivery_date TIMESTAMP 
); 
